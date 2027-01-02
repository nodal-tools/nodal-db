//! `Reader`, `Values` and `ArrowTable`: the core's `model_read` in Python.
//! Marshaling and signals only.
//!
//! **Signals.** Python runs its signal handlers in the main thread, and only
//! between two steps of the interpreter, so a main thread inside the core
//! would not see Ctrl+C before the query has ended. Every call that may take
//! long therefore works in a second thread, while the calling one looks for
//! signals every 50 ms ([`run`]). A handler that raises (Ctrl+C:
//! `KeyboardInterrupt`) interrupts the reader for good, and the exception goes
//! on once the second thread has ended: none is left behind.

use std::ffi::CStr;
use std::path::Path;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{RecordBatchIterator, RecordBatchReader};
use arrow::ffi_stream::FFI_ArrowArrayStream;
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyCapsule, PyDict, PyFloat, PyInt, PyString, PyType};

use nodal_db_core::error::DbError;
use nodal_db_core::model_read::{
    InterruptHandle, QueryValue, Reader as CoreReader, ReaderOpening, ReaderOptions,
    Structure as CoreStructure, Table, ValuePart as CorePart, Values as CoreValues, PART_SIZE,
};

use crate::convert::table_from_py;
use crate::{db_err, ApiError, InternalError};

/// How often the calling thread looks for signals.
const SIGNALS_EVERY: Duration = Duration::from_millis(50);

/// The working thread's stack: what a main thread has on Linux. DuckDB's
/// planner recurses deeply on large views; Rust's default is 2 MiB.
const STACK: usize = 8 << 20;

/// Run `work` in a second thread, without the GIL, and wait for it while
/// looking for signals. A signal handler's exception interrupts `handle`,
/// waits for `work` to end and is raised in place of its result.
fn run<T: Send>(
    py: Python<'_>,
    handle: &InterruptHandle,
    work: impl FnOnce() -> Result<T, DbError> + Send,
) -> PyResult<T> {
    py.detach(|| {
        std::thread::scope(|scope| {
            let (ended, end) = mpsc::channel::<()>();
            let worker = std::thread::Builder::new()
                .name("nodal-db call".into())
                .stack_size(STACK)
                .spawn_scoped(scope, move || {
                    // Dropped when the work has ended, also by a panic.
                    let _ended = ended;
                    work()
                })
                .map_err(|e| {
                    InternalError::new_err(format!("a reader's thread could not be started: {e}"))
                })?;
            let mut raised = None;
            while let Err(RecvTimeoutError::Timeout) = end.recv_timeout(SIGNALS_EVERY) {
                if raised.is_none() {
                    raised = Python::attach(|py| py.check_signals()).err();
                    if raised.is_some() {
                        handle.interrupt();
                    }
                }
            }
            // The core turns a panic of a call into an error; this is for the
            // little that runs outside of one.
            let result = worker
                .join()
                .unwrap_or_else(|_| Err(DbError::Internal("a reader's thread panicked".into())));
            match raised {
                Some(e) => Err(e),
                None => result.map_err(db_err),
            }
        })
    })
}

/// A time in seconds from Python; `also` is what the message allows besides.
fn seconds(name: &str, value: f64, also: &str) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value)
        .map_err(|_| ApiError::new_err(format!("{name} is a number of seconds{also}, not {value}")))
}

/// A count from Python: a whole number of 64 bits, 0 or more.
fn count(name: &str, value: Option<&Bound<'_, PyAny>>, default: u64) -> PyResult<u64> {
    let Some(value) = value else {
        return Ok(default);
    };
    let whole = value
        .call_method0("__index__")
        .map_err(|_| PyTypeError::new_err(format!("{name} is a whole number")))?;
    whole
        .extract()
        .map_err(|_| ApiError::new_err(format!("{name} is 1 or more, not {whole}")))
}

/// One read-only connection on which a whole model is read, opened by
/// `Database.reader(...)`. All its calls see the same state of the file, and
/// nobody can write the file until it is closed: at the end of its `with`
/// block, by `close()`, when Python collects it, or when its time limit ends.
///
/// Calls from several threads run one after another. Ctrl+C stops a running
/// call and raises `KeyboardInterrupt`; like `interrupt()`, it is the end of
/// the reader.
#[pyclass(module = "nodal_db", frozen)]
pub(crate) struct Reader {
    core: Arc<CoreReader>,
    handle: InterruptHandle,
}

impl Reader {
    pub(crate) fn open(
        py: Python<'_>,
        path: &Path,
        wait: f64,
        time_limit: Option<f64>,
        threads: Option<&Bound<'_, PyAny>>,
        memory_limit: Option<String>,
    ) -> PyResult<Self> {
        let opening = ReaderOpening::new(
            path,
            ReaderOptions {
                wait: seconds("wait", wait, ", 0 or more")?,
                time_limit: time_limit
                    .map(|t| seconds("time_limit", t, " above 0, or None for no limit"))
                    .transpose()?,
                threads: count("threads", threads, 1)?,
                memory_limit,
            },
        );
        let handle = opening.interrupt_handle();
        let core = run(py, &handle, move || opening.open())?;
        Ok(Self {
            core: Arc::new(core),
            handle,
        })
    }
}

#[pymethods]
impl Reader {
    /// The database file's path.
    #[getter]
    fn path(&self) -> String {
        self.core.path().display().to_string()
    }

    /// The file's schema version, as a text.
    #[getter]
    fn schema_version(&self) -> &str {
        self.core.schema_version()
    }

    /// The newest commit id. Give it as `expect_commit=` to a later write to
    /// write only if nobody else has since this read.
    #[getter]
    fn head_commit(&self) -> i64 {
        self.core.head_commit()
    }

    /// The file's current database properties, `{key: value}`.
    #[getter]
    fn properties<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let out = PyDict::new(py);
        for (key, value) in self.core.properties() {
            out.set_item(key, value)?;
        }
        Ok(out)
    }

    /// The classes, parameters, value lists, alternatives, scenarios and
    /// metadata of the model, as a `Structure`: one `ArrowTable` for each.
    fn structure(&self, py: Python<'_>) -> PyResult<Structure> {
        run(py, &self.handle, || self.core.structure()).map(Structure)
    }

    /// The entities with their elements, as an `ArrowTable`. With a
    /// `scenario`, `active` and `active_source` say whether each takes part in
    /// it; an inactive one is a row like the others. `classes` is a list of
    /// class names. Names match in any letter case; an unknown one raises
    /// `UnknownName`.
    #[pyo3(signature = (scenario = None, classes = None))]
    fn entities(
        &self,
        py: Python<'_>,
        scenario: Option<&str>,
        classes: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<ArrowTable> {
        let classes = class_names(classes)?;
        run(py, &self.handle, || {
            self.core.entities(scenario, refs(&classes).as_deref())
        })
        .map(ArrowTable)
    }

    /// What each alternative says about the activity of an entity, as an
    /// `ArrowTable` of the stored rows. `entities(scenario)` gives the result.
    fn activity(&self, py: Python<'_>) -> PyResult<ArrowTable> {
        run(py, &self.handle, || self.core.activity()).map(ArrowTable)
    }

    /// One row for each stored value of every alternative, without the values
    /// themselves, as an `ArrowTable`. With a `scenario`, `wins` marks those
    /// that the scenario has. `classes` is a list of class names: the
    /// parameters of these. An unknown name raises `UnknownName`.
    #[pyo3(signature = (scenario = None, classes = None))]
    fn value_keys(
        &self,
        py: Python<'_>,
        scenario: Option<&str>,
        classes: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<ArrowTable> {
        let classes = class_names(classes)?;
        run(py, &self.handle, || {
            self.core.value_keys(scenario, refs(&classes).as_deref())
        })
        .map(ArrowTable)
    }

    /// The values of `keys`, as an iterator of `ValuePart`s. `keys` is any
    /// Arrow table (polars, pyarrow, an `ArrowTable`) with the columns
    /// `parameter_id`, `entity_id` and `alternative_id`: the rows of
    /// `value_keys()` that you want. Other columns are ignored.
    ///
    /// Each key comes back once, whole and as it is stored: scalars first,
    /// then entries, then series, in parts of about `part_size` single values
    /// (a larger value is a part alone). An axis comes once, in the first part
    /// that uses it. Other calls of the reader may run between two parts.
    ///
    /// A key that the file does not have raises `UnknownName` at once. A part
    /// with values that do not fit together raises `Inconsistent`
    /// (`what == "broken_value"`, all of them in `keys`, and why in
    /// `problems`); ask again without these to read the rest.
    #[pyo3(signature = (keys, part_size = None),
           text_signature = "($self, keys, part_size=150000)")]
    fn values(
        &self,
        py: Python<'_>,
        keys: &Bound<'_, PyAny>,
        part_size: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Values> {
        let part_size = count("part_size", part_size, PART_SIZE)?;
        let keys = table_from_py(keys)?;
        let core = self.core.clone();
        let values = run(py, &self.handle, move || {
            CoreValues::new(core, &keys, part_size)
        })?;
        Ok(Values {
            core: Mutex::new(values),
            handle: self.handle.clone(),
        })
    }

    /// Run one SQL query in the reader's state and return an `ArrowTable`.
    /// `values` are bound to the `?` of the query in order: numbers, texts,
    /// truth values or `None`.
    ///
    /// For what the reading functions leave out. It reads this build's views
    /// and macros, also on a file with an older read surface, under the rules
    /// of the read surface. One query only: `SET`, `USE`, `CREATE TEMP ...` and several
    /// statements in one text raise `ApiError`, and so does a mistake in the
    /// query.
    #[pyo3(signature = (sql, values = None), text_signature = "($self, sql, values=())")]
    fn query(
        &self,
        py: Python<'_>,
        sql: &str,
        values: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<ArrowTable> {
        let values = match values {
            None => Vec::new(),
            Some(values) => query_values(values)?,
        };
        run(py, &self.handle, || self.core.query(sql, &values)).map(ArrowTable)
    }

    /// Stop the reader for good, from any thread: the running call and all
    /// later ones raise `Interrupted`, and the file is released as soon as
    /// the running query has ended. Returns at once.
    fn interrupt(&self) {
        self.handle.interrupt();
    }

    /// Release the file, after the running call of another thread if there
    /// is one. May be repeated. Later calls raise `ApiError`.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        run(py, &self.handle, || {
            self.core.close();
            Ok(())
        })
    }

    fn __enter__(slf: Bound<'_, Self>) -> Bound<'_, Self> {
        slf
    }

    #[pyo3(signature = (_type = None, _value = None, _traceback = None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        _type: Option<Bound<'_, PyType>>,
        _value: Option<Bound<'_, PyAny>>,
        _traceback: Option<Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        self.close(py)
    }

    fn __repr__(&self) -> String {
        format!("Reader({:?})", self.path())
    }
}

/// The parts of `Reader.values(...)`, one after another. It needs its reader
/// open: after the reader's end, the next part raises the reader's error. So
/// does a part that failed when it is asked for again: the iteration ends only
/// when every value was given.
#[pyclass(module = "nodal_db", frozen)]
pub(crate) struct Values {
    core: Mutex<CoreValues<Arc<CoreReader>>>,
    handle: InterruptHandle,
}

#[pymethods]
impl Values {
    fn __iter__(slf: Bound<'_, Self>) -> Bound<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<ValuePart>> {
        run(py, &self.handle, || {
            let mut parts = self.core.lock().unwrap_or_else(|p| p.into_inner());
            parts.next().transpose()
        })
        .map(|part| part.map(ValuePart))
    }
}

/// A list of class names from Python; one text is not taken for its letters.
fn class_names(classes: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Vec<String>>> {
    let Some(classes) = classes else {
        return Ok(None);
    };
    let names = match classes.is_instance_of::<PyString>() {
        true => None,
        false => classes.try_iter().ok(),
    };
    names
        .ok_or_else(|| ApiError::new_err("classes is a list of class names, such as [\"unit\"]"))?
        .map(|name| {
            name?.extract().map_err(|_| {
                ApiError::new_err("classes is a list of class names; one of them is no text")
            })
        })
        .collect::<PyResult<_>>()
        .map(Some)
}

fn refs(names: &Option<Vec<String>>) -> Option<Vec<&str>> {
    names
        .as_ref()
        .map(|names| names.iter().map(String::as_str).collect())
}

/// The values for the `?` of a query.
fn query_values(values: &Bound<'_, PyAny>) -> PyResult<Vec<QueryValue>> {
    if values.is_instance_of::<PyString>() {
        return Err(ApiError::new_err(
            "values is a list or tuple with one value for each `?`, not a text",
        ));
    }
    let mut out = Vec::new();
    for value in values.try_iter()? {
        let value = value?;
        // `bool` before `int`, which it is a subclass of.
        out.push(if value.is_none() {
            QueryValue::Null
        } else if value.is_instance_of::<PyBool>() {
            QueryValue::Bool(value.extract()?)
        } else if value.is_instance_of::<PyInt>() {
            QueryValue::Int(value.extract().map_err(|_| {
                ApiError::new_err(format!("the whole number {value} does not fit in 64 bits"))
            })?)
        } else if value.is_instance_of::<PyFloat>() {
            QueryValue::Float(value.extract()?)
        } else if value.is_instance_of::<PyString>() {
            QueryValue::Text(value.extract()?)
        } else if let Ok(whole) = value.call_method0("__index__") {
            // The whole numbers of numpy.
            QueryValue::Int(whole.extract().map_err(|_| {
                ApiError::new_err(format!("the whole number {value} does not fit in 64 bits"))
            })?)
        } else {
            return Err(ApiError::new_err(format!(
                "a query value is a number, a text, a truth value or None, not {}",
                value.get_type().name()?
            )));
        });
    }
    Ok(out)
}

/// What a model is made of, besides its entities and values: one
/// `ArrowTable` for each kind of object, by `Reader.structure()`.
#[pyclass(module = "nodal_db", frozen)]
pub(crate) struct Structure(CoreStructure);

macro_rules! tables {
    ($class:ident, $($(#[$doc:meta])* $name:ident),* $(,)?) => {
        #[pymethods]
        impl $class {
            $($(#[$doc])* #[getter] fn $name(&self) -> ArrowTable {
                ArrowTable(self.0.$name.clone())
            })*

            fn __repr__(&self) -> String {
                let tables = self.0.tables().map(|(n, t)| format!("{n}: {} rows", t.num_rows()));
                format!(concat!(stringify!($class), "({})"), tables.join(", "))
            }
        }
    };
}

tables!(
    Structure,
    /// The classes with their dimensions.
    classes,
    /// The class sets: dimensions that take entities of several classes.
    class_sets,
    /// The parameters of every class, each with its default value.
    parameters,
    /// The value types a parameter declares.
    types,
    /// The lists of allowed values.
    value_lists,
    /// What the value lists hold.
    list_members,
    /// The alternatives.
    alternatives,
    /// The scenarios with their alternatives; the last one wins.
    scenarios,
    /// The name and value pairs of the metadata.
    metadata,
);

/// Some of the values that `Reader.values()` was asked for, all of one form:
/// two of `scalars`, `series` and `entries` are empty.
#[pyclass(module = "nodal_db", frozen)]
pub(crate) struct ValuePart(CorePart);

tables!(
    ValuePart,
    /// Single values, one row each; a cleared one too.
    scalars,
    /// Values with a number for each combination of their keys, one row each.
    /// The last level runs fastest.
    series,
    /// Values with gaps, texts or mixed kinds: a row for each single value.
    entries,
    /// The axes that no part before this one has used, with their keys.
    axes,
);

/// A table in Arrow's memory form. `polars.DataFrame(t)`, `pyarrow.table(t)`
/// and every other library that knows the Arrow PyCapsule interface take it
/// as it is; nodal-db needs none of them.
#[pyclass(module = "nodal_db", frozen)]
pub(crate) struct ArrowTable(Table);

#[pymethods]
impl ArrowTable {
    /// The names of the columns, in order.
    #[getter]
    fn column_names(&self) -> Vec<&str> {
        let fields = self.0.schema.fields();
        fields.iter().map(|f| f.name().as_str()).collect()
    }

    /// The number of rows.
    fn __len__(&self) -> usize {
        self.0.num_rows()
    }

    fn __repr__(&self) -> String {
        format!(
            "ArrowTable({} rows: {})",
            self.0.num_rows(),
            self.column_names().join(", ")
        )
    }

    /// The Arrow PyCapsule interface: a new stream over the table, which may
    /// be asked for again and outlives the reader. `requested_schema` is a
    /// wish that a producer may leave unmet, as this one does.
    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        const NAME: &CStr = c"arrow_array_stream";
        let batches = self.0.batches.clone().into_iter().map(Ok);
        let batches: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(batches, self.0.schema.clone()));
        PyCapsule::new_with_value(py, FFI_ArrowArrayStream::new(batches), NAME)
    }
}
