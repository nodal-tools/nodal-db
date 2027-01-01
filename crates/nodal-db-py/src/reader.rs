//! `Reader` and `ArrowTable`: the core's `model_read::Reader` in Python.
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
use std::time::Duration;

use arrow::array::{RecordBatchIterator, RecordBatchReader};
use arrow::ffi_stream::FFI_ArrowArrayStream;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyCapsule, PyDict, PyFloat, PyInt, PyString, PyType};

use nodal_db_core::error::DbError;
use nodal_db_core::model_read::{
    InterruptHandle, QueryValue, Reader as CoreReader, ReaderOpening, ReaderOptions, Table,
};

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
            let result = worker
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            match raised {
                Some(e) => Err(e),
                None => result.map_err(db_err),
            }
        })
    })
}

/// A time in seconds from Python.
fn seconds(name: &str, value: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value).map_err(|_| {
        ApiError::new_err(format!(
            "{name} is a number of seconds, 0 or more, not {value}"
        ))
    })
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
    core: CoreReader,
    handle: InterruptHandle,
}

impl Reader {
    pub(crate) fn open(
        py: Python<'_>,
        path: &Path,
        wait: f64,
        time_limit: Option<f64>,
        threads: u64,
        memory_limit: Option<String>,
    ) -> PyResult<Self> {
        let opening = ReaderOpening::new(
            path,
            ReaderOptions {
                wait: seconds("wait", wait)?,
                time_limit: time_limit.map(|t| seconds("time_limit", t)).transpose()?,
                threads,
                memory_limit,
            },
        );
        let handle = opening.interrupt_handle();
        let core = run(py, &handle, move || opening.open())?;
        Ok(Self { core, handle })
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

    /// Run one SQL query in the reader's state and return an `ArrowTable`.
    /// `values` are bound to the `?` of the query in order: numbers, texts,
    /// truth values or `None`.
    ///
    /// For what the reading functions leave out. It reads this build's views
    /// and macros, also on a file with an older read surface, under the rules
    /// of the read surface. One query only: `SET`, `USE`, `CREATE TEMP ...` and several
    /// statements in one text raise `ApiError`.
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
        } else {
            return Err(ApiError::new_err(format!(
                "a query value is a number, a text, a truth value or None, not {}",
                value.get_type().name()?
            )));
        });
    }
    Ok(out)
}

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
