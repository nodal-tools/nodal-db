//! What holds a [`crate::model_read::Reader`] together: one read-only
//! connection kept over several calls, the per-path lock that goes with it,
//! the guard thread that ends both at the time limit or an interrupt, and the
//! one place that reads meaning out of DuckDB's error texts.
//!
//! **Who owns the file.** The open file ([`OpenFile`]) is one value: the
//! connection and the path lock, closed in that order. It rests in
//! [`State::file`], a call takes it out and puts it back ([`Lease`]), and
//! whoever finds it there after the end takes it and drops it: the guard
//! thread when no call runs, the call itself when one does, or
//! [`Session::close`]. So the file is released exactly once, and never while
//! a query runs on it.
//!
//! **A changed file.** The lock can be lost without a word: any `open` and
//! `close` of the file in this process ends it (`conn` module docs). So each
//! call compares the state of the file with that of the opening
//! ([`OpenFile::changed`]), and what it has read counts only if nothing says
//! that the content may be another ([`FileStamp::same_content`]).
//!
//! **Interrupts.** DuckDB's interrupt stops only the query of that moment: one
//! sent just before a query starts is lost. The guard thread therefore repeats
//! it until the running call has given the file back.
//!
//! **A fork** copies the memory but neither the guard thread nor the file's
//! `fcntl` lock. In the child the session is dead: calls are refused, and
//! nothing of it is closed, joined or locked there (any mutex may have been
//! held by a thread that the child does not have).

use std::any::Any;
use std::io::Read as _;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use duckdb::Connection;

use crate::conn::{file_stamp, open_for_reader, path_lock, FileStamp, PathGuard};
use crate::error::{BusyHolder, DbError, NotNodalDb, WalOperation};
use crate::held::kept_duckdb_out;

/// How often an opening tries a busy file again.
const RETRY_EVERY: Duration = Duration::from_millis(50);

/// How often the guard thread repeats DuckDB's interrupt while a stopped call
/// still runs.
const INTERRUPT_EVERY: Duration = Duration::from_millis(5);

/// An open connection with the path lock it was opened under. The fields drop
/// in this order: the lock is released once the file is closed.
struct OpenFile {
    conn: Connection,
    /// The name of the file's database in SQL.
    database: String,
    /// The absolute path, as the program may change its folder, and the state
    /// of the file under the lock.
    opened: (PathBuf, Option<FileStamp>),
    _lock: PathGuard,
}

impl OpenFile {
    fn new(path: &Path, conn: Connection, lock: PathGuard) -> Result<Self, DbError> {
        let database = conn.query_row("SELECT current_database()", [], |r| r.get(0))?;
        let path = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
        let stamp = file_stamp(&path);
        Ok(Self {
            conn,
            database,
            opened: (path, stamp),
            _lock: lock,
        })
    }

    /// Was the content of the file, or of its WAL, perhaps changed since the
    /// opening? Opens nothing. A new number of hard links is remembered, so
    /// that it explains no later change.
    fn changed(&mut self) -> bool {
        let (path, opened) = &mut self.opened;
        let now = file_stamp(path);
        let same = match (&now, &*opened) {
            (Some(now), Some(opened)) => now.same_content(opened),
            (now, opened) => now == opened,
        };
        if same {
            *opened = now;
        }
        !same
    }
}

/// Why a session ended before its `close`. The first reason stays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    Interrupted,
    TimeLimit,
}

#[derive(Default)]
struct State {
    stop: Option<Stop>,
    /// `close` was called: nothing starts any more.
    closed: bool,
    /// When the time limit ends; unset before the file is open and without a
    /// limit.
    deadline: Option<Instant>,
    /// The open file while no call uses it.
    file: Option<OpenFile>,
    /// The handle to interrupt the call that has the file.
    running: Option<Arc<duckdb::InterruptHandle>>,
}

impl State {
    /// Has the session ended? Notices a time limit that has just passed.
    fn stopped(&mut self) -> Option<Stop> {
        if self.stop.is_none() && self.deadline.is_some_and(|d| Instant::now() >= d) {
            self.stop = Some(Stop::TimeLimit);
        }
        self.stop
    }
}

/// The state of one session, shared by its owner, its guard thread and its
/// interrupt handles.
pub(crate) struct Control {
    path: PathBuf,
    limit: Option<Duration>,
    /// The process that opened the session (module docs, "A fork").
    pid: u32,
    state: Mutex<State>,
    changed: Condvar,
}

impl Control {
    pub(crate) fn new(path: &Path, limit: Option<Duration>) -> Arc<Self> {
        Arc::new(Self {
            path: path.to_path_buf(),
            limit,
            pid: std::process::id(),
            state: Mutex::default(),
            changed: Condvar::new(),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn wait<'a>(&self, state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        self.changed.wait(state).unwrap_or_else(|p| p.into_inner())
    }

    fn wait_for<'a>(&self, state: MutexGuard<'a, State>, time: Duration) -> MutexGuard<'a, State> {
        self.changed
            .wait_timeout(state, time)
            .unwrap_or_else(|p| p.into_inner())
            .0
    }

    fn here(&self) -> bool {
        self.pid == std::process::id()
    }

    /// End the session: the opening, the running call and all later ones fail
    /// with [`DbError::Interrupted`]. Returns at once; the guard thread does
    /// the rest. Nothing happens in a session that has ended already.
    pub(crate) fn interrupt(&self) {
        if !self.here() {
            return;
        }
        let mut state = self.state();
        if state.stopped().is_none() {
            state.stop = Some(Stop::Interrupted);
        }
        drop(state);
        self.changed.notify_all();
    }

    fn stop_error(&self, stop: Stop) -> DbError {
        match stop {
            Stop::Interrupted => DbError::Interrupted {
                path: self.path.clone(),
                limit: self.limit,
            },
            Stop::TimeLimit => DbError::TimeLimit {
                path: self.path.clone(),
                // Only a session with a limit reaches one.
                limit: self.limit.unwrap_or_default(),
            },
        }
    }

    fn check(&self) -> Result<(), DbError> {
        match self.state().stopped() {
            Some(stop) => Err(self.stop_error(stop)),
            None => Ok(()),
        }
    }

    /// Wait until the lock of `path` and the file itself are free, and open
    /// it. Neither is kept between two attempts, so the other calls of this
    /// program get their turn and their own answer.
    fn open_file(
        &self,
        wait: Duration,
        threads: u64,
        memory_limit: Option<&str>,
    ) -> Result<OpenFile, DbError> {
        let lock = path_lock(&self.path);
        let start = Instant::now();
        let mut attempts = 0;
        loop {
            self.check()?;
            attempts += 1;
            let left = wait.saturating_sub(start.elapsed());
            let holder = match lock.acquire_for_reader(left.min(RETRY_EVERY)) {
                None => BusyHolder::ThisProgram,
                Some(held) => match open_for_reader(&self.path, threads, memory_limit) {
                    Ok(conn) => return OpenFile::new(&self.path, conn, held),
                    Err(DbError::Duckdb(e)) if is_busy(&self.path, false, &e) => {
                        BusyHolder::OtherProgram
                    }
                    // Still under the lock, with the failed connection gone:
                    // the one moment when the file may be looked at.
                    Err(DbError::Duckdb(e)) => return Err(sort_open_error(&self.path, e)),
                    Err(e) => return Err(e),
                },
            };
            let waited = start.elapsed();
            if waited >= wait {
                return Err(DbError::Busy {
                    attempts,
                    path: self.path.clone(),
                    waited,
                    holder,
                });
            }
            if holder == BusyHolder::OtherProgram {
                let state = self.state();
                if state.stop.is_none() {
                    drop(self.wait_for(state, RETRY_EVERY.min(wait - waited)));
                }
            }
        }
    }

    /// The guard thread: sleeps until the time limit, an interrupt or the
    /// close. After one of the first two it interrupts the running query
    /// until its call has ended (which then closes the file), or closes the
    /// file itself when no call runs.
    fn guard(&self) {
        let mut state = self.state();
        loop {
            if state.stopped().is_some() {
                // Calls that wait for their turn end now.
                self.changed.notify_all();
                let Some(query) = state.running.clone() else {
                    let file = state.file.take();
                    drop(state);
                    drop(file);
                    return;
                };
                drop(state);
                query.interrupt();
                state = self.wait_for(self.state(), INTERRUPT_EVERY);
            } else if state.closed && state.running.is_none() {
                return; // `close` takes the file
            } else {
                state = match state.deadline {
                    None => self.wait(state),
                    Some(d) => self.wait_for(state, d.saturating_duration_since(Instant::now())),
                };
            }
        }
    }
}

/// The file, taken out of [`State::file`] for one call. Dropping it (also in
/// a panic) gives it back, or closes it when the session was stopped
/// meanwhile, before the call returns.
struct Lease<'a> {
    control: &'a Control,
    file: Option<OpenFile>,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut state = self.control.state();
        if state.stopped().is_some() {
            drop(state);
            drop(self.file.take());
            state = self.control.state();
        }
        state.file = self.file.take();
        state.running = None;
        drop(state);
        self.control.changed.notify_all();
    }
}

/// The running call, as its closure sees it.
pub(crate) struct Call<'a> {
    pub(crate) conn: &'a Connection,
    /// The name of the file's database in SQL.
    pub(crate) database: &'a str,
    control: &'a Control,
}

impl Call<'_> {
    /// Fails once the session was stopped. For work between two queries,
    /// which DuckDB's interrupt does not reach.
    pub(crate) fn check(&self) -> Result<(), DbError> {
        self.control.check()
    }
}

/// The error for a panic in a call, with its text.
fn panicked(panic: &(dyn Any + Send)) -> DbError {
    let text = panic.downcast_ref::<String>().map(String::as_str);
    let text = text.or_else(|| panic.downcast_ref::<&str>().copied());
    DbError::Internal(format!(
        "a reader's call panicked: {}",
        text.unwrap_or("no text")
    ))
}

/// An open file that several calls share, one after another, until `close`,
/// the time limit or an interrupt. Dropping it closes it.
pub(crate) struct Session {
    control: Arc<Control>,
    /// The guard thread; taken (and the mutex held) by the `close` that waits
    /// for its end.
    guard: Mutex<Option<JoinHandle<()>>>,
}

impl Session {
    /// Open the file of `control`, waiting `wait` for it while it is busy,
    /// and start the guard thread. The time limit starts here, with the file.
    pub(crate) fn open(
        control: Arc<Control>,
        wait: Duration,
        threads: u64,
        memory_limit: Option<&str>,
    ) -> Result<Self, DbError> {
        let file = control.open_file(wait, threads, memory_limit)?;
        {
            let mut state = control.state();
            state.deadline = control.limit.and_then(|l| Instant::now().checked_add(l));
            state.file = Some(file);
        }
        let watched = control.clone();
        let guard = std::thread::Builder::new()
            .name("nodal-db reader".into())
            .spawn(move || watched.guard());
        match guard {
            Ok(guard) => Ok(Self {
                control,
                guard: Mutex::new(Some(guard)),
            }),
            Err(e) => {
                let file = control.state().file.take();
                drop(file);
                Err(DbError::Internal(format!(
                    "the reader's guard thread could not be started: {e}"
                )))
            }
        }
    }

    pub(crate) fn control(&self) -> &Arc<Control> {
        &self.control
    }

    /// Run `f` on the connection once the calls before it have ended. A
    /// session that is stopped while `f` runs gives the stop's error,
    /// whatever `f` returned, and so does a file that was changed meanwhile
    /// ([`DbError::FileChanged`]). `f` must not call the same session.
    pub(crate) fn call<T>(
        &self,
        f: impl FnOnce(&Call<'_>) -> Result<T, DbError>,
    ) -> Result<T, DbError> {
        let control = &*self.control;
        if !control.here() {
            return Err(DbError::Api(format!(
                "the reader of {} was opened by the parent process; a forked process \
                 opens its own",
                control.path.display()
            )));
        }
        let mut state = control.state();
        let file = loop {
            if state.closed {
                return Err(DbError::Api(format!(
                    "the reader of {} is closed",
                    control.path.display()
                )));
            }
            if let Some(stop) = state.stopped() {
                return Err(control.stop_error(stop));
            }
            if let Some(file) = state.file.take() {
                break file;
            }
            state = control.wait(state);
        };
        state.running = Some(file.conn.interrupt_handle());
        drop(state);

        let mut lease = Lease {
            control,
            file: Some(file),
        };
        let file = lease.file.as_ref().expect("the lease holds the file");
        let call = Call {
            conn: &file.conn,
            database: &file.database,
            control,
        };
        // A panic in here is a fault of this library, not one of the caller's
        // program, which shall be able to go on.
        let work = AssertUnwindSafe(|| f(&call));
        let result = catch_unwind(work).unwrap_or_else(|panic| Err(panicked(&*panic)));
        // A stop that arrives from here on is for the next call.
        control.check()?;
        if lease.file.as_mut().is_some_and(OpenFile::changed) {
            return Err(DbError::FileChanged {
                path: control.path.clone(),
            });
        }
        drop(lease);
        result.map_err(|e| match e {
            DbError::Duckdb(e) => sort_query_error(&control.path, e),
            e => e,
        })
    }

    /// Close the file, after the running call if there is one. The guard
    /// thread has ended and the file is released when this returns. May be
    /// repeated.
    pub(crate) fn close(&self) {
        if !self.control.here() {
            return;
        }
        let mut guard = self.guard.lock().unwrap_or_else(|p| p.into_inner());
        let mut state = self.control.state();
        state.closed = true;
        self.control.changed.notify_all();
        while state.running.is_some() {
            state = self.control.wait(state);
        }
        let file = state.file.take();
        drop(state);
        drop(file);
        if let Some(guard) = guard.take() {
            let _ = guard.join();
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if self.control.here() {
            self.close();
        } else {
            // Module docs, "A fork": leak the child's copy.
            std::mem::forget(self.control.clone());
            let guard = self.guard.get_mut().unwrap_or_else(|p| p.into_inner());
            std::mem::forget(guard.take());
        }
    }
}

// ---------------------------------------------------------------------------
// DuckDB's error texts
// ---------------------------------------------------------------------------

/// What DuckDB's error text says about the file. DuckDB's C interface gives
/// no error codes, so this is the one place that matches its texts
/// (2.0.0; `tests::engine_texts` has them).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EngineError {
    LockBusy,
    PermissionDenied,
    /// For a reason that only the system's own text tells.
    CannotOpen,
    NotDuckdb,
    NewerDuckdb,
    ForeignWal,
    Damaged,
    /// On Windows; the system's own text says why.
    CannotRead,
    OutOfMemory,
    Other,
}

/// DuckDB on Windows, before the place and the number of the bytes.
const READ_FAILED: &str = "(error in ReadFile(location: ";

/// Does this error of a failed read ([`READ_FAILED`]) come from a file that
/// ends too early? Told by its size, as the reason is in the user's language.
fn read_past_the_end(path: &Path, text: &str) -> bool {
    let number = |text: &str| -> Option<u64> {
        let digits = text.split(|c: char| !c.is_ascii_digit()).next()?;
        digits.parse().ok()
    };
    let end = || {
        let (_, place) = text.split_once(READ_FAILED)?;
        let (_, bytes) = place.split_once(", nr_bytes: ")?;
        number(place)?.checked_add(number(bytes)?)
    };
    let size = std::fs::metadata(path).map(|m| m.len());
    end().is_some_and(|end| size.is_ok_and(|size| size < end))
}

/// How DuckDB's sentences about a WAL that it cannot apply to the file begin,
/// after the kind of the error, which is that of the cause (a WAL of a copy of
/// the file can fail with a "Catalog Error"). The first stands before
/// whatever ends the replay; the others come from between the two passes over
/// the WAL (DuckDB's `wal_replay.cpp`): the third if the file had exactly one
/// checkpoint since.
const WAL_REFUSED: [&str; 4] = [
    "Failure while replaying WAL file ",
    "Failure while replaying checkpoint WAL file ",
    "This WAL was created for this database file, but ",
    "WAL checkpoint marker must be at the end of the WAL",
];

fn engine_error(text: &str) -> EngineError {
    let has = |parts: &[&str]| parts.iter().any(|p| text.contains(p));
    let said = text.split_once(" Error: ").map_or(text, |(_, said)| said);
    if text.starts_with("Out of Memory Error") {
        EngineError::OutOfMemory
    } else if WAL_REFUSED.iter().any(|begin| said.starts_with(begin)) {
        EngineError::ForeignWal
    // These quote the query, which may hold any of the texts below.
    } else if ["Parser Error", "Binder Error", "Catalog Error"]
        .iter()
        .any(|kind| text.starts_with(kind))
    {
        EngineError::Other
    } else if has(&["Could not set lock"]) {
        EngineError::LockBusy
    } else if has(&[
        "was created with a newer version of DuckDB",
        "Try opening the file with a newer version of DuckDB",
    ]) {
        EngineError::NewerDuckdb
    } else if has(&["not a valid DuckDB database file"]) {
        EngineError::NotDuckdb
    } else if has(&["Permission denied"]) {
        EngineError::PermissionDenied
    } else if has(&["IO Error: Cannot open file "]) {
        EngineError::CannotOpen
    } else if has(&[
        "Corrupt database file",
        "Could not read enough bytes from file",
    ]) {
        EngineError::Damaged
    } else if has(&[READ_FAILED]) {
        EngineError::CannotRead
    } else {
        EngineError::Other
    }
}

/// Did DuckDB fail to open `db_path` (`write`: read-write) because another
/// program holds it? On Linux and macOS DuckDB says so, in both cases with
/// one text. On Windows it says only that it cannot open the file, followed
/// by the system's text in the user's language; the system's code decides
/// ([`kept_duckdb_out`]). The caller holds the path lock.
pub(crate) fn is_busy(db_path: &Path, write: bool, e: &duckdb::Error) -> bool {
    match engine_error(&e.to_string()) {
        EngineError::LockBusy => true,
        EngineError::CannotOpen => kept_duckdb_out(db_path, write),
        _ => false,
    }
}

/// A failed opening: may this user read the file and its WAL, is it a DuckDB
/// file, and only then DuckDB's text. Looks into the file, so only while the
/// caller holds the path lock and no connection is open.
fn sort_open_error(path: &Path, e: duckdb::Error) -> DbError {
    let mut wal = path.as_os_str().to_owned();
    wal.push(".wal");
    for file in [path, Path::new(&wal)] {
        match std::fs::File::open(file) {
            Err(io) if io.kind() == std::io::ErrorKind::PermissionDenied => {
                return DbError::NoPermission {
                    path: file.to_path_buf(),
                    cause: io.to_string(),
                }
            }
            _ => {}
        }
    }
    if let Ok(false) = starts_like_duckdb(path) {
        return DbError::NotNodalDb {
            path: path.to_path_buf(),
            reason: NotNodalDb::NotDuckdb,
        };
    }
    sort_query_error(path, e)
}

/// Does the file start as every DuckDB file does (a checksum of 8 bytes, then
/// `DUCK`)? A shorter file does not.
fn starts_like_duckdb(path: &Path) -> std::io::Result<bool> {
    let mut start = Vec::with_capacity(12);
    std::fs::File::open(path)?
        .take(12)
        .read_to_end(&mut start)?;
    Ok(start.get(8..12) == Some(b"DUCK"))
}

/// An error of a query, by DuckDB's text alone: the file is open, and nothing
/// may open it again (`conn` module docs, "A reader is one operation").
fn sort_query_error(path: &Path, e: duckdb::Error) -> DbError {
    let cause = e.to_string();
    let path = path.to_path_buf();
    match engine_error(&cause) {
        EngineError::PermissionDenied => DbError::NoPermission { path, cause },
        EngineError::NotDuckdb => DbError::NotNodalDb {
            path,
            reason: NotNodalDb::NotDuckdb,
        },
        EngineError::NewerDuckdb => DbError::NewerDuckdb { path, cause },
        EngineError::ForeignWal => {
            let mut wal = path.into_os_string();
            wal.push(".wal");
            DbError::UnreplayableWal {
                wal: wal.into(),
                cause,
                operation: WalOperation::Read,
            }
        }
        EngineError::CannotRead if !read_past_the_end(&path, &cause) => DbError::Duckdb(e),
        EngineError::Damaged | EngineError::CannotRead => DbError::Damaged { path, cause },
        EngineError::OutOfMemory => DbError::OutOfMemory { path, cause },
        EngineError::LockBusy | EngineError::CannotOpen | EngineError::Other => DbError::Duckdb(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_that_panics_is_an_error_and_gives_the_file_back() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.duckdb");
        crate::schema_init::init_schema(&db).unwrap();
        let session = Session::open(Control::new(&db, None), Duration::ZERO, 1, None).unwrap();
        let e = session.call::<()>(|_| panic!("in a {}", "call"));
        assert!(
            matches!(&e, Err(DbError::Internal(m)) if m.contains("panicked: in a call")),
            "{e:?}"
        );
        let one = session.call(|c| Ok(c.conn.query_row("SELECT 1", [], |r| r.get::<_, i32>(0))?));
        assert_eq!(one.unwrap(), 1);
        session.close();
        crate::api::head_commit(&db).unwrap();
    }

    /// A forked child has the parent's memory and none of its threads. Here
    /// the parent's process id is made another's instead of forking a
    /// process full of test threads; the real fork is tested in Python.
    #[test]
    fn a_session_of_another_process_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.duckdb");
        crate::schema_init::init_schema(&db).unwrap();
        let mut control = Control::new(&db, None);
        Arc::get_mut(&mut control).unwrap().pid += 1;
        let session = Session::open(control, Duration::ZERO, 1, None).unwrap();
        let e = session.call(|_| Ok(())).unwrap_err();
        assert!(
            matches!(&e, DbError::Api(m) if m.contains("parent process")),
            "{e}"
        );
        // Neither waits for the guard thread, which goes on here.
        session.control().interrupt();
        session.close();
        assert!(session.control.state().file.is_some());
        drop(session);
    }

    #[test]
    fn a_read_past_the_end_is_told_by_the_size() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("m.duckdb");
        std::fs::write(&file, [0; 100]).unwrap();
        let text = |place: u64| {
            format!(
                "IO Error: Could not read file \"m.duckdb\" (error in \
                 ReadFile(location: {place}, nr_bytes: 50)): Tiedoston loppu.\r\n"
            )
        };
        assert_eq!(engine_error(&text(50)), EngineError::CannotRead);
        assert!(!read_past_the_end(&file, &text(50)));
        assert!(read_past_the_end(&file, &text(51)));
    }

    /// The texts of DuckDB 2.0.0. Those that a test can provoke are checked
    /// against the engine itself in `tests/model_reader.rs`; a file of a
    /// newer DuckDB cannot be made here.
    #[test]
    fn engine_texts() {
        for (text, kind) in [
            (
                "IO Error: Could not set lock on file \"/m.duckdb\": Conflicting lock is held",
                EngineError::LockBusy,
            ),
            (
                "IO Error: Cannot open file \"/m.duckdb\": Permission denied",
                EngineError::PermissionDenied,
            ),
            (
                "IO Error: Cannot open file \"C:\\m.duckdb\": Prosessi ei voi käyttää \
                 tiedostoa, koska se on toisen prosessin käytössä.\r\n",
                EngineError::CannotOpen,
            ),
            (
                "IO Error: The file \"/m.duckdb\" exists, but it is not a valid DuckDB \
                 database file!",
                EngineError::NotDuckdb,
            ),
            (
                "IO Error: Trying to read a database file with storage version number 70, but \
                 we can only read storage versions between 64 and 69.\nThe database file was \
                 created with a newer version of DuckDB.",
                EngineError::NewerDuckdb,
            ),
            (
                "Invalid Input Error: Error opening \"/m.duckdb\": file was written with a \
                 storage version greater than the latest version supported by this DuckDB \
                 instance. Try opening the file with a newer version of DuckDB.",
                EngineError::NewerDuckdb,
            ),
            (
                "IO Error: Failure while replaying WAL file \"/m.duckdb.wal\": WAL does not \
                 match database file.",
                EngineError::ForeignWal,
            ),
            (
                "IO Error: This WAL was created for this database file, but the WAL checkpoint \
                 iteration does not match the database file. That means the WAL was created for \
                 an older version of this database. File checkpoint iteration: 5, WAL checkpoint \
                 iteration: 4",
                EngineError::ForeignWal,
            ),
            (
                "Catalog Error: Failure while replaying WAL file \"/m.duckdb.wal\": Table with \
                 name \"more\" already exists!",
                EngineError::ForeignWal,
            ),
            (
                "Invalid Input Error: Failure while replaying checkpoint WAL file \
                 \"/m.duckdb.wal\": checkpoint WAL cannot contain a checkpoint marker",
                EngineError::ForeignWal,
            ),
            (
                "Data Corruption Error: WAL checkpoint marker must be at the end of the WAL",
                EngineError::ForeignWal,
            ),
            (
                "Out of Memory Error: Failure while replaying WAL file \"/m.duckdb.wal\": failed \
                 to allocate data of size 16.0 MiB",
                EngineError::OutOfMemory,
            ),
            (
                "Binder Error: Referenced column \"Failure while replaying WAL file \" not found",
                EngineError::Other,
            ),
            (
                "Corrupt database file: computed checksum 1 does not match stored checksum 2 \
                 in block at location 4096",
                EngineError::Damaged,
            ),
            (
                "IO Error: Could not read enough bytes from file \"/m.duckdb\": attempted to \
                 read 262144 bytes from location 19673088",
                EngineError::Damaged,
            ),
            (
                "Out of Memory Error: failed to pin block of size 256.0 KiB",
                EngineError::OutOfMemory,
            ),
            (
                "Binder Error: Referenced column \"Corrupt database file\" not found",
                EngineError::Other,
            ),
            ("INTERRUPT Error: Interrupted!", EngineError::Other),
        ] {
            assert_eq!(engine_error(text), kind, "{text}");
        }
    }
}
