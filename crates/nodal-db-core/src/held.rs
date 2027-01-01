//! Files that another program has open, on Windows.
//!
//! On Linux and macOS an open file can be read, renamed and replaced by
//! anyone; only DuckDB's own lock keeps other programs out. On Windows every
//! open handle says what others may do meanwhile, and a file that is held by
//! a program that allows nothing (a virus scanner does so for a moment)
//! cannot be opened, replaced or flushed. The system tells so by an error
//! code; its text is in the language of the user. Every function here
//! therefore goes by the code.

use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::conn::{BACKOFF_CAP, BACKOFF_START, PATIENCE};

const ERROR_ACCESS_DENIED: i32 = 5;
const ERROR_SHARING_VIOLATION: i32 = 32;
const ERROR_LOCK_VIOLATION: i32 = 33;

fn says_held(e: &io::Error) -> bool {
    cfg!(windows)
        && matches!(
            e.raw_os_error(),
            Some(ERROR_SHARING_VIOLATION | ERROR_LOCK_VIOLATION)
        )
}

/// Open and close `path` with the access and the sharing that DuckDB asks
/// for. Only on Windows: elsewhere the closing would end this process's locks
/// on the file (`conn` module docs).
#[cfg(windows)]
fn open_as_duckdb(path: &Path, write: bool) -> io::Result<()> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_SHARE_READ: u32 = 1;
    const FILE_SHARE_DELETE: u32 = 4;
    let share = if write { 0 } else { FILE_SHARE_READ };
    std::fs::OpenOptions::new()
        .read(true)
        .write(write)
        .share_mode(share | FILE_SHARE_DELETE)
        .open(path)
        .map(drop)
}

/// Why DuckDB could not open a database file (`write`: read-write) although
/// it is there: does another program hold it, or its WAL? DuckDB passes on
/// only the system's text, so the files are opened once more for the code.
/// Also true when both can be opened now: who was in the way has just gone,
/// and the caller's next attempt will tell. Always false on other systems.
#[cfg_attr(not(windows), allow(unused_variables))]
pub(crate) fn kept_duckdb_out(db_path: &Path, write: bool) -> bool {
    #[cfg(windows)]
    {
        let mut wal = db_path.as_os_str().to_owned();
        wal.push(".wal");
        let db = open_as_duckdb(db_path, write);
        let wal = match open_as_duckdb(Path::new(&wal), write) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            other => other,
        };
        match (&db, &wal) {
            (Ok(()), Ok(())) => true,
            _ => [db, wal]
                .iter()
                .flat_map(|r| r.as_ref().err())
                .any(says_held),
        }
    }
    #[cfg(not(windows))]
    false
}

/// Does another program have `path` open in a way that forbids to replace it?
#[cfg_attr(not(windows), allow(unused_variables))]
pub(crate) fn is_held(path: &Path) -> bool {
    #[cfg(windows)]
    return open_as_duckdb(path, true).is_err_and(|e| says_held(&e));
    #[cfg(not(windows))]
    false
}

/// Run `step` (a rename, a link, a flush), and on Windows again for as long
/// as an opening waits for a busy file ([`PATIENCE`]) while another program
/// holds a file of it. "Access denied" counts too: it is the answer when the
/// target of a rename is open.
pub(crate) fn patiently<T>(mut step: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    let start = Instant::now();
    let mut pause = BACKOFF_START;
    loop {
        let result = step();
        let again = result.as_ref().is_err_and(|e| {
            says_held(e) || cfg!(windows) && e.raw_os_error() == Some(ERROR_ACCESS_DENIED)
        });
        let left = PATIENCE.saturating_sub(start.elapsed());
        if !again || left == Duration::ZERO {
            return result;
        }
        std::thread::sleep(pause.min(left));
        pause = (pause * 2).min(BACKOFF_CAP);
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use std::os::windows::fs::OpenOptionsExt;

    /// `path`, open as by a program that allows others nothing.
    fn hold(path: &Path) -> std::fs::File {
        let mut options = std::fs::OpenOptions::new();
        options.read(true).share_mode(0).open(path).unwrap()
    }

    #[test]
    fn a_held_file_is_told_by_the_code() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.duckdb");
        let wal = dir.path().join("m.duckdb.wal");
        // Missing: another error.
        assert!(!kept_duckdb_out(&db, false) && !is_held(&db));
        for held in [&db, &wal] {
            std::fs::write(held, b"x").unwrap();
            let holder = hold(held);
            assert!(kept_duckdb_out(&db, false) && kept_duckdb_out(&db, true));
            drop(holder);
        }
        assert!(!is_held(&db));
        // An ordinary reader of it is in the way of a writer only.
        let reader = std::fs::File::open(&db).unwrap();
        assert!(is_held(&db));
        open_as_duckdb(&db, false).unwrap();
        drop(reader);
    }

    #[test]
    fn a_step_waits_for_who_lets_go_and_not_for_ever() {
        let dir = tempfile::tempdir().unwrap();
        let [new, old] = ["new", "old"].map(|n| dir.path().join(n));
        std::fs::write(&new, b"new").unwrap();
        std::fs::write(&old, b"old").unwrap();
        let holder = hold(&old);
        let start = Instant::now();
        patiently(|| std::fs::rename(&new, &old)).unwrap_err();
        assert!(start.elapsed() >= PATIENCE);
        assert_eq!(std::fs::read(&new).unwrap(), b"new");
        let waiter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            drop(holder);
        });
        patiently(|| std::fs::rename(&new, &old)).unwrap();
        waiter.join().unwrap();
        assert_eq!(std::fs::read(&old).unwrap(), b"new");
    }
}
