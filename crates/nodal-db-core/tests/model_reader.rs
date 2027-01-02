//! The reader (`model_read::Reader`): one connection held over several
//! calls. What these tests hold on to is the file's lock: who is refused
//! while a reader is open and how, when the file is free again (close, drop,
//! error, panic, time limit, interrupt), and that nothing of this program
//! opens the file a second time meanwhile, which would drop the lock. Other
//! programs are real processes here: this test binary, running one of its
//! `helper_*` tests.

use std::path::{Path, PathBuf};
use std::process::Child;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use duckdb::arrow::array::{Int64Array, StringArray};
use duckdb::Connection;

use nodal_db_core::error::{BusyHolder, DbError, NotNodalDb, SchemaRemedy, WalOperation};
use nodal_db_core::model_read::{QueryValue, Reader, ReaderOpening, ReaderOptions, Table};
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::{api, compaction, extract, read_surface, verbs};

/// 8 * 10^9 rows: many seconds on one thread.
const LONG_QUERY: &str = "SELECT sum(a.range * b.range) FROM range(80000) a, range(100000) b";

fn new_db(dir: &Path, name: &str) -> PathBuf {
    let db = dir.join(name);
    init_schema_with_default(&db, Some("Base")).unwrap();
    db
}

fn options() -> ReaderOptions {
    ReaderOptions {
        wait: Duration::ZERO,
        ..Default::default()
    }
}

fn open(db: &Path) -> Reader {
    Reader::open(db, options()).unwrap()
}

fn open_err(db: &Path) -> DbError {
    Reader::open(db, options())
        .err()
        .expect("the opening must fail")
}

fn int(table: &Table) -> i64 {
    assert_eq!(table.num_rows(), 1);
    let batch = table.batches.iter().find(|b| b.num_rows() > 0).unwrap();
    let column = batch.column(0).as_any().downcast_ref::<Int64Array>();
    column.expect("an int64 column").value(0)
}

/// One commit by this program.
fn write(db: &Path, alternative: &str) -> Result<i64, DbError> {
    verbs::ensure_alternative(db, alternative, None, "t")
}

fn wal_of(db: &Path) -> PathBuf {
    let mut wal = db.as_os_str().to_owned();
    wal.push(".wal");
    wal.into()
}

// --- the other program -----------------------------------------------------

fn run_helper(name: &str, db: &Path, signal: &Path) -> Child {
    std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--ignored", "--nocapture"])
        .env("NODAL_DB_TEST_DB", db)
        .env("NODAL_DB_TEST_SIGNAL", signal)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap()
}

fn helper_env() -> (PathBuf, PathBuf) {
    let var = |name| PathBuf::from(std::env::var_os(name).expect("run by the test"));
    (var("NODAL_DB_TEST_DB"), var("NODAL_DB_TEST_SIGNAL"))
}

fn wait_for(path: &Path) {
    let start = Instant::now();
    while !path.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "no signal {path:?}"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[test]
#[ignore = "child process of the busy test"]
fn helper_hold_the_file() {
    let (db, signal) = helper_env();
    let conn = Connection::open(&db).unwrap();
    std::fs::write(&signal, b"held").unwrap();
    wait_for(&signal.with_extension("release"));
    conn.close().unwrap();
}

#[test]
#[ignore = "child process: one try to open the file for writing"]
fn helper_try_to_write() {
    let (db, signal) = helper_env();
    let answer = match Connection::open(&db) {
        Ok(_) => "free".to_string(),
        Err(e) if says_busy(&e.to_string()) => "busy".to_string(),
        Err(e) => e.to_string(),
    };
    std::fs::write(&signal, answer).unwrap();
}

#[test]
#[ignore = "child process: a writer that dies after its commit"]
fn helper_die_after_a_commit() {
    die_after("INSERT INTO commit (user, message) VALUES ('t', 'in the wal')");
}

#[test]
#[ignore = "child process: a writer that dies after it dropped a table"]
fn helper_die_after_a_drop() {
    die_after("DROP TABLE more");
}

/// Leaves `sql` in the WAL. Only a dead writer leaves one that can be copied
/// on Windows, which lets nobody read the WAL of an open database.
fn die_after(sql: &str) -> ! {
    let (db, _) = helper_env();
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch("SET checkpoint_threshold = '1GB'")
        .unwrap();
    conn.execute_batch(sql).unwrap();
    std::process::abort();
}

/// DuckDB's words for a file in use, in the one state of a file that these
/// tests make.
fn says_busy(text: &str) -> bool {
    text.contains(if cfg!(windows) {
        "Cannot open file"
    } else {
        "Could not set lock"
    })
}

/// Can another program open the file for writing now?
fn another_program_finds_it(db: &Path) -> String {
    let dir = tempfile::tempdir().unwrap();
    let signal = dir.path().join("answer");
    assert!(run_helper("helper_try_to_write", db, &signal)
        .wait()
        .unwrap()
        .success());
    std::fs::read_to_string(&signal).unwrap()
}

// --- one state, and who waits ----------------------------------------------

#[test]
fn a_reader_knows_its_file_and_keeps_one_state() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    write(&db, "high").unwrap();
    let head = api::head_commit(&db).unwrap();

    let reader = open(&db);
    assert_eq!(reader.path(), db);
    assert_eq!(
        reader.schema_version(),
        compaction::SCHEMA_VERSION.to_string()
    );
    assert_eq!(reader.head_commit(), head);
    let keys: Vec<&str> = reader.properties().iter().map(|(k, _)| &**k).collect();
    assert!(keys.contains(&"db_identity") && keys.contains(&"schema_version"));
    assert_eq!(
        int(&reader.query("SELECT max(id) FROM commit_log", &[]).unwrap()),
        head
    );

    let t = reader
        .query(
            "SELECT ?::BIGINT + ?::BIGINT AS n, ? AS s, ? AS b, ? AS f, ? IS NULL AS none",
            &[
                QueryValue::Int(40),
                QueryValue::Int(2),
                QueryValue::Text("päivä".into()),
                QueryValue::Bool(true),
                QueryValue::Float(0.5),
                QueryValue::Null,
            ],
        )
        .unwrap();
    assert_eq!(int(&t), 42);
    let text = t.batches[0].column(1).as_any().downcast_ref();
    assert_eq!(text.map(|s: &StringArray| s.value(0)), Some("päivä"));

    // An empty answer has its columns, and a failed query ends nothing.
    let t = reader
        .query("SELECT 1 AS a, 'x' AS b WHERE false", &[])
        .unwrap();
    assert_eq!((t.num_rows(), t.schema.fields().len()), (0, 2));
    let e = reader.query("SELECT no_such_column", &[]).unwrap_err();
    assert!(matches!(e, DbError::Api(_)), "{e:?}");
    for other in ["SET threads = 4", "SELECT 1; DROP VIEW entity_details"] {
        let e = reader.query(other, &[]).unwrap_err();
        assert!(matches!(e, DbError::Api(_)), "{e:?}");
    }
    assert_eq!(int(&reader.query("SELECT 7::BIGINT", &[]).unwrap()), 7);

    reader.close();
    reader.close();
    let e = reader.query("SELECT 1", &[]).unwrap_err();
    assert!(
        matches!(&e, DbError::Api(m) if m.contains("closed")),
        "{e:?}"
    );
}

#[test]
fn a_file_busy_in_another_program_is_waited_for() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let signal = dir.path().join("held");
    let mut holder = run_helper("helper_hold_the_file", &db, &signal);
    wait_for(&signal);

    let start = Instant::now();
    let e = Reader::open(
        &db,
        ReaderOptions {
            wait: Duration::from_millis(300),
            ..Default::default()
        },
    )
    .err()
    .unwrap();
    let took = start.elapsed();
    match &e {
        DbError::Busy {
            path,
            waited,
            holder: BusyHolder::OtherProgram,
            ..
        } => {
            assert_eq!(path, &db);
            assert!(*waited >= Duration::from_millis(300), "{waited:?}");
        }
        e => panic!("{e:?}"),
    }
    assert!(
        (Duration::from_millis(300)..Duration::from_millis(600)).contains(&took),
        "{took:?}"
    );

    // Released one second from now.
    let release = signal.with_extension("release");
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(1));
        std::fs::write(release, b"").unwrap();
    });
    let start = Instant::now();
    let reader = Reader::open(
        &db,
        ReaderOptions {
            wait: Duration::from_secs(30),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(start.elapsed() >= Duration::from_millis(900));
    drop(reader);
    releaser.join().unwrap();
    holder.wait().unwrap();
}

/// Every kind of call of this program is refused while a reader is open, in
/// bounded time, and none of them costs the reader its lock.
#[test]
fn other_calls_of_the_program_are_refused_and_do_not_drop_the_lock() {
    type Work = fn(&Path) -> Result<(), DbError>;
    let calls: [(&str, Work); 9] = [
        ("write", |db| write(db, "high").map(drop)),
        ("head_commit", |db| api::head_commit(db).map(drop)),
        ("read", |db| {
            api::read_parameter(db, "unit", "capacity", "Base").map(drop)
        }),
        ("preview", |db| {
            api::preview_object_deletes(db, vec![]).map(drop)
        }),
        ("status", |db| {
            read_surface::read_surface_status(db).map(drop)
        }),
        ("refresh", |db| {
            read_surface::refresh_read_surface(db, false).map(drop)
        }),
        ("compact", |db| compaction::compact(db).map(drop)),
        ("extract", |db| {
            let opts = extract::ExtractOpts {
                user: "t",
                ..Default::default()
            };
            extract::extract(db, &db.with_extension("extract"), &opts).map(drop)
        }),
        ("init", |db| init_schema_with_default(db, None)),
    ];
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let reader = open(&db);
    let head = reader.head_commit();
    std::thread::scope(|s| {
        for (name, call) in calls {
            let db = &db;
            s.spawn(move || {
                let start = Instant::now();
                let e = call(db).expect_err(name);
                let took = start.elapsed();
                assert!(
                    matches!(
                        &e,
                        DbError::Busy {
                            holder: BusyHolder::ThisProgram,
                            ..
                        }
                    ),
                    "{name}: {e:?}"
                );
                assert!(
                    (Duration::from_millis(1_800)..Duration::from_secs(3)).contains(&took),
                    "{name}: {took:?}"
                );
            });
        }
    });
    // A second reader waits as it was told.
    assert!(matches!(
        open_err(&db),
        DbError::Busy {
            holder: BusyHolder::ThisProgram,
            ..
        }
    ));
    assert_eq!(another_program_finds_it(&db), "busy");
    assert_eq!(int(&reader.query("SELECT 7::BIGINT", &[]).unwrap()), 7);

    drop(reader);
    assert_eq!(another_program_finds_it(&db), "free");
    write(&db, "high").unwrap();
    assert!(api::head_commit(&db).unwrap() > head);
}

/// An ordinary call that waits for a reader goes on as soon as it closes.
#[test]
fn a_waiting_write_goes_on_when_the_reader_closes() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let reader = open(&db);
    std::thread::scope(|s| {
        let writer = s.spawn(|| write(&db, "high"));
        // Long enough to be waiting, far below the 1.9 s.
        std::thread::sleep(Duration::from_millis(200));
        // Closed by another thread than the one that opened it.
        s.spawn(move || drop(reader)).join().unwrap();
        writer.join().unwrap().unwrap();
    });
}

/// A second connection of this program, when closed, takes the lock away
/// (Unix), so the file can change under the reader. Every call then fails.
#[test]
#[cfg(unix)]
fn a_file_changed_under_the_reader_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let r = open(&db);
    let keys = r.value_keys(None, None).unwrap();
    std::fs::read(&db).unwrap();
    r.structure().unwrap();

    let other = Connection::open(&db).unwrap();
    other
        .execute_batch("CREATE TABLE more AS FROM range(100000)")
        .unwrap();
    other.close().unwrap();
    let changed = |e: DbError| matches!(e, DbError::FileChanged { path } if path == db);
    assert!(changed(r.structure().unwrap_err()));
    assert!(changed(r.query("SELECT 1", &[]).unwrap_err()));
    assert!(changed(r.values(&keys, 1).err().unwrap()));
    r.close();
    open(&db).structure().unwrap();
}

/// A hard link (a backup makes one) and an empty WAL are not the content: the
/// reader goes on. They do not hide a write that comes later either.
#[test]
#[cfg(unix)]
fn a_hard_link_and_an_empty_wal_are_no_change() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let link = dir.path().join("link.duckdb");
    let r = open(&db);
    let steps: [(&str, &dyn Fn()); 4] = [
        ("a hard link", &|| std::fs::hard_link(&db, &link).unwrap()),
        ("the link gone", &|| std::fs::remove_file(&link).unwrap()),
        ("an empty WAL", &|| {
            std::fs::write(wal_of(&db), b"").unwrap()
        }),
        ("no WAL", &|| std::fs::remove_file(wal_of(&db)).unwrap()),
    ];
    for (step, take) in steps {
        take();
        r.structure().unwrap_or_else(|e| panic!("{step}: {e}"));
    }
    write_and_set_the_time_back(&db);
    let e = r.structure().unwrap_err();
    assert!(matches!(e, DbError::FileChanged { .. }), "{e:?}");
}

/// Another content of the same size, with the old time of modification.
#[cfg(unix)]
fn write_and_set_the_time_back(file: &Path) {
    use std::os::unix::fs::FileExt;
    let before = std::fs::metadata(file).unwrap();
    let f = std::fs::File::options().write(true).open(file).unwrap();
    f.write_all_at(b"x", before.len() / 2).unwrap();
    f.set_modified(before.modified().unwrap()).unwrap();
    drop(f);
    let after = std::fs::metadata(file).unwrap();
    assert_eq!(
        (after.len(), after.modified().unwrap()),
        (before.len(), before.modified().unwrap())
    );
}

/// `cp -p` of another version over the file, which has the same size and time
/// but other rights: every attribute but the rights and the ctime is as before.
#[cfg(unix)]
fn copy_another_version_over(file: &Path) {
    use std::os::unix::fs::{FileExt, MetadataExt};
    let before = std::fs::metadata(file).unwrap();
    let other = file.with_extension("other");
    std::fs::copy(file, &other).unwrap();
    let f = std::fs::File::options().write(true).open(&other).unwrap();
    f.write_all_at(b"x", before.len() / 2).unwrap();
    f.set_modified(before.modified().unwrap()).unwrap();
    drop(f);
    set_mode(&other, 0o600);
    let copied = std::process::Command::new("cp")
        .arg("-p")
        .args([other.as_path(), file])
        .status()
        .unwrap();
    assert!(copied.success());
    let after = std::fs::metadata(file).unwrap();
    let kept = |m: &std::fs::Metadata| (m.len(), m.modified().unwrap(), m.ino(), m.nlink());
    assert_eq!(kept(&after), kept(&before));
    assert_eq!(
        (before.mode() & 0o777, after.mode() & 0o777),
        (0o644, 0o600)
    );
}

#[cfg(unix)]
fn set_mode(file: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(file, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// Whatever may have changed the content counts as a change, by whoever and
/// with the size kept.
#[test]
#[cfg(unix)]
fn every_write_is_a_change() {
    use std::os::unix::fs::FileExt;
    let dir = tempfile::tempdir().unwrap();
    let good = new_db(dir.path(), "good.duckdb");
    set_mode(&good, 0o644);
    type Write<'a> = (&'a str, &'a dyn Fn(&Path));
    let writes: [Write; 9] = [
        ("a byte", &|db| {
            let f = std::fs::File::options().write(true).open(db).unwrap();
            f.write_all_at(b"x", 300_000).unwrap();
        }),
        ("the time set back", &write_and_set_the_time_back),
        ("a copy of another version", &copy_another_version_over),
        ("a write, other rights and a hard link", &|db| {
            std::fs::hard_link(db, db.with_extension("link")).unwrap();
            set_mode(db, 0o600);
            write_and_set_the_time_back(db);
        }),
        ("another file in its place", &|db| {
            let before = std::fs::metadata(db).unwrap();
            let other = db.with_extension("new");
            std::fs::copy(db, &other).unwrap();
            let f = std::fs::File::options().write(true).open(&other).unwrap();
            f.set_modified(before.modified().unwrap()).unwrap();
            std::fs::rename(&other, db).unwrap();
        }),
        ("removed", &|db| std::fs::remove_file(db).unwrap()),
        ("a WAL", &|db| std::fs::write(wal_of(db), b"x").unwrap()),
        // No writes, but nothing tells them from one.
        ("other rights", &|db| set_mode(db, 0o640)),
        ("touch", &|db| {
            let f = std::fs::File::options().write(true).open(db).unwrap();
            f.set_modified(std::time::SystemTime::now()).unwrap();
        }),
    ];
    for (i, (name, write)) in writes.iter().enumerate() {
        let db = dir.path().join(format!("m{i}.duckdb"));
        std::fs::copy(&good, &db).unwrap();
        let r = open(&db);
        r.structure().unwrap();
        write(&db);
        let e = r.structure().err();
        assert!(
            matches!(e, Some(DbError::FileChanged { .. })),
            "{name}: {e:?}"
        );
    }
}

/// On Windows no second connection comes about, in this program either, and
/// one who only reads the file changes nothing.
#[test]
#[cfg(windows)]
fn nobody_can_change_the_file_under_the_reader() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let r = open(&db);
    std::fs::read(&db).unwrap();
    assert!(says_busy(&Connection::open(&db).unwrap_err().to_string()));
    std::fs::OpenOptions::new()
        .write(true)
        .open(&db)
        .unwrap_err();
    r.structure().unwrap();
    assert_eq!(another_program_finds_it(&db), "busy");
}

/// One file under every form of its path: written, read, compacted (the
/// source is attached by its path) and extracted.
#[test]
#[cfg(windows)]
fn every_form_of_a_path_works() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("Työn kansio, 2 'x' データ");
    std::fs::create_dir(&folder).unwrap();
    let plain = new_db(&folder, "malli 1.duckdb");
    let text = plain.to_str().unwrap();
    let (drive, rest) = text.split_once(":\\").unwrap();
    let share = format!("\\\\localhost\\{drive}$\\{rest}");
    let mut forms = vec![
        text.to_owned(),
        text.replace('\\', "/"),
        text.to_lowercase(),
        format!("\\\\?\\{text}"),
    ];
    let of_the_drive = forms.len();
    if Path::new(&share).exists() {
        forms.push(share);
    } else {
        eprintln!("no share of the drive here: no UNC path tried");
    }
    for (n, form) in forms.iter().enumerate() {
        let db = Path::new(form);
        write(db, &format!("a{n}")).unwrap_or_else(|e| panic!("{form}: {e}"));
        let reader = open(db);
        // The same file to this program, whatever it is called. A share has
        // a name of its own; there the lock of the file itself, which holds
        // within one program too, keeps the writers out.
        if n < of_the_drive {
            assert!(matches!(open_err(&plain), DbError::Busy { .. }), "{form}");
        }
        let e = write(&plain, "no").unwrap_err();
        assert!(matches!(e, DbError::Busy { .. }), "{form}: {e:?}");
        drop(reader);
        compaction::compact(db).unwrap_or_else(|e| panic!("{form}: {e}"));
        let to = PathBuf::from(format!("{form}.{n}.duckdb"));
        let opts = extract::ExtractOpts {
            user: "t",
            ..Default::default()
        };
        extract::extract(db, &to, &opts).unwrap_or_else(|e| panic!("{form}: {e}"));
        assert!(api::head_commit(&to).unwrap() > 0);
    }
}

#[test]
fn a_panic_and_a_failed_opening_release_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let held = db.clone();
    std::panic::catch_unwind(move || {
        let _reader = open(&held);
        panic!("the caller's own");
    })
    .unwrap_err();
    assert_eq!(another_program_finds_it(&db), "free");

    set_schema_version(&db, "12");
    open_err(&db);
    assert_eq!(another_program_finds_it(&db), "free");
    // Of this program too: no wait.
    open_err(&db);
}

// --- the end: time limit and interrupt -------------------------------------

/// Wait until this process has `expected` guard threads of readers. A thread
/// gives itself its name after its start, and one that has been joined leaves
/// the list a moment later, so the list is looked at again for some seconds.
/// A thread that is left behind never leaves it: the guard of a reader that
/// is not closed waits for the time limit (10 minutes).
#[cfg(target_os = "linux")]
fn expect_guard_threads(expected: usize) {
    let start = Instant::now();
    while guard_threads() != expected {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "{} guard threads, not {expected}",
            guard_threads()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[cfg(target_os = "linux")]
fn guard_threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|t| std::fs::read_to_string(t.ok()?.path().join("comm")).ok())
        .filter(|name| name.trim() == "nodal-db reader")
        .count()
}

/// Run alone in its process, as it counts threads.
#[cfg(target_os = "linux")]
#[test]
#[ignore = "child process of no_thread_is_left_behind"]
fn helper_count_threads() {
    let (db, _) = helper_env();
    let reader = open(&db);
    expect_guard_threads(1);
    drop(reader);
    expect_guard_threads(0);
    for end in [
        |r: &Reader| r.interrupt_handle().interrupt(),
        |r: &Reader| r.close(),
    ] {
        let reader = open(&db);
        end(&reader);
        drop(reader);
        expect_guard_threads(0);
    }
    set_schema_version(&db, "12");
    open_err(&db);
    expect_guard_threads(0);
}

#[cfg(target_os = "linux")]
#[test]
fn no_thread_is_left_behind() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let mut child = run_helper("helper_count_threads", &db, &dir.path().join("unused"));
    assert!(child.wait().unwrap().success());
}

fn limited(db: &Path, limit: Duration) -> Reader {
    Reader::open(
        db,
        ReaderOptions {
            time_limit: Some(limit),
            ..options()
        },
    )
    .unwrap()
}

#[test]
fn the_time_limit_stops_a_running_query() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let limit = Duration::from_secs(1);
    let start = Instant::now();
    let reader = limited(&db, limit);
    let opened = start.elapsed();
    let e = reader.query(LONG_QUERY, &[]).unwrap_err();
    let took = start.elapsed();
    assert!(
        matches!(&e, DbError::TimeLimit { path, limit: l } if path == &db && *l == limit),
        "{e:?}"
    );
    assert!(
        took >= limit && took < opened + limit + Duration::from_millis(500),
        "{took:?}"
    );
    // The file was free before the call returned; the reader stays ended.
    assert_eq!(another_program_finds_it(&db), "free");
    let e = reader.query("SELECT 1", &[]).unwrap_err();
    assert!(matches!(e, DbError::TimeLimit { .. }), "{e:?}");
    reader.close();
    let e = reader.query("SELECT 1", &[]).unwrap_err();
    assert!(matches!(e, DbError::Api(_)), "{e:?}");
}

#[test]
fn the_time_limit_frees_the_file_of_an_idle_reader() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let reader = limited(&db, Duration::from_secs(1));
    let start = Instant::now();
    assert_eq!(another_program_finds_it(&db), "busy");
    std::thread::sleep(Duration::from_millis(1_500).saturating_sub(start.elapsed()));
    assert_eq!(another_program_finds_it(&db), "free");
    write(&db, "high").unwrap();
    let e = reader.query("SELECT 1", &[]).unwrap_err();
    assert!(matches!(e, DbError::TimeLimit { .. }), "{e:?}");
}

#[test]
fn an_interrupt_ends_the_running_and_the_waiting_calls() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let reader = open(&db);
    let handle = reader.interrupt_handle();
    std::thread::scope(|s| {
        let (sent, ended) = mpsc::channel();
        for _ in 0..3 {
            let (reader, sent) = (&reader, sent.clone());
            s.spawn(move || sent.send(reader.query(LONG_QUERY, &[]).map(drop)).unwrap());
        }
        // They run one after another: still in the first one.
        std::thread::sleep(Duration::from_millis(300));
        assert!(ended.try_recv().is_err());
        let start = Instant::now();
        handle.interrupt();
        for _ in 0..3 {
            let e = ended.recv().unwrap().unwrap_err();
            assert!(matches!(e, DbError::Interrupted { .. }), "{e:?}");
        }
        let took = start.elapsed();
        assert!(took < Duration::from_millis(500), "{took:?}");
    });
    assert_eq!(another_program_finds_it(&db), "free");
    handle.interrupt(); // again: nothing
    let e = reader.query("SELECT 1", &[]).unwrap_err();
    assert!(
        matches!(&e, DbError::Interrupted { limit: Some(l), .. } if l.as_secs() == 600),
        "{e:?}"
    );
}

/// One interrupt stops only the query of that moment, so one that comes just
/// before a query starts must be repeated. Sent here at many moments around
/// the start.
#[test]
fn an_interrupt_is_not_lost_around_the_start_of_a_query() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    for step in 0..10 {
        let reader = open(&db);
        let handle = reader.interrupt_handle();
        let start = Instant::now();
        std::thread::scope(|s| {
            s.spawn(move || {
                std::thread::sleep(Duration::from_micros(step * 200));
                handle.interrupt();
            });
            let e = reader.query(LONG_QUERY, &[]).unwrap_err();
            assert!(matches!(e, DbError::Interrupted { .. }), "{e:?}");
        });
        assert!(start.elapsed() < Duration::from_secs(1), "step {step}");
    }
}

#[test]
fn an_interrupt_ends_the_wait_for_a_busy_file() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let first = open(&db);
    let opening = ReaderOpening::new(
        &db,
        ReaderOptions {
            wait: Duration::from_secs(60),
            ..Default::default()
        },
    );
    let handle = opening.interrupt_handle();
    std::thread::scope(|s| {
        let waiting = s.spawn(move || opening.open().map(drop));
        std::thread::sleep(Duration::from_millis(150));
        let start = Instant::now();
        handle.interrupt();
        let e = waiting.join().unwrap().unwrap_err();
        assert!(matches!(e, DbError::Interrupted { .. }), "{e:?}");
        assert!(start.elapsed() < Duration::from_millis(500));
    });
    drop(first);
}

// --- what a file can be ----------------------------------------------------

fn set_schema_version(db: &Path, version: &str) {
    let conn = Connection::open(db).unwrap();
    conn.execute(
        "UPDATE database_property SET value = ? \
         WHERE lower(key) = 'schema_version' AND valid_to_commit IS NULL",
        [version],
    )
    .unwrap();
    conn.close().unwrap();
}

#[test]
fn a_file_that_is_no_nodal_db_database() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    std::fs::write(at("text.duckdb"), "not a database\n".repeat(1000)).unwrap();
    std::fs::write(at("empty.duckdb"), b"").unwrap();
    // A table that only looks like a pre-0.6 nodal-db's.
    let conn = Connection::open(at("plain.duckdb")).unwrap();
    conn.execute_batch("CREATE TABLE metadata (x INTEGER)")
        .unwrap();
    conn.close().unwrap();
    for (name, expected) in [
        ("text.duckdb", NotNodalDb::NotDuckdb),
        ("empty.duckdb", NotNodalDb::NotDuckdb),
        ("plain.duckdb", NotNodalDb::NoTables),
    ] {
        match open_err(&at(name)) {
            DbError::NotNodalDb { path, reason } => {
                assert_eq!((path, reason), (at(name), expected));
            }
            e => panic!("{name}: {e:?}"),
        }
    }
    for name in ["missing.duckdb", "what?.duckdb"] {
        let e = open_err(&at(name));
        assert!(matches!(e, DbError::Api(_)), "{name}: {e:?}");
    }
}

#[test]
fn a_file_of_another_schema_version() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    for (version, remedy, words) in [
        ("12", SchemaRemedy::Recreate, "re-create it"),
        ("14", SchemaRemedy::Update, "update nodal-db"),
        ("0.6-metadata", SchemaRemedy::Recreate, "re-create it"),
    ] {
        set_schema_version(&db, version);
        match open_err(&db) {
            DbError::SchemaMismatch {
                found,
                expected,
                message,
            } => {
                assert_eq!(found, version);
                assert_eq!(expected, compaction::SCHEMA_VERSION.to_string());
                assert_eq!(SchemaRemedy::of(&found), remedy);
                assert!(message.contains(words), "{message}");
            }
            e => panic!("{version}: {e:?}"),
        }
    }
}

#[cfg(unix)]
#[test]
fn a_file_without_permission() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let forbid = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    forbid(&db, 0o000);
    if std::fs::File::open(&db).is_ok() {
        return; // root may read everything
    }
    let e = open_err(&db);
    assert!(
        matches!(&e, DbError::NoPermission { path, .. } if path == &db),
        "{e:?}"
    );
    forbid(&db, 0o600);
    // The WAL alone may not be read.
    std::fs::write(wal_of(&db), b"x").unwrap();
    forbid(&wal_of(&db), 0o000);
    let e = open_err(&db);
    assert!(
        matches!(&e, DbError::NoPermission { path, .. } if path == &wal_of(&db)),
        "{e:?}"
    );
}

#[test]
fn a_damaged_file() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let bytes = std::fs::read(&db).unwrap();
    let cut = dir.path().join("cut.duckdb");
    std::fs::write(&cut, &bytes[..bytes.len() / 2]).unwrap();
    let e = open_err(&cut);
    assert!(
        matches!(&e, DbError::Damaged { path, .. } if path == &cut),
        "{e:?}"
    );

    // Overwritten in the middle: seen at the opening or in a query, and by
    // the same name.
    let mut bytes = bytes;
    let scribbled = dir.path().join("scribbled.duckdb");
    for b in bytes.iter_mut().skip(3 * 4096 + 64) {
        *b ^= 0xff;
    }
    std::fs::write(&scribbled, &bytes).unwrap();
    let e = open_err(&scribbled);
    assert!(matches!(e, DbError::Damaged { .. }), "{e:?}");
}

#[test]
fn a_wal_is_read_or_refused_and_never_altered() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let other = new_db(dir.path(), "other.duckdb");
    let head = api::head_commit(&db).unwrap();
    run_helper("helper_die_after_a_commit", &db, &dir.path().join("unused"))
        .wait()
        .unwrap();
    let bytes = |db: &Path| {
        (
            std::fs::read(db).unwrap(),
            std::fs::read(wal_of(db)).unwrap(),
        )
    };

    let before = bytes(&db);
    let reader = open(&db);
    assert_eq!(reader.head_commit(), head + 1);
    drop(reader);
    assert!(bytes(&db) == before, "the reader altered a file");

    std::fs::copy(wal_of(&db), wal_of(&other)).unwrap();
    let before = bytes(&other);
    match open_err(&other) {
        e @ DbError::UnreplayableWal {
            operation: WalOperation::Read,
            ..
        } => {
            let message = e.to_string();
            assert!(message.contains("to read the file"), "{message}");
            let DbError::UnreplayableWal { wal, .. } = e else {
                unreachable!()
            };
            assert_eq!(wal, wal_of(&other));
        }
        e => panic!("{e:?}"),
    }
    assert!(bytes(&other) == before, "the refusal altered a file");
}

/// A WAL beside another state of its own file. DuckDB has one sentence for a
/// file that is one checkpoint ahead, and another beyond; for a copy of the
/// file that went its own way it has whatever error the replay ends with.
#[test]
fn a_wal_of_another_state_of_the_file_is_told() {
    let dir = tempfile::tempdir().unwrap();
    let base = new_db(dir.path(), "base.duckdb");
    let sql = |db: &Path, sql: &str| Connection::open(db).unwrap().execute_batch(sql).unwrap();
    let copy = |from: &Path, name: &str| {
        let to = dir.path().join(name);
        std::fs::copy(from, &to).unwrap();
        to
    };
    let refused = |db: &Path| match open_err(db) {
        DbError::UnreplayableWal { wal, cause, .. } => {
            assert_eq!(wal, wal_of(db));
            cause
        }
        e => panic!("{e:?}"),
    };
    let stopped = copy(&base, "stopped.duckdb");
    run_helper(
        "helper_die_after_a_commit",
        &stopped,
        &dir.path().join("unused"),
    )
    .wait()
    .unwrap();
    let later = copy(&base, "later.duckdb");
    for begins in [
        "IO Error: This WAL was created for this database file, but",
        "IO Error: Failure while replaying WAL file",
    ] {
        sql(
            &later,
            "INSERT INTO commit (user, message) VALUES ('t', 'later')",
        );
        std::fs::copy(wal_of(&stopped), wal_of(&later)).unwrap();
        let cause = refused(&later);
        assert!(cause.starts_with(begins), "{cause}");
        assert!(cause.contains("checkpoint iteration"), "{cause}");
        std::fs::remove_file(wal_of(&later)).unwrap();
    }

    let own_way = copy(&base, "own_way.duckdb");
    sql(
        &own_way,
        "INSERT INTO commit (id, user, message) VALUES (1000, 't', 'own')",
    );
    sql(&stopped, "CREATE TABLE more (i INTEGER)");
    run_helper(
        "helper_die_after_a_drop",
        &stopped,
        &dir.path().join("unused"),
    )
    .wait()
    .unwrap();
    std::fs::copy(wal_of(&stopped), wal_of(&own_way)).unwrap();
    let cause = refused(&own_way);
    assert!(
        cause.contains("Error: Failure while replaying WAL file"),
        "{cause}"
    );
}

// --- what the connection is ------------------------------------------------

#[test]
fn a_reader_is_locked_down_and_never_spills() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let names = |dir: &Path| {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let before = names(dir.path());
    let reader = Reader::open(
        &db,
        ReaderOptions {
            memory_limit: Some("40MiB".into()),
            ..options()
        },
    )
    .unwrap();
    let e = reader
        .query(
            "SELECT count(*) FROM (SELECT DISTINCT hash(range) h, range FROM range(20000000))",
            &[],
        )
        .unwrap_err();
    assert!(
        matches!(&e, DbError::OutOfMemory { path, .. } if path == &db),
        "{e:?}"
    );
    assert_eq!(names(dir.path()), before);
    // It goes on after that, with what it was given.
    let t = reader
        .query("SELECT current_setting('threads')::BIGINT", &[])
        .unwrap();
    assert_eq!(int(&t), 1);
    let e = reader
        .query("SELECT * FROM read_text('/etc/hostname')", &[])
        .unwrap_err();
    assert!(e.to_string().contains("Permission Error"), "{e}");

    for (options, word) in [
        (
            ReaderOptions {
                threads: 0,
                ..options()
            },
            "threads",
        ),
        (
            ReaderOptions {
                time_limit: Some(Duration::ZERO),
                ..options()
            },
            "time_limit",
        ),
        (
            ReaderOptions {
                memory_limit: Some("much".into()),
                ..options()
            },
            "memory_limit",
        ),
    ] {
        let other = new_db(dir.path(), &format!("{word}.duckdb"));
        let e = Reader::open(&other, options).err().unwrap();
        assert!(
            matches!(&e, DbError::Api(m) if m.contains(word)),
            "{word}: {e:?}"
        );
    }
}

/// The views of a file with another read surface are not read, and no notice
/// of it comes up.
#[test]
fn a_reader_reads_this_builds_views() {
    let dir = tempfile::tempdir().unwrap();
    let db = new_db(dir.path(), "m.duckdb");
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "DROP VIEW alternative_current; \
         DROP MACRO TABLE nodal_read_surface; \
         CREATE OR REPLACE VIEW commit_log AS SELECT 'of the file' AS id",
    )
    .unwrap();
    conn.close().unwrap();
    let reader = open(&db);
    assert_eq!(
        int(&reader.query("SELECT max(id) FROM commit_log", &[]).unwrap()),
        reader.head_commit()
    );
    reader
        .query("SELECT * FROM alternative_current", &[])
        .unwrap();
    drop(reader);
    assert!(read_surface::take_notices().is_empty());
}
