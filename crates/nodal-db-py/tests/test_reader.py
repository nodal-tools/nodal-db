"""The reader in Python (``Database.reader``): its errors and their
attributes, Ctrl+C, collection, threads, a fork, and its tables without
``pyarrow``. What the reader does to the file's lock is tested in the core
(``crates/nodal-db-core/tests/model_reader.rs``); here it is checked through
another Python process where the skin has a part in it.
"""

import gc
import inspect
import os
import shutil
import signal
import subprocess
import sys
import threading
import time

import polars as pl
import pyarrow as pa
import pytest

import nodal_db

duckdb = pytest.importorskip("duckdb", reason="the [test] extra is not installed")

# 8 * 10^9 rows: many seconds on one thread.
LONG_QUERY = "SELECT sum(a.range * b.range) FROM range(80000) a, range(100000) b"

posix = pytest.mark.skipif(os.name != "posix", reason="Windows has no fork and no SIGUSR1")


@pytest.fixture
def db(tmp_path):
    return nodal_db.init(str(tmp_path / "m.duckdb"), default_alternative="Base")


def python(code, *args, **options):
    """Start `code` in another Python process; it says "ready" first."""
    return subprocess.Popen(
        [sys.executable, "-c", code, *args],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        **options,
    )


TRY_TO_WRITE = """
import sys, duckdb
try:
    duckdb.connect(sys.argv[1]).close()
    print("free")
except duckdb.IOException as e:
    busy = "Cannot open file" if sys.platform == "win32" else "Could not set lock"
    print("busy" if busy in str(e) else e)
"""


def another_program_finds(db):
    with python(TRY_TO_WRITE, db.path) as p:
        return p.communicate()[0].strip()


def rows(table):
    return list(zip(*pa.table(table).to_pydict().values(), strict=True))


# --- what a reader is --------------------------------------------------------


def test_reader_attributes_and_query(db):
    db.ensure_alternative("high", user="t")
    with db.reader() as r:
        assert r.path == db.path
        assert r.schema_version == "13"
        assert r.properties["schema_version"] == "13"
        assert set(r.properties) >= {"db_identity", "created_by"}
        head = r.head_commit
        t = r.query(
            "SELECT ?::BIGINT AS n, ? AS s, ? AS b, ? AS f, ? IS NULL AS none",
            [2**62, "päivä", True, 0.5, None],
        )
        assert isinstance(t, nodal_db.ArrowTable)
        assert str(inspect.signature(nodal_db.Reader.query)) == "(self, /, sql, values=())"
        assert (t.column_names, len(t)) == (["n", "s", "b", "f", "none"], 1)
    # A table outlives its reader and can be taken more than once.
    for _ in range(2):
        assert rows(t) == [(2**62, "päivä", True, 0.5, True)]
    assert head == db.head_commit()
    with pytest.raises(nodal_db.ApiError, match="closed"):
        r.query("SELECT 1")
    r.close()


@pytest.mark.parametrize(
    "call, text",
    [
        (lambda db: db.reader(wait=-1), "wait is a number of seconds"),
        (lambda db: db.reader(wait=float("nan")), "wait is a number of seconds"),
        (lambda db: db.reader(time_limit=0), "time_limit must be longer"),
        (lambda db: db.reader(time_limit=float("inf")), "above 0, or None for no limit"),
        (lambda db: db.reader(threads=0), "threads must be from 1 to 1024"),
        (lambda db: db.reader(threads=1025), "threads must be from 1 to 1024"),
        (lambda db: db.reader(threads=-1), "threads is 1 or more"),
        (lambda db: db.reader(threads=2**64), "threads is 1 or more"),
        (lambda db: db.reader().values(db.reader, part_size=-1), "part_size is 1 or more"),
        (lambda db: db.reader().query("SELECT ?", []), "the query cannot run"),
        (lambda db: db.reader().query("SELECT no_such_column"), "the query cannot run"),
        (lambda db: db.reader().query("SELECT FROM WHERE"), "the query cannot run"),
        (lambda db: db.reader(memory_limit="much"), "memory_limit"),
        (lambda db: db.reader().query("SELECT ?", ["x", object()]), "a query value is"),
        (lambda db: db.reader().query("SELECT ?", "x"), "a list or tuple"),
        (lambda db: db.reader().query("SELECT ?", [2**64]), "64 bits"),
        (lambda db: db.reader().query("USE temp"), "takes one SQL query"),
    ],
)
def test_arguments_that_make_no_sense(db, call, text):
    with pytest.raises(nodal_db.ApiError, match=text):
        call(db)


@pytest.mark.skipif(sys.platform != "linux", reason="closing a file ends its locks")
def test_a_file_changed_under_the_reader(db, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with nodal_db.open(os.path.basename(db.path)).reader() as r:
        os.mkdir("elsewhere")
        os.chdir("elsewhere")
        r.structure()
        with open(db.path, "rb") as f:
            f.read(12)
        r.structure()
        write = "import sys, duckdb; duckdb.connect(sys.argv[1]).execute('CREATE TABLE t (i INT)')"
        subprocess.run([sys.executable, "-c", write, db.path], check=True)
        with pytest.raises(nodal_db.FileChanged, match="no copy, no hash"):
            r.value_keys()


@posix
def test_a_hard_link_is_no_change_of_the_file(db, tmp_path):
    with db.reader() as r:
        os.link(db.path, tmp_path / "link.duckdb")
        r.structure()
        os.remove(tmp_path / "link.duckdb")
        r.structure()


@posix
@pytest.mark.parametrize(
    "change", [lambda p: os.chmod(p, 0o640), os.utime], ids=["chmod", "touch"]
)
def test_what_looks_like_a_write_is_a_change_of_the_file(db, change):
    with db.reader() as r:
        r.structure()
        change(db.path)
        with pytest.raises(nodal_db.FileChanged):
            r.structure()


@posix
def test_a_copy_with_equal_size_and_time_is_a_change_of_the_file(db, tmp_path):
    other = str(tmp_path / "other.duckdb")
    shutil.copy(db.path, other)
    for path, old, mode in ((db.path, 1, 0o644), (other, 2, 0o600)):
        with duckdb.connect(path) as c:
            c.execute(f"CREATE TABLE t AS SELECT range + {old} AS i FROM range(200000)")
        os.chmod(path, mode)
        os.utime(path, ns=(10**18, 10**18))
    assert os.path.getsize(db.path) == os.path.getsize(other)
    with db.reader() as r:
        r.query("SELECT i FROM t LIMIT 10")
        subprocess.run(["cp", "-p", other, db.path], check=True)
        with pytest.raises(nodal_db.FileChanged):
            r.query("SELECT sum(i) FROM t")


def test_an_empty_table_without_types_is_no_keys(db):
    with db.reader() as r:
        keys = pl.DataFrame({"parameter_id": [], "entity_id": [], "alternative_id": []})
        assert list(r.values(keys)) == []


def test_a_query_takes_the_whole_numbers_of_other_libraries(db):
    class Int64:
        def __index__(self):
            return 2**53 + 1

    with db.reader() as r:
        assert rows(r.query("SELECT ? AS n", [Int64()])) == [(2**53 + 1,)]


def test_query_reaches_polars_without_pyarrow(db):
    pytest.importorskip("polars", reason="polars is not installed")
    code = """
import sys
sys.modules["pyarrow"] = None  # every `import pyarrow` fails now
import nodal_db, polars
with nodal_db.open(sys.argv[1]).reader() as r:
    sql = "SELECT range AS i, 'n' || range AS s, [range, 0.5::DOUBLE] AS l FROM range(?)"
    full, empty = (polars.DataFrame(r.query(sql, [n])) for n in (5000, 0))
print(full.shape, full.row(4999), empty.shape, full.schema == empty.schema)
"""
    with python(code, db.path) as p:
        out = p.communicate()[0].strip()
    assert out == "(5000, 3) (4999, 'n4999', [4999.0, 0.5]) (0, 3) True"


# --- who waits, and the errors -------------------------------------------------


def test_busy_says_who_holds_the_file(db):
    batch = pa.record_batch({"entity": ["u1"], "value": [1.0]})

    def write():
        db.write_parameter("unit", "capacity", "Base", batch, user="t")

    with db.reader() as r:
        start = time.monotonic()
        with pytest.raises(nodal_db.Busy) as ei:
            write()
        assert time.monotonic() - start < 3
        assert (ei.value.path, ei.value.holder) == (db.path, "this_program")
        assert 1.8 < ei.value.waited < 3
        assert another_program_finds(db) == "busy"
        head = r.head_commit
    write()
    assert db.head_commit() > head

    hold = "import sys, duckdb; c = duckdb.connect(sys.argv[1]); print('ready', flush=True); "
    with python(hold + "sys.stdin.read()", db.path) as p:
        assert p.stdout.readline() == "ready\n"
        start = time.monotonic()
        with pytest.raises(nodal_db.Busy) as ei:
            db.reader(wait=0.3)
        assert 0.3 <= time.monotonic() - start < 0.6
        assert ei.value.holder == "other_program"
        threading.Timer(1.0, p.stdin.close).start()
        with db.reader(wait=30):
            pass
        p.wait()


def damaged_file(db, tmp_path):
    with open(db.path, "rb") as f:
        whole = f.read()
    cut = tmp_path / "cut.duckdb"
    cut.write_bytes(whole[: len(whole) // 2])
    return nodal_db.open(str(cut))


def test_errors_carry_their_attributes(db, tmp_path):
    def err(cls, parent, db):
        with pytest.raises(cls) as ei:
            db.reader(wait=0)
        assert issubclass(cls, parent)
        return ei.value

    text = tmp_path / "text.duckdb"
    text.write_text("no database")
    e = err(nodal_db.NotNodalDb, nodal_db.ApiError, nodal_db.open(str(text)))
    assert (e.path, e.reason) == (str(text), "not_duckdb")

    plain = str(tmp_path / "plain.duckdb")
    duckdb.connect(plain).close()
    e = err(nodal_db.NotNodalDb, nodal_db.ApiError, nodal_db.open(plain))
    assert (e.path, e.reason) == (plain, "no_tables")

    cut = damaged_file(db, tmp_path)
    e = err(nodal_db.Damaged, nodal_db.DatabaseError, cut)
    assert e.path == cut.path and "Could not read" in e.cause

    wal = db.path + ".wal"
    for version, remedy in (("12", "recreate"), ("14", "update")):
        con = duckdb.connect(db.path)
        con.execute(
            "UPDATE database_property SET value = ? WHERE key = 'schema_version'", [version]
        )
        con.close()
        e = err(nodal_db.SchemaMismatch, nodal_db.ApiError, db)
        assert (e.found, e.expected, e.remedy) == (version, "13", remedy)

    if os.name == "posix" and os.geteuid() != 0:
        os.chmod(db.path, 0)
        e = err(nodal_db.NoPermission, nodal_db.DatabaseError, db)
        assert e.path == db.path and "ermission denied" in e.cause
        os.chmod(db.path, 0o600)

    code = (
        "import sys, os, duckdb; c = duckdb.connect(sys.argv[1]); "
        "c.execute('CREATE TABLE t (i INTEGER)'); os._exit(1)"
    )
    other = nodal_db.init(str(tmp_path / "other.duckdb"))
    with python(code, other.path) as p:
        p.wait()
    os.replace(other.path + ".wal", wal)
    e = err(nodal_db.UnreplayableWal, nodal_db.NodalDbError, db)
    assert e.wal == wal and "WAL" in e.cause


def test_a_wal_of_an_earlier_state_of_the_file(db):
    code = (
        "import sys, os, duckdb; c = duckdb.connect(sys.argv[1]); "
        "c.execute('CREATE TABLE t (i INTEGER)'); os._exit(1)"
    )
    with open(db.path, "rb") as f:
        before = f.read()
    with python(code, db.path) as p:
        p.wait()
    wal = db.path + ".wal"
    os.replace(wal, wal + ".kept")
    with open(db.path, "wb") as f:
        f.write(before)
    with duckdb.connect(db.path) as con:
        con.execute("CREATE TABLE later (i INTEGER)")
    os.replace(wal + ".kept", wal)
    with pytest.raises(nodal_db.UnreplayableWal) as ei:
        db.reader(wait=0)
    assert ei.value.wal == wal and "checkpoint iteration" in ei.value.cause


def test_out_of_memory_leaves_the_reader_open(db):
    with db.reader(memory_limit="40MiB") as r:
        with pytest.raises(nodal_db.OutOfMemory) as ei:
            r.query("SELECT count(*) FROM (SELECT DISTINCT hash(range), range FROM range(20000000))")
        assert isinstance(ei.value, nodal_db.DatabaseError) and ei.value.path == db.path
        assert rows(r.query("SELECT 1")) == [(1,)]


# --- the end of a reader -------------------------------------------------------


def test_time_limit_and_interrupt(db):
    with db.reader(time_limit=1) as r:
        start = time.monotonic()
        with pytest.raises(nodal_db.TimeLimit) as ei:
            r.query(LONG_QUERY)
        assert time.monotonic() - start < 1.5
        assert (ei.value.path, ei.value.limit) == (db.path, 1.0)
        db.ensure_alternative("high", user="t")  # the file is free in the block

    with db.reader(time_limit=None) as r:
        at = []

        def stop():
            at.append(time.monotonic())
            r.interrupt()

        threading.Timer(0.3, stop).start()
        with pytest.raises(nodal_db.Interrupted) as ei:
            r.query(LONG_QUERY)
        assert time.monotonic() - at[0] < 0.5
        assert (ei.value.path, ei.value.limit) == (db.path, None)
        with pytest.raises(nodal_db.Interrupted):
            r.query("SELECT 1")


def test_collecting_a_reader_releases_the_file(db):
    def forget():
        r = db.reader()
        r.query("SELECT 1")
        loop = [r]
        loop.append(loop)  # only the collector finds it

    forget()
    gc.collect()
    assert another_program_finds(db) == "free"


# Windows sends Ctrl+C to every program of a console, so this one gets a
# console of its own and sends it there itself when it is told to.
CTRL_C = """
import os, signal, sys, threading, time, nodal_db
if sys.platform == "win32":
    import ctypes
    ctypes.windll.kernel32.SetConsoleCtrlHandler(None, False)  # not ignored
    def send():
        sys.stdin.readline()
        os.kill(0, signal.CTRL_C_EVENT)
    threading.Thread(target=send, daemon=True).start()
db = nodal_db.open(sys.argv[1])
what, sql = sys.argv[2:]
try:
    if what == "waiting":
        first = db.reader()
        print("ready", flush=True)
        db.reader(wait=60)
    else:
        with db.reader() as r:
            print("ready", flush=True)
            if what == "query":
                r.query(sql)
            else:
                time.sleep(60)
except KeyboardInterrupt:
    print("KeyboardInterrupt", time.monotonic(), flush=True)
if what == "waiting":
    first.query("SELECT 1")  # the other reader goes on
    first.close()
db.ensure_alternative("after", user="t")  # no wait: the file is free
try:
    with open("/proc/self/task/%d/comm" % threading.get_native_id()):
        names = [open("/proc/self/task/%s/comm" % t).read() for t in os.listdir("/proc/self/task")]
        print("left behind:", [n for n in names if n.startswith("nodal-db")])
except FileNotFoundError:
    print("left behind: []")
"""


@pytest.mark.parametrize("what", ["query", "waiting", "between calls"])
def test_ctrl_c(db, what):
    windows = sys.platform == "win32"
    options = {"creationflags": subprocess.CREATE_NEW_CONSOLE} if windows else {}
    with python(CTRL_C, db.path, what, LONG_QUERY, **options) as p:
        assert p.stdout.readline() == "ready\n"
        time.sleep(0.3)  # into the query, the wait or the sleep
        sent = time.monotonic()
        if windows:
            p.stdin.write("now\n")
            p.stdin.flush()
        else:
            p.send_signal(signal.SIGINT)
        word, at = p.stdout.readline().split()
        assert word == "KeyboardInterrupt"
        assert float(at) - sent < 0.5
        assert p.stdout.readline().strip() == "left behind: []"
        assert p.wait() == 0


@posix
def test_a_signal_handler_that_does_not_raise_stops_nothing(db):
    seen = []
    old = signal.signal(signal.SIGUSR1, lambda *_: seen.append(1))
    try:
        with db.reader() as r:
            threading.Timer(0.1, os.kill, (os.getpid(), signal.SIGUSR1)).start()
            sql = "SELECT count(*) FROM range(40000) a, range(20000) b WHERE a.range <> b.range"
            assert rows(r.query(sql)) == [(40000 * 20000 - 20000,)]
        assert seen == [1]
    finally:
        signal.signal(signal.SIGUSR1, old)


def test_calls_of_several_threads_take_turns(db):
    answers = []
    with db.reader() as r:
        threads = [
            threading.Thread(
                target=lambda n=n: answers.append(
                    rows(r.query("SELECT ?, count(*) FROM range(1000000)", [n]))
                )
            )
            for n in range(8)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    assert sorted(answers) == [[(n, 1000000)] for n in range(8)]


FORK = """
import os, sys, nodal_db
db = nodal_db.open(sys.argv[1])
r = db.reader()
child = os.fork()
if child == 0:
    out = []
    try:
        r.query("SELECT 1")
    except nodal_db.ApiError as e:
        out.append("parent process" in str(e))
    r.interrupt()
    r.close()
    del r  # must not wait for the guard thread, which is not here
    with db.reader() as own:  # two readers of two processes
        out.append(len(own.query("SELECT 1")))
    try:
        db.ensure_alternative("high", user="t")
    except nodal_db.Busy as e:
        out.append(e.holder)
    print(out, flush=True)
    os._exit(0)
os.waitpid(child, 0)
print(len(r.query("SELECT 1")), flush=True)
sys.stdin.readline()
"""


@posix
def test_a_fork_leaves_the_parents_reader_alone(db):
    with python(FORK, db.path) as p:
        assert p.stdout.readline() == "[True, 1, 'other_program']\n"
        assert p.stdout.readline() == "1\n"
        assert another_program_finds(db) == "busy"
        p.stdin.close()
        assert p.wait() == 0
    assert another_program_finds(db) == "free"
