"""Run built Talend jobs locally against dummies only: local Postgres, dummy SMTP, network guard.

Safety, in three layers:
  1. the context file we pass sets every host/port/user/password/key/email to a local dummy
     (`local_context` refuses to write a value that still looks like a real host, URL, IP or email);
  2. tSendMail nodes are rewritten to the dummy SMTP server when the job is imported (talend_build.local_mail);
  3. the job JVM runs under nb.guard.LocalOnlySecurityManager: any non-loopback connect or DNS lookup is refused.
"""
import csv
import io
import os
import re
import subprocess
import time
import zipfile
from pathlib import Path

from talend_build import JDK, OUT, ROOT, SMTP_SINK_PORT, WORK, PATHS

PG_BIN = ROOT / PATHS["talend_java_env"] / "Library" / "bin"
PG_DATA = WORK / "pgdata"
PG_PORT = 54329
PG_DB = "nbtest"
PG_USER = "nbtest"
GUARD_JAR = WORK / "guard" / "nb-guard.jar"
GUARD_SRC = Path(__file__).resolve().parent / "guard"
RUN_ROOT = WORK / "run"

PG_TYPES = {"String": "text", "Integer": "integer", "Long": "bigint", "Date": "timestamp", "BigDecimal": "numeric",
            "Double": "double precision", "Boolean": "boolean", "Short": "smallint", "Float": "real",
            "Character": "text", "Object": "text"}

DUMMY_EMAIL = "talend-local@dummy.invalid"
# context keys -> local dummy value (first match wins; keys compared lower-case)
LOCAL_OVERRIDES = [
    (r"javaurl|jdbc|url$", "jdbc:postgresql://localhost:%d/%s" % (PG_PORT, PG_DB)),
    (r"server|host", "localhost"),
    (r"port$", str(PG_PORT)),
    (r"database|dbname", PG_DB),
    (r"password|passwd|pwd|secret|saltkey|token|apikey", "dummy"),
    (r"username|user$|login", PG_USER),
    (r"e?mail", DUMMY_EMAIL),
]
LOOKS_REMOTE = re.compile(r"\b\d{1,3}(\.\d{1,3}){3}\b|://|@|\.(com|in|net|org|io|local)\b", re.I)
LOCAL_OK = re.compile(r"^(localhost|127\.0\.0\.1|jdbc:postgresql://localhost:\d+/\w+|%s)$" % re.escape(DUMMY_EMAIL))


# --------------------------------------------------------------------------- Postgres
def psql(sql, db=PG_DB, csv_out=False):
    cmd = [str(PG_BIN / "psql.exe"), "-h", "127.0.0.1", "-p", str(PG_PORT), "-U", PG_USER, "-d", db,
           "-v", "ON_ERROR_STOP=1", "-q", "-X"]
    # SQL on stdin as UTF-8: a Windows command line reaches psql in the ANSI code page (an em dash -> 0x97)
    cmd += ["--csv", "-f", "-"] if csv_out else ["-f", "-"]
    r = subprocess.run(cmd, input=sql, capture_output=True, text=True, encoding="utf-8",
                       env=dict(os.environ, PGCLIENTENCODING="UTF8"))
    if r.returncode:
        raise RuntimeError("psql failed: %s\n%s" % (r.stderr.strip(), sql[:500]))
    if not csv_out:
        return r.stdout
    # csv.DictReader skips blank lines, but psql writes a one-column NULL row as a blank line: keep it
    rows = list(csv.reader(io.StringIO(r.stdout)))
    if not rows:
        return []
    header = rows[0]
    return [dict(zip(header, row if row else [None] * len(header))) for row in rows[1:]]


def pg_running():
    try:
        psql("select 1", db="postgres")
        return True
    except Exception:
        return False


def ensure_pg():
    """Start the local Postgres (127.0.0.1:54329 only, trust auth for nbtest) and create the test database."""
    if not PG_DATA.exists():
        subprocess.run([str(PG_BIN / "initdb.exe"), "-D", str(PG_DATA), "-U", PG_USER, "--auth=trust", "-E", "UTF8",
                        "--locale=C"], check=True, capture_output=True)
        with open(PG_DATA / "postgresql.conf", "a") as f:
            f.write("listen_addresses = 'localhost'\nport = %d\ntimezone = 'Asia/Kolkata'\n" % PG_PORT)
    if not pg_running():
        # detached, output to a log file: pg_ctl -w would otherwise keep our pipes open
        subprocess.Popen([str(PG_BIN / "pg_ctl.exe"), "-D", str(PG_DATA), "-l", str(WORK / "pg.log"), "start"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL,
                         creationflags=0x00000008 | 0x00000200)   # DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP
        for _ in range(60):
            if pg_running():
                break
            time.sleep(0.5)
        else:
            raise RuntimeError("local Postgres did not start, see %s" % (WORK / "pg.log"))
    if not psql("select 1 from pg_database where datname = '%s'" % PG_DB, db="postgres", csv_out=True):
        psql("create database %s" % PG_DB, db="postgres")


def qi(name):
    return '"%s"' % name.replace('"', '""')


def create_table(schema, table, columns, quote_case=False):
    """columns: [(name, talend_type)]. quote_case keeps the exact case (source tables written with quoted
    upper-case names); otherwise names are lower-case like Talend's CONVERT_COLUMN_TABLE_TO_LOWERCASE."""
    fix = (lambda s: s) if quote_case else str.lower
    psql("create schema if not exists %s; drop table if exists %s.%s; create table %s.%s (%s)" % (
        qi(fix(schema)), qi(fix(schema)), qi(fix(table)), qi(fix(schema)), qi(fix(table)),
        ", ".join("%s %s" % (qi(fix(c)), PG_TYPES.get(t, "text")) for c, t in columns)))


def insert_rows(schema, table, columns, rows, quote_case=False):
    fix = (lambda s: s) if quote_case else str.lower

    def lit(v):
        if v is None:
            return "null"
        if isinstance(v, (int, float)):
            return str(v)
        return "'%s'" % str(v).replace("'", "''")
    if rows:
        psql("insert into %s.%s (%s) values %s" % (
            qi(fix(schema)), qi(fix(table)), ", ".join(qi(fix(c)) for c in columns),
            ", ".join("(%s)" % ", ".join(lit(v) for v in r) for r in rows)))


def read_table(schema, table, quote_case=False):
    fix = (lambda s: s) if quote_case else str.lower
    return psql("select * from %s.%s" % (qi(fix(schema)), qi(fix(table))), csv_out=True)


# --------------------------------------------------------------------------- context
def local_context(keys, names, extra=None):
    """Build the job's context: `names` supplies non-secret values (schema/table names, flags) and every
    connection/credential/email key is replaced by a local dummy. Raises if a value still looks remote."""
    ctx = {}
    for k in keys:
        v = names.get(k)
        for pattern, dummy in LOCAL_OVERRIDES:
            if re.search(pattern, k.lower()):
                v = dummy
                break
        ctx[k] = "" if v is None else str(v)
    ctx.update(extra or {})
    for k, v in ctx.items():
        if v and LOOKS_REMOTE.search(v) and not LOCAL_OK.match(v):
            raise ValueError("context %s still looks like a real host/URL/email; refusing to run" % k)
    return ctx


def write_context_file(ctx, path, sep=","):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join("%s%s%s\n" % (k, sep, v) for k, v in ctx.items()), encoding="utf-8")
    return path


# --------------------------------------------------------------------------- running a built job
def build_guard():
    if GUARD_JAR.exists():
        return GUARD_JAR
    classes = GUARD_JAR.parent / "classes"
    srcs = [str(p) for p in GUARD_SRC.rglob("*.java")]
    subprocess.run([str(JDK / "bin" / "javac.exe"), "--release", "11", "-d", str(classes)] + srcs, check=True)
    subprocess.run([str(JDK / "bin" / "jar.exe"), "cf", str(GUARD_JAR), "-C", str(classes), "."], check=True)
    return GUARD_JAR


def guard_selftest():
    """Fail closed: refuse to run any job if the guard does not block an outside connection."""
    r = subprocess.run([str(JDK / "bin" / "java.exe"), "-Djava.security.manager=nb.guard.LocalOnlySecurityManager",
                        "-cp", str(build_guard()), "nb.guard.SelfTest"], capture_output=True, text=True)
    if r.returncode:
        raise RuntimeError("network guard self-test failed:\n" + r.stdout + r.stderr)


def extract(zip_path, job):
    dst = RUN_ROOT / job / "build"
    if not dst.exists() or dst.stat().st_mtime < Path(zip_path).stat().st_mtime:
        import shutil
        shutil.rmtree(dst, ignore_errors=True)
        zipfile.ZipFile(zip_path).extractall(dst)
    return dst


def builds(job):
    """Build zips of exactly this job (<job>_<version>.zip; not <job>_log_1.9.zip of another job)."""
    return [p for p in OUT.glob(job + "_*.zip") if re.fullmatch(re.escape(job) + r"_\d+(\.\d+)*\.zip", p.name)]


def run_job(job, context_params, zip_path=None, timeout=600):
    """Run a built job under the network guard. Returns (exit_code, output, blocked_attempts)."""
    guard_selftest()
    zip_path = zip_path or max(builds(job), key=os.path.getmtime)
    root = extract(zip_path, job)
    job_dir = root / job
    bat = (job_dir / (job + "_run.bat")).read_text(encoding="utf-8", errors="replace")
    m = re.search(r" -cp (\S+) (\S+) ", bat)
    classpath, main = m.group(1), m.group(2)
    blocked_log = RUN_ROOT / job / "blocked.log"
    blocked_log.unlink(missing_ok=True)
    cmd = [str(JDK / "bin" / "java.exe"), "-Xms256m", "-Xmx2g",
           "-Djava.security.manager=nb.guard.LocalOnlySecurityManager", "-Dnb.guard.log=" + str(blocked_log),
           "-Dtalend.component.manager.m2.repository=" + str(root / "lib"),
           "-cp", str(GUARD_JAR) + ";" + classpath, main, "--context=Default"]
    for k, v in context_params.items():
        cmd += ["--context_param", "%s=%s" % (k, v)]
    r = subprocess.run(cmd, cwd=str(job_dir), capture_output=True, text=True, encoding="utf-8", errors="replace",
                       timeout=timeout)
    blocked = blocked_log.read_text().splitlines() if blocked_log.exists() else []
    return r.returncode, r.stdout + r.stderr, blocked
