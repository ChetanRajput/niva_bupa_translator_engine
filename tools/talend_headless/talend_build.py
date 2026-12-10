"""Build Talend jobs headlessly with the local Talend Open Studio (no GUI clicks).

Usage (repo root):
  python tools/talend_headless/talend_build.py --jobs claims_payment --import ../talend_repo_clean/claims_payment
  python tools/talend_headless/talend_build.py --compile-only

What it does:
  1. compiles BuildApp.java against Studio's own jars into a small plugin jar (Java 11 from .conda_talend);
  2. prepares a private Studio configuration + workspace under %USERPROFILE%/nbt/ (Studio's own
     configuration and workspace are only read, never changed; the Maven repo is shared through a junction);
  3. launches Studio's OSGi runtime headless with our application: import items, then Build Job per job.
Built zips land in %USERPROFILE%/nbt/out/<job>_<version>.zip (same as right-click -> Build Job).
Studio must be closed while this runs (the Maven repo is shared).
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
PATHS = json.loads((ROOT / "config" / "paths.json").read_text(encoding="utf-8"))
STUDIO = Path(PATHS["talend_studio"])
JDK = ROOT / PATHS["talend_java_env"] / "Library" / "lib" / "jvm"
# Short root on purpose: Talend workspaces and builds hit Windows MAX_PATH (260) under the repo path.
WORK = Path.home() / "nbt"
PLUGIN_JAR = WORK / "nb.talend.headless_1.0.0.jar"
CONFIG = WORK / "configuration"
WORKSPACE = WORK / "workspace"
OUT = WORK / "out"
LOCAL_PROJECT = "LOCAL_PROJECT"
REDACTED = "@@REDACTED@@"   # marker written by tools/extract_clean_repo.py
# tRunJob: name="PROCESS" value="<label>" ... name="PROCESS:PROCESS_TYPE_PROCESS" value="[<project>:]<id>"
SMTP_SINK_PORT = 2525       # tools/talend_headless/smtp_sink.py
SENDMAIL_NODE = re.compile(r'<node componentName="tSendMail".*?</node>', re.S)
RUNJOB_REF = re.compile(r'(name="PROCESS" value=")([^"]*)("(?:(?!<node ).)*?name="PROCESS:PROCESS_TYPE_PROCESS" '
                        r'value=")(?:[\w-]+:)?(_[\w-]+)"', re.S)

# Studio configuration files the headless run needs (connections are encrypted with studio.keys).
CONFIG_FILES = ["config.ini", "connection_user.properties", "studio.keys", "maven_user_settings.xml",
                "LibrariesIndex.xml", "MavenUriIndex.xml", "library_data.index"]


def studio_classpath():
    jars = []
    for p in (STUDIO / "plugins").iterdir():
        if p.suffix == ".jar":
            jars.append(p)
        elif p.is_dir():
            jars.extend(p.rglob("*.jar"))
            if (p / "META-INF").is_dir():
                jars.append(p)          # exploded bundle: classes at its root
    return os.pathsep.join(str(j) for j in jars)


def compile_plugin():
    classes = WORK / "classes"
    shutil.rmtree(classes, ignore_errors=True)
    classes.mkdir(parents=True)
    argfile = WORK / "javac.args"
    argfile.write_text('-cp "%s"\n' % studio_classpath().replace("\\", "/"), encoding="utf-8")
    srcs = [str(s) for s in (HERE / "src").rglob("*.java")]
    subprocess.run([str(JDK / "bin" / "javac.exe"), "-nowarn", "-encoding", "UTF-8", "--release", "11",
                    "@" + str(argfile), "-d", str(classes)] + srcs, check=True)
    shutil.copy(HERE / "plugin.xml", classes / "plugin.xml")
    PLUGIN_JAR.unlink(missing_ok=True)
    subprocess.run([str(JDK / "bin" / "jar.exe"), "cfm", str(PLUGIN_JAR), str(HERE / "META-INF" / "MANIFEST.MF"),
                    "-C", str(classes), "."], check=True)
    print("plugin jar:", PLUGIN_JAR)


def prepare_config():
    CONFIG.mkdir(parents=True, exist_ok=True)
    for name in CONFIG_FILES:
        src = STUDIO / "configuration" / name
        if src.exists():
            shutil.copy(src, CONFIG / name)
    for sub in [".settings"]:
        if (STUDIO / "configuration" / sub).is_dir() and not (CONFIG / sub).exists():
            shutil.copytree(STUDIO / "configuration" / sub, CONFIG / sub)
    m2 = CONFIG / ".m2"
    if not m2.exists():         # share Studio's Maven repo (no copy, no admin rights needed for a junction)
        subprocess.run(["cmd", "/c", "mklink", "/J", str(m2), str(STUDIO / "configuration" / ".m2")],
                       check=True, stdout=subprocess.DEVNULL)
    sc = CONFIG / "org.eclipse.equinox.simpleconfigurator"
    sc.mkdir(exist_ok=True)
    lines = (STUDIO / "configuration" / "org.eclipse.equinox.simpleconfigurator" / "bundles.info") \
        .read_text(encoding="utf-8").splitlines()
    plugins_url = (STUDIO / "plugins").as_uri() + "/"
    fixed = []
    for line in lines:          # bundle paths are relative to Studio; make them absolute for the private config
        parts = line.split(",")
        if len(parts) >= 5 and parts[2].startswith("plugins/"):
            parts[2] = plugins_url + parts[2][len("plugins/"):]
        fixed.append(",".join(parts))
    fixed.append("nb.talend.headless,1.0.0,%s,4,false" % PLUGIN_JAR.as_uri())
    (sc / "bundles.info").write_text("\n".join(fixed) + "\n", encoding="utf-8")
    if not WORKSPACE.exists():  # private copy of Studio's (empty) local project
        shutil.copytree(STUDIO / "workspace", WORKSPACE, ignore=shutil.ignore_patterns("temp", "target", "*.lock", ".lock"))


def stage_import(src: Path) -> Path:
    """Copy one exported folder into an importable layout. The import needs a talend.project at the root;
    the clean extract has none, so we use the local project's (its migrations are already done, so Studio
    does not try to migrate items that came from a newer 8.0.1 patch). Prod context files are left out."""
    # unique per source folder: two exported folders can share a name under different parents
    dst = WORK / "import" / ("%s_%s" % (src.name.replace(" ", "_"), zlib.crc32(str(src).encode()) % 10 ** 6))
    shutil.rmtree(dst, ignore_errors=True)
    shutil.copytree(src, dst, ignore=shutil.ignore_patterns("context_*", "*_prod*.csv", "*_prod*.txt"))
    shutil.copy(WORKSPACE / "LOCAL_PROJECT" / "talend.project", dst / "talend.project")
    # The clean extract replaced secrets with a bare marker, which is not valid Java in generated code.
    # Make it a Java string literal; the local runs supply their own credentials through context params.
    labels = {}
    for prop in dst.rglob("*.properties"):
        m = re.search(r'<TalendProperties:Property [^>]*?\bid="([^"]+)" label="([^"]+)"', prop.read_text(encoding="utf-8"))
        if m:
            labels[m.group(1)] = m.group(2)

    def child_by_id(m):
        # tRunJob: Studio resolves the child by id when a job is opened, so a stale PROCESS label
        # (e.g. "claims_payment_phoenix_old") still works in the GUI. Headless code generation uses the
        # label as written, so set it from the id. The id's project prefix ("NIVA:") must name a project that
        # exists or the import blanks the reference, so point it at the local project.
        label = labels.get(m.group(4))
        return m.group(1) + (label or m.group(2)) + m.group(3) + LOCAL_PROJECT + ":" + m.group(4) + '"'

    for item in dst.rglob("*.item"):
        text = original = item.read_text(encoding="utf-8")
        text = text.replace('value="%s"' % REDACTED, 'value="&quot;redacted&quot;"')
        text = RUNJOB_REF.sub(child_by_id, text)
        text = SENDMAIL_NODE.sub(local_mail, text)
        if text != original:
            item.write_text(text, encoding="utf-8")
    return dst


def local_mail(m):
    """Point a tSendMail node at the local dummy SMTP server (never the real mail host), without TLS.
    Built jobs also run under the network guard, so a node missed here still cannot reach a real server."""
    node = m.group(0)
    for name, value in (("SMTP_HOST", "&quot;localhost&quot;"), ("SMTP_PORT", str(SMTP_SINK_PORT)),
                        ("SSL", "false"), ("STARTTLS", "false")):
        node = re.sub(r'(name="%s" value=")[^"]*"' % name, r'\g<1>%s"' % value, node)
    return node


def launch(app_args, log_path):
    launcher = next((STUDIO / "plugins").glob("org.eclipse.equinox.launcher_*.jar"))
    cmd = [str(JDK / "bin" / "java.exe"), "-Xms512m", "-Xmx3g", "-Dfile.encoding=UTF-8",
           "-Dosgi.requiredJavaVersion=11", "-Dosgi.install.area=file:" + STUDIO.as_posix() + "/",
           "-Djava.awt.headless=true", "-Dtalend.disable.internalPalette=true",
           "--add-opens", "java.base/java.lang=ALL-UNNAMED", "--add-opens", "java.base/java.util=ALL-UNNAMED",
           "--add-modules=ALL-SYSTEM",
           "-jar", str(launcher),
           "-configuration", str(CONFIG), "-data", str(WORKSPACE),
           "-application", "nb.talend.headless.build", "-nosplash", "-consoleLog",
           "-workspace", str(WORKSPACE)] + app_args
    print("launching Studio headless (log: %s)" % log_path)
    with open(log_path, "w", encoding="utf-8", errors="replace") as log:
        proc = subprocess.Popen(cmd, cwd=str(STUDIO), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, encoding="utf-8", errors="replace")
        for line in proc.stdout:
            log.write(line)
            if line.startswith("[headless]") or "Exception" in line[:200]:
                print(line.rstrip()[:300])
        return proc.wait()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", help="comma-separated Talend job names to build")
    ap.add_argument("--import", dest="imports", action="append", default=[],
                    help="folder of exported items to import first (repeatable)")
    ap.add_argument("--context", default="Default")
    ap.add_argument("--compile-only", action="store_true")
    a = ap.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    compile_plugin()
    if a.compile_only:
        return 0
    prepare_config()
    args = ["-out", str(OUT), "-context", a.context]
    if a.imports:
        args += ["-import", ";".join(str(stage_import(Path(p).resolve())) for p in a.imports)]
    if a.jobs:
        args += ["-jobs", a.jobs]
    rc = launch(args, WORK / "last_run.log")
    print("exit code", rc)
    return rc


if __name__ == "__main__":
    sys.exit(main())
