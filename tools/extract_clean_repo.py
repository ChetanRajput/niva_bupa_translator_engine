"""Unpack the Talend export into a clean, credential-free working copy.

Usage:
    python -I tools/extract_clean_repo.py <export.zip> <out_dir>

Keeps only what the translator needs (job designs, contexts, routines,
connection metadata, context files, EPRI scripts); drops jars, generated
Java, screenshots, signatures and run scripts. Every password, token and
literal username is replaced with REDACTED. After writing, the output is
re-scanned for every secret value seen in the input; any hit fails the run.
"""
import io
import json
import re
import shutil
import sys
import zipfile
from pathlib import Path

REDACTED = "@@REDACTED@@"

# Paths inside a job zip that are kept (matched against the path after "/items/<project>/").
KEEP_ITEM_DIRS = ("process/", "context/", "code/routines/", "metadata/connections/")
KEEP_ITEM_EXT = (".item", ".properties")

SECRET_KEY = re.compile(r"(?i)(pass(word)?|passwd|pwd|secret|token|api_?key|user(_?name)?|login)[_\d]*$")
USER_KEY = re.compile(r"(?i)(user(_?name)?|login)[_\d]*$")
CONTEXT_REF = re.compile(r"^\s*(context\.\w+|globalMap\.get\(.*\))\s*$")
# Values that only look like secrets (env-var names, defaults); never used as leak probes.
NOT_A_SECRET = {"password", "passwd", "username", "user", "postgres", "none", "null", "true", "false"}

# <elementParameter field="PASSWORD" name="PASS" value="..."/>  and USER-like TEXT params
ELEM_PARAM = re.compile(r'<elementParameter\b[^>]*?>', re.S)
# <contextParameter ... name="dbpassword" ... value="..."/>
CTX_PARAM = re.compile(r'<contextParameter\b[^>]*?>', re.S)
# connection metadata: <additionalProperties key="CONN_PARA_KEY_USERNAME" value="..."/>
KEYED_PARAM = re.compile(r'<\w+\b[^>]*\bkey="[^"]*(?:USER|PASS|PWD|TOKEN|SECRET)[^"]*"[^>]*>', re.S | re.I)
# connection metadata attributes: password="..." username="..."
CONN_ATTR = re.compile(r'\b(password|username|user|passwd)="([^"]*)"', re.I)
# credentials embedded in URLs: scheme://user:pass@host  and  ?user=x&password=y
URL_USERINFO = re.compile(r"(://)([^:/\s@\"']+):([^@/\s\"']+)@")
URL_PARAM = re.compile(r"(?i)([?&;](user|username|password|pwd)=)([^&;\s\"']+)")
# python: password = "x" / 'password': 'x' / pwd="x"
PY_ASSIGN = re.compile(
    r"""(?ix)(\b(\w*(?:pass(?:word)?|pwd|secret|token|api_?key|user(?:name)?))['"]?\s*[:=]\s*)(['"])([^'"\n]+)\3"""
)

# Only password/token values are probed for leaks; usernames are redacted in
# credential fields but may legitimately appear elsewhere (e.g. /home/<user>/).
secrets_seen = set()


def note(value, key=""):
    v = value.strip().strip('"').replace("&quot;", "")
    if USER_KEY.search(key) or len(v) < 4 or v == REDACTED or v.lower() in NOT_A_SECRET:
        return
    secrets_seen.add(v)


def attr(tag, name):
    m = re.search(r'\b%s="([^"]*)"' % name, tag)
    return m.group(1) if m else None


def redact_value_attr(tag, key):
    value = attr(tag, "value")
    if not value:
        return tag
    plain = value.replace("&quot;", '"')
    if CONTEXT_REF.match(plain):
        return tag
    note(value, key)
    return re.sub(r'\bvalue="[^"]*"', 'value="%s"' % REDACTED, tag, count=1)


def scrub_elem(m):
    tag = m.group(0)
    field, name = attr(tag, "field") or "", attr(tag, "name") or ""
    if field == "PASSWORD" or re.fullmatch(r"(?i)(AUTH_)?(USER|USERNAME|LOGIN|PASS|PASSWORD|TOKEN)", name):
        return redact_value_attr(tag, name if field != "PASSWORD" else "")
    return tag


def scrub_ctx(m):
    tag = m.group(0)
    name = attr(tag, "name") or ""
    if SECRET_KEY.search(name):
        return redact_value_attr(tag, name)
    return tag


def scrub_keyed(m):
    tag = m.group(0)
    key = attr(tag, "key") or ""
    return redact_value_attr(tag, "user" if re.search("(?i)user", key) else "")


def scrub_conn_attr(m):
    if m.group(2) and not CONTEXT_REF.match(m.group(2)):
        note(m.group(2), m.group(1))
        return '%s="%s"' % (m.group(1), REDACTED)
    return m.group(0)


def scrub_urls(text):
    def userinfo(m):
        note(m.group(3))
        return m.group(1) + REDACTED + "@"

    def param(m):
        note(m.group(3), m.group(2))
        return m.group(1) + REDACTED

    return URL_PARAM.sub(param, URL_USERINFO.sub(userinfo, text))


def scrub_item(text):
    text = ELEM_PARAM.sub(scrub_elem, text)
    text = CTX_PARAM.sub(scrub_ctx, text)
    text = KEYED_PARAM.sub(scrub_keyed, text)
    text = CONN_ATTR.sub(scrub_conn_attr, text)
    return scrub_urls(text)


def scrub_kv(text):
    """Talend context files: key,value / key=value / key;value / key|value per line."""
    out = []
    for line in text.splitlines(keepends=True):
        m = re.match(r"^(\s*([^,;=|\s]+)\s*[,;=|]\s*)(.*?)(\r?\n?)$", line)
        if m and SECRET_KEY.search(m.group(2)) and m.group(3) and not CONTEXT_REF.match(m.group(3)):
            note(m.group(3), m.group(2))
            line = m.group(1) + REDACTED + m.group(4)
        out.append(line)
    return scrub_urls("".join(out))


def scrub_py(text):
    def repl(m):
        note(m.group(4), m.group(2))
        return m.group(1) + m.group(3) + REDACTED + m.group(3)

    return scrub_urls(PY_ASSIGN.sub(repl, text))


def keep_inner(path):
    m = re.search(r"/items/[^/]+/(.+)$", path)
    if not m:
        return None
    rel = m.group(1)
    for d in KEEP_ITEM_DIRS:
        if rel.startswith(d) and rel.endswith(KEEP_ITEM_EXT):
            # Flatten Studio sub-folders (kept in the inventory's Studio_Path) to stay under MAX_PATH.
            return d + rel.rsplit("/", 1)[-1]
    return None


def long_path(p):
    p = str(Path(p).resolve())
    return "\\\\?\\" + p if sys.platform == "win32" else p


def main(src_zip, out_dir):
    out = Path(out_dir)
    if out.exists():
        # Empty it but keep the folder itself (it may be open in an editor or shell).
        for child in Path(long_path(out)).iterdir():
            shutil.rmtree(child) if child.is_dir() else child.unlink()
    stats = {"job_zips": 0, "files_written": 0, "files_dropped": 0}
    written = []
    with zipfile.ZipFile(src_zip) as z:
        for name in z.namelist():
            if name.endswith("/"):
                continue
            rel = Path(*Path(name).parts[1:])  # strip leading "talend jobs/"
            low = name.lower()
            if low.endswith(".zip"):
                stats["job_zips"] += 1
                job_dir = out / rel.parent
                with zipfile.ZipFile(io.BytesIO(z.read(name))) as iz:
                    for inner in iz.namelist():
                        keep = keep_inner(inner)
                        if not keep:
                            stats["files_dropped"] += 1
                            continue
                        text = iz.read(inner).decode("utf-8", "replace")
                        dest = job_dir / keep
                        if dest in written:
                            print("WARN duplicate path, overwritten:", dest)
                        Path(long_path(dest.parent)).mkdir(parents=True, exist_ok=True)
                        Path(long_path(dest)).write_text(scrub_item(text) if keep.endswith(".item") else scrub_kv(text), encoding="utf-8")
                        written.append(dest)
            elif low.endswith((".csv", ".txt", ".py")):
                text = z.read(name).decode("utf-8", "replace")
                dest = out / rel
                Path(long_path(dest.parent)).mkdir(parents=True, exist_ok=True)
                Path(long_path(dest)).write_text(scrub_py(text) if low.endswith(".py") else scrub_kv(text), encoding="utf-8")
                written.append(dest)
            else:
                stats["files_dropped"] += 1
    stats["files_written"] = len(written)

    # Verify: no secret value seen in the input survives anywhere in the output.
    leaks = []
    probes = sorted(secrets_seen)
    for f in written:
        body = Path(long_path(f)).read_text(encoding="utf-8")
        for s in probes:
            if s in body:
                leaks.append((str(f.relative_to(out)), s[:2] + "***"))
    stats["distinct_secret_values_redacted"] = len(secrets_seen)
    stats["leaks"] = len(leaks)
    print(json.dumps(stats, indent=2))
    for f, s in leaks[:50]:
        print("LEAK", f, s)
    return 1 if leaks else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
