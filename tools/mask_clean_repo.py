"""Copy talend_repo_clean to talend_repo_clean_masked with IPs, emails, internal hostnames and any secret
values the extraction left behind replaced by stable fakes (same original -> same fake everywhere).

  python tools/mask_clean_repo.py [SRC] [DST] [--mapping=FILE]

IPs become 192.0.2.N (documentation range), emails userNN@example.com, hosts hostNN.example.internal,
secrets @@REDACTED@@ (the marker extract_clean_repo.py uses). 127.0.0.1 and public schema/namespace hosts
(w3.org, omg.org, talend.org, ...) are kept. The mapping (fake -> original) is only written when --mapping is
given; keep it out of anything shared, it undoes the masking. Fails if any original value survives.
"""
import os
import re
import shutil
import sys
from pathlib import Path

REDACTED = "@@REDACTED@@"
KEEP_HOSTS = {"www.w3.org", "w3.org", "www.omg.org", "omg.org", "www.talend.org", "talend.org", "openssh.com",
              "libssh.org", "example.com"}
KEEP_IPS = {"127.0.0.1", "0.0.0.0"}
SECRET_NAME = re.compile(r"pass|pwd|secret|token|api_?key|access_?key|private", re.I)
EMPTY = ("", '""', "&quot;&quot;")

# driver versions are not addresses: ojdbc8-19.19.0.0.jar, mvn:.../ojdbc8/19.19.0.0/jar
# ("_" may precede a real one: PREPROD_172.23...)
IP = re.compile(r"(?<![A-Za-z0-9.-])(?:\d{1,3}\.){3}\d{1,3}(?![\d.]|/jar)")
EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
HOST = re.compile(r"\b(?:[A-Za-z0-9-]+\.)+(?:com|in|net|org|local|internal)\b", re.I)


class Masker:
    def __init__(self):
        self.maps = {"ip": {}, "email": {}, "host": {}}
        self.secrets = set()

    def fake(self, kind, value):
        m = self.maps[kind]
        if value not in m:
            n = len(m) + 1
            m[value] = {"ip": "192.0.2.%d" % n, "email": "user%02d@example.com" % n,
                        "host": "host%02d.example.internal" % n}[kind]
        return m[value]

    def ip(self, mo):
        v = mo.group(0)
        if v in KEEP_IPS or any(int(p) > 255 for p in v.split(".")):
            return v
        return self.fake("ip", v)

    def email(self, mo):
        v = mo.group(0)
        if v.split("@", 1)[1].lower() in KEEP_HOSTS:
            return v
        return self.fake("email", v.lower())

    def host(self, mo):
        v = mo.group(0)
        if v.lower() in KEEP_HOSTS or v.lower().endswith(".example.internal") or v.lower() == "example.internal":
            return v
        return self.fake("host", v.lower())

    def collect_secrets(self, path, text):
        """Secret-like values extract_clean_repo.py left in place (e.g. secretkey rows in context CSV exports)."""
        if re.match(r"context_.*\.(csv|txt)$", path.name, re.I):
            for line in text.splitlines():
                parts = re.split(r"[;,=\t]", line.strip(), maxsplit=1)
                if len(parts) == 2 and SECRET_NAME.search(parts[0]):
                    v = parts[1].strip().strip('"')
                    if v not in EMPTY and REDACTED not in v and not v.startswith("context."):
                        self.secrets.add(v)
        for mo in re.finditer(r"<contextParameter\b[^>]*>", text):
            tag = mo.group(0)
            n = re.search(r'\bname="([^"]*)"', tag)
            v = re.search(r'\bvalue="([^"]*)"', tag)
            if n and v and SECRET_NAME.search(n.group(1)) and v.group(1) not in EMPTY and v.group(1) != REDACTED:
                self.secrets.add(v.group(1))

    def mask(self, text):
        for s in sorted(self.secrets, key=len, reverse=True):
            text = text.replace(s, REDACTED)
        text = EMAIL.sub(self.email, text)
        text = HOST.sub(self.host, text)
        return IP.sub(self.ip, text)


def read(p):
    return p.read_bytes().decode("utf-8", errors="surrogateescape")


def main(argv):
    pos = [a for a in argv if not a.startswith("--")]
    opt = dict(a[2:].split("=", 1) for a in argv if a.startswith("--") and "=" in a)
    here = Path(__file__).resolve().parents[2]
    src = Path(pos[0]) if pos else here / "talend_repo_clean"
    dst = Path(pos[1]) if len(pos) > 1 else src.with_name(src.name + "_masked")
    if dst.exists():
        shutil.rmtree(dst)
    files = [p for p in src.rglob("*") if p.is_file()]
    mk = Masker()
    for p in files:
        mk.collect_secrets(p, read(p))
    for p in files:
        out = dst / p.relative_to(src)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(mk.mask(read(p)).encode("utf-8", errors="surrogateescape"))
    originals = [v for m in mk.maps.values() for v in m] + list(mk.secrets)
    leaks = 0
    for p in dst.rglob("*"):
        if p.is_file():
            t = read(p).lower()
            leaks += sum(1 for v in originals if v.lower() in t)
    print("files %d | ips %d | emails %d | hosts %d | leftover secrets %d | surviving originals %d" % (
        len(files), len(mk.maps["ip"]), len(mk.maps["email"]), len(mk.maps["host"]), len(mk.secrets), leaks))
    if "mapping" in opt:
        with open(opt["mapping"], "w", encoding="utf-8") as f:
            for kind, m in mk.maps.items():
                for orig, fake in m.items():
                    f.write("%s\t%s\t%s\n" % (kind, fake, orig))
    if leaks:
        sys.exit("original values survived masking")


if __name__ == "__main__":
    main(sys.argv[1:])
