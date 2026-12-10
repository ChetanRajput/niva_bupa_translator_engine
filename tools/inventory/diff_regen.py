"""Back-test a translator change: classify every line that differs between two generated output trees.

  conda run -p .conda python tools/inventory/diff_regen.py OLD_DIR NEW_DIR

Each changed line is matched to an expected change (a named rule below); lines no rule explains are printed as
UNEXPECTED, which is what to look at before regenerating the real artifacts.
"""
import collections
import difflib
import re
import sys
from pathlib import Path

RULES = [  # (name, pattern on the changed line, without the +/- prefix)
    ("context dict", re.compile(r"^(CONTEXT_TYPES|CONTEXT_DEFAULTS) = \{|^ '[^']+': |^ {12}'[^']*',?\}?(  # non-secret values from the Talend context file)?$")),
    ("additional columns", re.compile(r"pgp_encrypt_col\(|additional column|^\s*# @@STUB:\w+@@ component: additional col"
                                      r"|^\s*raise NotImplementedError\(\"\w+: tPostgresqlOutput tDBOutput_\d+, see todo.json\"\)$")),
    ("secret comment", re.compile(r"^# (context\.\w+ = get_secret|Secret context variables)")),
    ("main() root subjobs", re.compile(r"^(def main\(\):|    try:|        (sj_\w+\(\)|pass|raise|sj_\w+\(_exc\))|    except Exception as _exc:|    finally:"
                                        r"|    _failed = \[\]|    for _sj in \(.*\):|        try:|            _sj\(\)|        except Exception as _exc:"
                                        r"|            (sj_\w+\(_exc\)|_failed\.append\(_exc\))|    sj_\w+\(\)|    if _failed:|        raise _failed\[0\])$")),
    ("java_trim", re.compile(r"java_trim\(")),
    ("tDie exit JVM", re.compile(r"^\s*(try:|tDie\(.*\)|except Exception as _die:|sj_\w+\(_die\)|job_exit\(.*\))$")),
    ("fixed flow table", re.compile(r"fixed_flow\(|component: tFixedFlowInput mode other than single row"
                                    r"|NotImplementedError\(\"\w+: tFixedFlowInput tFixedFlowInput_\d+, see todo")),
    ("yml parameter", re.compile(r"^\s+(- name: \w+|default: .*)$")),
]


def main(old, new):
    old, new = Path(old), Path(new)
    files = sorted({p.relative_to(new) for p in new.rglob("*") if p.suffix in (".py", ".yml")}
                   | {p.relative_to(old) for p in old.rglob("*") if p.suffix in (".py", ".yml")
                      and "common_artifacts" not in p.parts and ".git" not in p.parts})
    per_rule, per_rule_files, unexpected, missing = collections.Counter(), collections.defaultdict(set), [], []
    for rel in files:
        a, b = old / rel, new / rel
        if not a.exists() or not b.exists():
            missing.append(("only new" if b.exists() else "only old", str(rel)))
            continue
        la, lb = a.read_text(encoding="utf-8").splitlines(), b.read_text(encoding="utf-8").splitlines()
        for line in difflib.unified_diff(la, lb, lineterm="", n=0):
            if line.startswith(("---", "+++", "@@")):
                continue
            text = line[1:]
            if not text.strip():
                continue
            rule = next((n for n, rx in RULES if rx.search(text)), None)
            if rule:
                per_rule[rule] += 1
                per_rule_files[rule].add(str(rel))
            else:
                unexpected.append((str(rel), line[:200]))
    for n, _ in RULES:
        print("%-22s %6d lines in %4d files" % (n, per_rule[n], len(per_rule_files[n])))
    print("files only on one side:", missing[:10])
    print("UNEXPECTED: %d lines" % len(unexpected))
    for f, l in unexpected[:60]:
        print("  %s | %s" % (f, l))
    return 1 if unexpected or missing else 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:3]))
