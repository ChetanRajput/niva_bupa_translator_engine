"""Local Spark + Delta for tests. Run with:  conda run -p .conda python -m pytest tests -q

The conda env (.conda) carries HADOOP_HOME / JAVA_HOME / JAVA_TOOL_OPTIONS (see HANDOFF.md).
Local Spark has a single catalog, so names like `nivabupa_dev_x_catalog`.schema.table are
mapped to schema.table by the `local_uc` fixture (production code is untouched).
"""
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
PATHS = json.loads((ROOT / "config" / "paths.json").read_text())
COMMON = (ROOT / PATHS["common_artifacts"]).resolve()
sys.path.insert(0, str(COMMON))
sys.path.insert(0, str(ROOT))

CATALOG_PREFIX = re.compile(r"`?nivabupa_[A-Za-z0-9_{}]*?_catalog`?\.")


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    wh = tmp_path_factory.mktemp("warehouse")
    builder = (SparkSession.builder.master("local[2]").appName("translator-tests")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.session.timeZone", "Asia/Kolkata")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", str(wh).replace("\\", "/")))
    s = configure_spark_with_delta_pip(builder).getOrCreate()
    yield s
    s.stop()


@pytest.fixture
def cf(spark):
    import common_functions
    common_functions.globalMap.clear()
    common_functions._sequences.clear()
    common_functions._hash_store.clear()      # tHashOutput data from an earlier test in the same session
    return common_functions


def strip_catalog(text: str) -> str:
    return CATALOG_PREFIX.sub("", text)


@pytest.fixture
def local_uc(cf, monkeypatch):
    """Route 3-part UC names to the local 2-part names for every Delta helper."""
    orig = {n: getattr(cf, n) for n in ("read_sql", "run_sql", "read_table", "write_delta", "create_table_if_not_exists")}
    monkeypatch.setattr(cf, "read_sql", lambda q: orig["read_sql"](strip_catalog(q)))
    monkeypatch.setattr(cf, "run_sql", lambda q: orig["run_sql"](strip_catalog(q)))
    monkeypatch.setattr(cf, "read_table", lambda t: orig["read_table"](strip_catalog(t)))
    monkeypatch.setattr(cf, "write_delta", lambda df, t, *a, **k: orig["write_delta"](df, strip_catalog(t), *a, **k))
    monkeypatch.setattr(cf, "create_table_if_not_exists", lambda df, t: orig["create_table_if_not_exists"](df, strip_catalog(t)))
    sent = []
    monkeypatch.setattr(cf, "tSendMail", lambda **kw: sent.append(kw) or True)
    return sent


def pytest_terminal_summary(terminalreporter):
    try:
        from sbs_harness import TIMINGS
    except Exception:
        return
    for job, phase, sec in TIMINGS:
        terminalreporter.write_line("timing %-45s %-45s %6.1fs" % (job, phase, sec))
