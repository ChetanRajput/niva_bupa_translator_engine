"""Behaviour of common_functions on local Spark (Talend/Java semantics)."""
import datetime
from decimal import Decimal

from pyspark.sql import functions as F


def one(spark, col, data=None, schema="s string"):
    df = spark.createDataFrame(data or [("x",)], schema)
    return df.select(col.alias("r")).first()["r"]


def test_date_functions(spark, cf):
    ts = datetime.datetime(2026, 12, 9, 14, 5, 7)
    df = spark.createDataFrame([(ts, "2026-12-09 14:05:07")], "d timestamp, s string")
    r = df.select(cf.formatDate("yyyy-MM-dd HH:mm:ss", "d").alias("f"),
                  cf.parseDate("yyyy-MM-dd HH:mm:ss", "s").alias("p"),
                  cf.addDate("d", 1, "MM").alias("am"),
                  cf.addDate("d", -2, "dd").alias("ad"),
                  cf.diffDate("d", F.lit(datetime.datetime(2026, 12, 1)), "dd").alias("dd"),
                  cf.diffDateFloor("d", F.lit(datetime.datetime(1990, 12, 10)), "yyyy").alias("age"),
                  cf.getFirstDayOfMonth("d").alias("fd"),
                  cf.isDate("s", "yyyy-MM-dd HH:mm:ss").alias("ok")).first()
    assert r["f"] == "2026-12-09 14:05:07"
    assert r["p"] == ts
    assert r["am"] == datetime.datetime(2027, 1, 9, 14, 5, 7)
    assert r["ad"] == datetime.datetime(2026, 12, 7, 14, 5, 7)
    assert r["dd"] == 8
    assert r["age"] == 35
    assert r["fd"] == datetime.datetime(2026, 12, 1)
    assert r["ok"] is True


def test_string_functions(spark, cf):
    df = spark.createDataFrame([("  ab cd \t",), (None,)], "s string")
    rows = df.select(cf.TRIM("s").alias("t"), cf.UPCASE("s").alias("u"), cf.LEFT(cf.TRIM("s"), 2).alias("l"),
                     cf.RIGHT(cf.TRIM("s"), 2).alias("r"), cf.LEN("s").alias("n"), cf.ISNULL("s").alias("z"),
                     cf.INDEX(cf.TRIM("s"), " ").alias("i")).collect()
    assert tuple(rows[0]) == ("ab cd", "  AB CD \t", "ab", "cd", 9, False, 2)
    assert tuple(rows[1]) == (None, None, None, None, None, True, None)


def test_concat_java_null_becomes_text(spark, cf):
    assert one(spark, cf.concat_java(F.lit("a"), F.col("s"), 1), [(None,)]) == "anull1"


def test_routines(spark, cf):
    assert one(spark, cf.safeBigDecimal(F.col("s")), [("₹ 1,234.5.6",)]) == Decimal("1234.5600000000")
    assert one(spark, cf.safeBigDecimal(F.col("s")), [(None,)]) == Decimal("0E-10")
    assert one(spark, cf.isEmailValid(F.col("s")), [(" a.b@x.com ",)]) is True
    assert one(spark, cf.isEmailValid(F.col("s")), [("a..b@x.com",)]) is False
    assert one(spark, cf.extractLast10Digit(F.col("s")), [("+91 9876543210",)]) == "9876543210"
    assert one(spark, cf.isMobilevalid(F.col("s")), [("+91-9876543210",)]) is True


def test_compare_and_sequence(spark, cf):
    df = spark.createDataFrame([(1, 2), (3, 3), (5, 4)], "a int, b int").coalesce(1)
    assert [r[0] for r in df.select(cf.jcompare_col("a", "b")).collect()] == [-1, 0, 1]
    assert [r[0] for r in df.select(cf.sequence_col("s", 10, 5)).collect()] == [10, 15, 20]
    out = cf.sequence(df, "id", "s2", 1, 1)
    assert sorted(r["id"] for r in out.collect()) == [1, 2, 3]
    out2 = cf.sequence(df, "id", "s2", 1, 1)          # counter continues per name
    assert sorted(r["id"] for r in out2.collect()) == [4, 5, 6]


def test_dedupe_lookup_and_uniq(spark, cf):
    df = spark.createDataFrame([(1, "a"), (1, "b"), (2, "c")], "k int, v string").coalesce(1)
    last = {r["k"]: r["v"] for r in cf.dedupe_lookup(df, ["k"], "last").collect()}
    first = {r["k"]: r["v"] for r in cf.dedupe_lookup(df, ["k"], "first").collect()}
    assert last == {1: "b", 2: "c"} and first == {1: "a", 2: "c"}
    uniq, dups = cf.tUniqRow(df, ["k"])
    assert sorted(r["v"] for r in uniq.collect()) == ["a", "c"] and [r["v"] for r in dups.collect()] == ["b"]


def test_fixed_flow_and_context(spark, cf):
    df = cf.fixed_flow([("a", "string"), ("n", "int"), ("d", "timestamp"), ("m", "decimal(38,10)")],
                       [("x", "5", "2026-01-02 03:04:05", 1.5)])
    r = df.first()
    assert (r["a"], r["n"], r["d"], r["m"]) == ("x", 5, datetime.datetime(2026, 1, 2, 3, 4, 5), Decimal("1.5000000000"))
    ctx = cf.load_context({"n": "7", "flag": "true", "d": "2026-01-02", "s": "x"},
                          types={"n": "Integer", "flag": "Boolean", "d": "Date", "s": "String"})
    assert (ctx.n, ctx.flag, ctx.d, ctx.s) == (7, True, datetime.datetime(2026, 1, 2), "x")
    ctx.extra = 1
    assert ctx["extra"] == 1


def test_scalar_talend_classes(cf):
    d = datetime.datetime(2026, 12, 9, 14, 5, 7, 123000)
    assert cf.TalendDate.formatDate("yyyy-MM-dd HH:mm:ss.SSS", d) == "2026-12-09 14:05:07.123"
    # SimpleDateFormat.parse ignores trailing text
    assert cf.TalendDate.parseDate("yyyy-MM-dd HH:mm:ss", "2026-12-09 14:05:07.123") == d.replace(microsecond=0)
    assert cf.jconcat("a", None, True) == "anulltrue"
    assert cf.jint_div(-7, 2) == -3
    assert cf.Numeric.sequence("q", 5, 1) == 5 and cf.Numeric.sequence("q", 5, 1) == 6


def test_write_delta_actions(spark, cf):
    spark.sql("CREATE SCHEMA IF NOT EXISTS t_actions")
    t = "t_actions.target"
    spark.sql("DROP TABLE IF EXISTS %s" % t)
    base = spark.createDataFrame([(1, "a"), (2, "b")], "id int, v string")
    assert cf.write_delta(base, t, "INSERT")["NB_LINE_INSERTED"] == 2
    upd = spark.createDataFrame([(2, "B"), (3, "c")], "id int, v string")
    r = cf.write_delta(upd, t, "UPDATE", keys=["id"])
    assert (r["NB_LINE_UPDATED"], r["NB_LINE_INSERTED"]) == (1, 0)
    r = cf.write_delta(spark.createDataFrame([(3, "c"), (1, "A")], "id int, v string"), t, "INSERT_OR_UPDATE", keys=["id"])
    assert (r["NB_LINE_UPDATED"], r["NB_LINE_INSERTED"]) == (1, 1)
    r = cf.write_delta(spark.createDataFrame([(3, None)], "id int, v string"), t, "DELETE", keys=["id"])
    assert r["NB_LINE_DELETED"] == 1
    assert sorted(tuple(x) for x in spark.table(t).collect()) == [(1, "A"), (2, "B")]
    cf.create_table_if_not_exists(base, "t_actions.created")
    assert spark.table("t_actions.created").count() == 0


def test_log_catcher_row(spark, cf):
    r = cf.log_catcher_row(ValueError("boom"), "job1", "p", "r", "f", "tMap_1").first()
    assert (r["job"], r["origin"], r["type"], r["message"]) == ("job1", "tMap_1", "Java Exception", "ValueError: boom")
    r = cf.log_catcher_row(RuntimeError("tDie(4): stop"), "job1", "p", "r", "f", "tDie_1").first()
    assert r["type"] == "tDie"


def test_write_json_field(spark, cf):
    df = spark.createDataFrame([("r1", "A1", "N1"), ("r1", "A2", "N1"), ("r2", "A3", "N3")],
                               "reason string, app_id string, app_no string").coalesce(1)
    out = cf.write_json_field(df, "root", "rootTag", True, [("application_id", "app_id", True), ("application_number", "app_no", False)],
                              [("reason", "reason")])
    got = {r["reason"]: r["root"] for r in out.collect()}
    assert got == {"r1": '{"application_id":["A1","A2"],"application_number":"N1"}',
                   "r2": '{"application_id":"A3","application_number":"N3"}'}
    keep = cf.write_json_field(df.limit(1), "root", "rootTag", False, [("application_id", "app_id", True)], [])
    assert keep.first()["root"] == '{"rootTag":{"application_id":"A1"}}'


def test_hash_store(spark, cf):
    a = spark.createDataFrame([(1,)], "x int")
    cf.hash_put("tHashOutput_t", a, append=True)
    cf.hash_put("tHashOutput_t", a, append=True)
    assert cf.hash_get("tHashOutput_t").count() == 2
    cf.hash_put("tHashOutput_t", a, append=False)
    assert cf.hash_get("tHashOutput_t").count() == 1


def test_java_trim(spark, cf):
    df = spark.createDataFrame([("\t ab \n", 1), ("  ", 2), (None, 3), ("a b", 4)], "s string, n int")
    out = cf.java_trim(df, ["s"]).orderBy("n").collect()
    assert [r["s"] for r in out] == ["ab", "", None, "a b"]
    assert [r["n"] for r in out] == [1, 2, 3, 4]


def test_pgp_encrypt_col_round_trip(spark, cf, monkeypatch):
    df = spark.createDataFrame([("9876543210",), (None,)], "phone string")
    monkeypatch.delenv("NB_SECRET_SECRETKEY", raising=False)
    try:
        cf.pgp_encrypt_col("phone", "secretkey", "dev")
        assert False, "needs the secret"
    except RuntimeError:
        pass
    monkeypatch.setenv("NB_SECRET_SECRETKEY", "test-only-key")
    enc = df.select(cf.pgp_encrypt_col("phone", "secretkey", "dev").alias("phone"))
    vals = [r["phone"] for r in enc.collect()]
    assert vals[0] != "9876543210" and vals[1] is None
    back = enc.select(cf.pgp_decrypt_col("phone", "secretkey", "dev").alias("p")).collect()
    assert [r["p"] for r in back] == ["9876543210", None]


def test_send_mail_without_recipients(cf):
    assert cf.tSendMail(to=None, from_=None, subject="s", message="m", smtp_host="unreachable.invalid") is False
