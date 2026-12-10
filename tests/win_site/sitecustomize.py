"""Loaded by the side-by-side batch processes and their Spark Python workers (PYTHONPATH): on Windows,
datetime.fromtimestamp rejects times before 1970, so collecting such a timestamp fails locally (not on
Databricks, which runs on Linux). Same local wall-clock result, computed without the OS call."""
import datetime as _dt
import sys as _sys

if _sys.platform == "win32":
    try:
        from pyspark.sql import types as _types

        _orig = _types.TimestampType.fromInternal
        _EPOCH = _dt.datetime(1970, 1, 1)
        _OFFSET = _dt.datetime.now().astimezone().utcoffset()     # local zone today (Asia/Kolkata: no DST)

        def _from_internal(self, ts):
            if ts is not None and ts < 0:
                return _EPOCH + _OFFSET + _dt.timedelta(microseconds=ts)
            return _orig(self, ts)

        _types.TimestampType.fromInternal = _from_internal
    except ImportError:
        pass
