"""
Local unit test for the Glue job's transform logic (no AWS needed).

  pip install pyspark==3.5.3 pytest      (needs Java 17+)
  python -m pytest tests -q
"""

import os
import sys

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "glue"))
from leave_etl import transform  # noqa: E402

CSV = os.path.join(os.path.dirname(__file__), "..", "data", "leave_requests.csv")


@pytest.fixture(scope="module")
def result():
    spark = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    raw = spark.read.option("header", True).csv(CSV)
    clean, rejected = transform(raw)
    yield clean.collect(), {r["request_id"]: r["reject_reason"] for r in rejected.collect()}
    spark.stop()


def test_counts(result):
    clean, rejected = result
    assert len(clean) == 10           # 15 rows - 1 duplicate - 4 invalid
    assert len(rejected) == 4


def test_reject_reasons(result):
    _, rejected = result
    assert rejected["LR-1005"] == "missing employee_id"
    assert rejected["LR-1007"] == "end_date before start_date"
    assert rejected["LR-1009"] == "invalid date"
    assert rejected["LR-1012"] == "days must be positive"


def test_cleaning(result):
    clean, _ = result
    rows = {r["request_id"]: r for r in clean}
    assert rows["LR-1002"]["leave_type"] == "Sick" and rows["LR-1002"]["status"] == "Approved"
    assert rows["LR-1003"]["employee_name"] == "Ravi"            # trimmed
    assert rows["LR-1004"]["department"] == "IT"                 # "it" -> "IT"
    assert rows["LR-1013"]["department"] == "Finance"            # "finance" -> "Finance"
    assert rows["LR-1008"]["leave_type"] == "Annual"             # "ANNUAL" -> "Annual"
    assert (rows["LR-1004"]["year"], rows["LR-1004"]["month"]) == (2026, 2)
    assert len([r for r in clean if r["request_id"] == "LR-1002"]) == 1   # duplicate removed
