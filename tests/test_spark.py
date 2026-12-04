import os
import sys
from types import SimpleNamespace

from src.lakehouse import spark as spark_mod, storage


def test_get_spark_sets_pyspark_python_locally_only(spark, monkeypatch):
    # Local branch sets PYSPARK_PYTHON to sys.executable before building the session
    monkeypatch.setattr(storage, "TARGET", "local")
    monkeypatch.delenv("PYSPARK_PYTHON", raising=False)
    spark_mod.get_spark("tests")
    assert os.environ["PYSPARK_PYTHON"] == sys.executable

    # Databricks branch must not touch PYSPARK_PYTHON
    monkeypatch.delenv("PYSPARK_PYTHON", raising=False)
    monkeypatch.setattr(storage, "TARGET", "databricks")
    fake_spark = SimpleNamespace(conf=SimpleNamespace(set=lambda k, v: None))
    monkeypatch.setattr(spark_mod.SparkSession, "builder", SimpleNamespace(getOrCreate=lambda: fake_spark))

    assert spark_mod.get_spark("dbx_test") is fake_spark
    assert "PYSPARK_PYTHON" not in os.environ
