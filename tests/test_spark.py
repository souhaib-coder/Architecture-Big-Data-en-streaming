"""Tests Spark (à lancer dans le conteneur spark : python -m pytest /tests/test_spark.py)."""
import random

import pytest
from pyspark.ml import Pipeline
from pyspark.ml.classification import DecisionTreeClassifier, LogisticRegression
from pyspark.ml.tuning import ParamGridBuilder
from pyspark.sql import SparkSession

from common import EVENT_SCHEMA, LABEL, add_class_weight, preprocessing_stages
from stream import predict
from train import train_and_select


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


def synthetic(spark, n=400, seed=0):
    """Panne quand couple élevé ET usure élevée : signal apprenable."""
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        torque, wear = rng.uniform(10, 70), rng.randint(0, 250)
        rows.append((f"{i:05d}", "2026-01-01T00:00:00+00:00", i, f"L{i}", rng.choice("LMH"),
                     rng.uniform(295, 304), rng.uniform(305, 313), rng.randint(1200, 2800),
                     torque, wear, int(torque * wear > 9000)))
    return spark.createDataFrame(rows, EVENT_SCHEMA)


def test_features(spark):
    df = spark.createDataFrame([("1", None, 1, "p", "M", 300.0, 310.0, 60, 10.0, 5, 0)], EVENT_SCHEMA)
    out = Pipeline(stages=preprocessing_stages()).fit(df).transform(df).first()
    assert out.temp_diff == pytest.approx(10.0)
    assert out.power == pytest.approx(10.0 * 60 * 2 * 3.141592653589793 / 60)
    assert out.strain == pytest.approx(50.0)
    assert out.features.size == 8 + 1  # 8 numériques + one-hot (1 type vu + "inconnu", dropLast)


def test_class_weights_balance(spark):
    df = add_class_weight(synthetic(spark))
    sums = {r[LABEL]: r["s"] for r in df.groupBy(LABEL).sum("weight").withColumnRenamed("sum(weight)", "s").collect()}
    assert sums[0] == pytest.approx(sums[1], rel=1e-6)


def test_train_select_and_predict(spark):
    lr, dt = LogisticRegression(labelCol=LABEL, weightCol="weight"), DecisionTreeClassifier(labelCol=LABEL, weightCol="weight")
    models = {"LR": (lr, ParamGridBuilder().addGrid(lr.regParam, [0.0]).build()),
              "DT": (dt, ParamGridBuilder().addGrid(dt.maxDepth, [5]).build())}
    best, model, results = train_and_select(synthetic(spark, 600), models)
    assert best in ("LR", "DT") and results[best]["auc_pr"] == max(r["auc_pr"] for r in results.values())
    assert results["DT"]["auc_roc"] > 0.8  # le signal synthétique doit être appris

    # type inconnu ('X') ne doit pas faire planter le flux (handleInvalid=keep) ; lignes avec null ignorées
    new = spark.createDataFrame([("a", "2026-01-01T00:00:00+00:00", 1, "p", "X", 300.0, 310.0, 1500, 60.0, 240, 1),
                                 ("b", "2026-01-01T00:00:00+00:00", 2, "p", "L", 300.0, 310.0, 1500, None, 10, 0)],
                                EVENT_SCHEMA)
    out = predict(model, new).collect()
    assert [r.event_id for r in out] == ["a"]
    assert 0.0 <= out[0].failure_proba <= 1.0 and out[0].prediction in (0, 1)
