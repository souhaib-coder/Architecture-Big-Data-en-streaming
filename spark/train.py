"""Entraîne plusieurs modèles Spark ML sur l'historique HBase et garde le meilleur (AUC-PR sur le jeu de test).

spark-submit /app/train.py [--hbase-host hbase] [--table sensor_history] [--out /models]
"""
import argparse
import json
import os

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (DecisionTreeClassifier, GBTClassifier, LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import SparkSession

from common import EVENT_SCHEMA, LABEL, add_class_weight, preprocessing_stages


def read_hbase(spark, host, table):
    """shortcut: lecture via Thrift + happybase, OK pour ~10^4-10^5 lignes ; au-delà passer au connecteur hbase-spark."""
    import happybase
    conn = happybase.Connection(host, port=9090)
    casts = {f.name: (float if f.dataType.typeName() == "double" else
                      int if f.dataType.typeName() == "integer" else str) for f in EVENT_SCHEMA}
    rows = []
    for key, data in conn.table(table).scan(batch_size=2000):
        data = {**data, b"d:event_id": key}  # PutHBaseRecord stocke event_id comme clé de ligne, pas en colonne
        rec = {}
        for f in EVENT_SCHEMA.names:
            raw = data.get(b"d:" + f.encode())
            rec[f] = None if raw is None else casts[f](raw.decode())
        rows.append(rec)
    conn.close()
    return spark.createDataFrame(rows, schema=EVENT_SCHEMA)


def candidates():
    lr = LogisticRegression(labelCol=LABEL, weightCol="weight", maxIter=100)
    dt = DecisionTreeClassifier(labelCol=LABEL, weightCol="weight", seed=42)
    rf = RandomForestClassifier(labelCol=LABEL, weightCol="weight", seed=42)
    gbt = GBTClassifier(labelCol=LABEL, weightCol="weight", seed=42)
    return {
        "LogisticRegression": (lr, ParamGridBuilder().addGrid(lr.regParam, [0.0, 0.01, 0.1]).build()),
        "DecisionTree": (dt, ParamGridBuilder().addGrid(dt.maxDepth, [5, 10]).build()),
        "RandomForest": (rf, ParamGridBuilder().addGrid(rf.numTrees, [50, 100])
                         .addGrid(rf.maxDepth, [8, 12]).build()),
        "GBT": (gbt, ParamGridBuilder().addGrid(gbt.maxDepth, [4, 6]).addGrid(gbt.maxIter, [50]).build()),
    }


def evaluate(pred):
    auc_pr = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderPR").evaluate(pred)
    auc_roc = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderROC").evaluate(pred)
    m = lambda name: MulticlassClassificationEvaluator(labelCol=LABEL, metricName=name, metricLabel=1.0).evaluate(pred)
    return {"auc_pr": auc_pr, "auc_roc": auc_roc, "precision": m("precisionByLabel"),
            "recall": m("recallByLabel"), "f1": m("fMeasureByLabel")}


def train_and_select(df, models=None, seed=42):
    df = add_class_weight(df.dropna())
    train, test = df.randomSplit([0.8, 0.2], seed=seed)
    pr_eval = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderPR")
    results, fitted = {}, {}
    for name, (est, grid) in (models or candidates()).items():
        tvs = TrainValidationSplit(estimator=est, estimatorParamMaps=grid, evaluator=pr_eval,
                                   trainRatio=0.8, seed=seed)
        model = Pipeline(stages=preprocessing_stages() + [tvs]).fit(train)
        # on remplace la TVS par le meilleur estimateur pour obtenir un PipelineModel simple
        model = PipelineModel(stages=model.stages[:-1] + [model.stages[-1].bestModel])
        results[name] = evaluate(model.transform(test))
        fitted[name] = model
        print(f"{name:20s} " + " ".join(f"{k}={v:.3f}" for k, v in results[name].items()), flush=True)
    best = max(results, key=lambda n: results[n]["auc_pr"])
    return best, fitted[best], results


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--hbase-host", default="hbase")
    p.add_argument("--table", default="sensor_history")
    p.add_argument("--out", default="/models")
    a = p.parse_args()

    spark = SparkSession.builder.appName("ai4i-train").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    df = read_hbase(spark, a.hbase_host, a.table).cache()
    print(f"Historique HBase : {df.count()} lignes, pannes = {df.filter(f'{LABEL}=1').count()}")

    best, model, results = train_and_select(df)
    model.write().overwrite().save(os.path.join(a.out, "best"))
    with open(os.path.join(a.out, "metrics.json"), "w") as f:
        json.dump({"best": best, "rows": df.count(), "results": results}, f, indent=2)
    print(f"Meilleur modèle : {best} -> {a.out}/best")
    spark.stop()


if __name__ == "__main__":
    main()
