"""Test de bout en bout du pipeline (à lancer après history + train + stream) :

  docker compose exec spark spark-submit /tests/check_pipeline.py

Vérifie : NiFi a bien séparé valides/invalides, HBase contient exactement l'historique valide,
aucun message invalide n'atteint HBase ni Spark, chaque événement live valide a une prédiction.
"""
import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/app")
from train import read_hbase  # noqa: E402

TOTAL, HISTORY = 10000, 8000


def keys(spark, topic):
    df = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
          .option("subscribe", topic).option("startingOffsets", "earliest").load())
    return {r.k for r in df.select(F.col("key").cast("string").alias("k")).collect()}


def ids_file(mode):
    with open(f"/data/invalid_ids_{mode}.txt") as f:
        return {line.strip() for line in f if line.strip()}


def main():
    spark = SparkSession.builder.appName("check-pipeline").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    failures = []

    def check(name, ok, detail=""):
        print(f"[{'OK' if ok else 'ÉCHEC'}] {name} {detail}")
        if not ok:
            failures.append(name)

    hist_ids = {f"{i:05d}" for i in range(1, HISTORY + 1)}
    live_ids = {f"{i:05d}" for i in range(HISTORY + 1, TOTAL + 1)}
    bad_hist, bad_live = ids_file("history"), ids_file("stream")
    raw, valid, invalid = keys(spark, "sensors-raw"), keys(spark, "sensors-valid"), keys(spark, "sensors-invalid")

    check("Kafka sensors-raw contient tous les événements", raw == hist_ids | live_ids, f"({len(raw)})")
    check("NiFi : invalides -> sensors-invalid", invalid == bad_hist | bad_live, f"({len(invalid)})")
    check("NiFi : valides -> sensors-valid", valid == (raw - invalid), f"({len(valid)})")
    check("Aucun id à la fois valide et invalide", not (valid & invalid))

    hbase = {r.event_id for r in read_hbase(spark, "hbase", "sensor_history").select("event_id").collect()}
    # l'historique grossit avec le flux : NiFi archive tous les valides (historique + live)
    check("HBase = tous les événements valides", hbase == valid, f"({len(hbase)} lignes)")
    check("Aucun invalide dans HBase", not (hbase & (bad_hist | bad_live)))

    metrics = json.load(open("/models/metrics.json"))
    res = metrics["results"]
    check("Plusieurs modèles comparés", len(res) >= 3, str(sorted(res)))
    check("Meilleur modèle = AUC-PR max", res[metrics["best"]]["auc_pr"] == max(r["auc_pr"] for r in res.values()),
          f"({metrics['best']}, auc_pr={res[metrics['best']]['auc_pr']:.3f})")

    pred = spark.read.parquet("/data/predictions")
    pred_ids = {r.event_id for r in pred.select("event_id").collect()}
    check("Une prédiction par événement live valide", pred_ids == live_ids - bad_live, f"({len(pred_ids)})")
    check("Aucune prédiction sur un invalide", not (pred_ids & bad_live))
    check("Prédictions bien formées", pred.filter("prediction NOT IN (0,1) OR failure_proba < 0 OR failure_proba > 1"
                                                  " OR failure_proba IS NULL").count() == 0)
    p = pred.dropDuplicates(["event_id"])
    tp = p.filter("prediction=1 AND machine_failure=1").count()
    print(f"     flux : {p.count()} événements, {p.filter('machine_failure=1').count()} pannes réelles, "
          f"{p.filter('prediction=1').count()} prédites, {tp} vraies détections, "
          f"accuracy={p.filter('prediction=machine_failure').count() / p.count():.3f}")

    spark.stop()
    print("\nRÉSULTAT :", "TOUT OK" if not failures else f"{len(failures)} échec(s) : {failures}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
