"""Spark Structured Streaming : lit les événements validés par NiFi, applique le meilleur modèle, écrit les prédictions.

spark-submit /app/stream.py
"""
import argparse

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import EVENT_SCHEMA


def predict(model, events):
    """events : DataFrame au schéma EVENT_SCHEMA -> prédictions (même code en batch et en streaming)."""
    return (model.transform(events)
            .withColumn("failure_proba", vector_to_array("probability")[1])
            .select("event_id", F.to_timestamp("event_time").alias("event_time"), "type",
                    "air_temperature", "process_temperature", "rotational_speed", "torque", "tool_wear",
                    "machine_failure", F.col("prediction").cast("int").alias("prediction"), "failure_proba",
                    F.current_timestamp().alias("processed_at")))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--topic", default="sensors-valid")
    p.add_argument("--model", default="/models/best")
    p.add_argument("--out", default="/data/predictions")
    p.add_argument("--checkpoint", default="/data/checkpoints/predictions")
    p.add_argument("--starting-offsets", default="latest")
    a = p.parse_args()

    spark = SparkSession.builder.appName("ai4i-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    model = PipelineModel.load(a.model)

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", a.bootstrap)
           .option("subscribe", a.topic)
           .option("startingOffsets", a.starting_offsets)
           .load())
    events = (raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
              .select("e.*").filter(F.col("event_id").isNotNull()))
    preds = predict(model, events)

    q = (preds.writeStream.format("parquet").option("path", a.out)
         .option("checkpointLocation", a.checkpoint).trigger(processingTime="5 seconds").start())
    (preds.select("event_id", "machine_failure", "prediction", F.round("failure_proba", 3).alias("p"))
     .writeStream.format("console").option("truncate", False).trigger(processingTime="5 seconds").start())
    q.awaitTermination()


if __name__ == "__main__":
    main()
