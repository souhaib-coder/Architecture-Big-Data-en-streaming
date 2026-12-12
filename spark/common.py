"""Schéma des événements + étapes de prétraitement partagées entre l'entraînement et le streaming.

Le prétraitement est intégré au PipelineModel, ce qui évite tout décalage entre entraînement et prédiction.
"""
from pyspark.ml.feature import OneHotEncoder, SQLTransformer, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_time", StringType()),
    StructField("udi", IntegerType()),
    StructField("product_id", StringType()),
    StructField("type", StringType()),
    StructField("air_temperature", DoubleType()),
    StructField("process_temperature", DoubleType()),
    StructField("rotational_speed", IntegerType()),
    StructField("torque", DoubleType()),
    StructField("tool_wear", IntegerType()),
    StructField("machine_failure", IntegerType()),
])

NUMERIC = ["air_temperature", "process_temperature", "rotational_speed", "torque", "tool_wear",
           "temp_diff", "power", "strain"]
LABEL = "machine_failure"

# Features dérivées physiquement motivées (cf. modes de panne HDF/PWF/OSF de AI4I)
FEATURE_SQL = """
SELECT *,
       process_temperature - air_temperature            AS temp_diff,
       torque * rotational_speed * 2 * PI() / 60         AS power,
       tool_wear * torque                                AS strain
FROM __THIS__
WHERE air_temperature IS NOT NULL AND process_temperature IS NOT NULL
  AND rotational_speed IS NOT NULL AND torque IS NOT NULL AND tool_wear IS NOT NULL
"""


def preprocessing_stages():
    return [
        SQLTransformer(statement=FEATURE_SQL),
        StringIndexer(inputCol="type", outputCol="type_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["type_idx"], outputCols=["type_vec"]),
        VectorAssembler(inputCols=NUMERIC, outputCol="num_vec"),
        StandardScaler(inputCol="num_vec", outputCol="num_scaled"),
        VectorAssembler(inputCols=["num_scaled", "type_vec"], outputCol="features"),
    ]


def add_class_weight(df, label=LABEL):
    """Poids inverse à la fréquence : les pannes ne représentent que ~3,4 % des lignes."""
    from pyspark.sql import functions as F
    pos = df.filter(F.col(label) == 1).count()
    n = df.count()
    w_pos = n / (2.0 * max(pos, 1))
    w_neg = n / (2.0 * max(n - pos, 1))
    return df.withColumn("weight", F.when(F.col(label) == 1, w_pos).otherwise(w_neg))
