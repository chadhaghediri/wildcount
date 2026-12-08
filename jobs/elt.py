from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

spark = SparkSession.builder.appName("wildcount-elt").getOrCreate()

schema = StructType([
    StructField("obs_id", StringType()),
    StructField("year", IntegerType()),
    StructField("month", IntegerType()),
    StructField("park_id", StringType()),
    StructField("species", StringType()),
    StructField("genus", StringType()),
    StructField("family", StringType()),
    StructField("class_name", StringType()),
    StructField("observer_id", StringType()),
    StructField("iucn_category", StringType()),
    StructField("individual_count", DoubleType()),
    StructField("basis_of_record", StringType()),
    StructField("is_field_observation", BooleanType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("source", StringType()),
])

HDFS = "hdfs://namenode:9000/wildcount"
raw = spark.read.schema(schema).option("header", True).csv(HDFS + "/raw/observations.csv")

parks = (spark.read.option("header", True).csv(HDFS + "/raw/dims/parks.csv")
         .select("park_id").withColumn("park_ok", F.lit(True)))

df = raw.join(F.broadcast(parks), "park_id", "left")

reason = (F.when(F.col("species").isNull(), "missing_species")
    .when(F.col("lat").isNull() | F.col("lon").isNull()
          | (F.col("lat") < 28) | (F.col("lat") > 40)
          | (F.col("lon") < 5) | (F.col("lon") > 15), "bad_coordinates")
    .when(F.col("park_ok").isNull(), "unknown_park")
    .when(F.col("year").isNull() | F.col("month").isNull()
          | (F.col("year") < 2015) | (F.col("year") > 2025)
          | (F.col("month") < 1) | (F.col("month") > 12), "bad_date"))

df = df.withColumn("reject_reason", reason).cache()

valid = df.filter(F.col("reject_reason").isNull()).drop("park_ok", "reject_reason")
rejects = df.filter(F.col("reject_reason").isNotNull()).drop("park_ok")

staged = raw.count()
loaded = valid.count()
rejected = rejects.count()
print("staged:", staged, "loaded:", loaded, "rejected:", rejected)
print("reconciled:", staged == loaded + rejected)
rejects.groupBy("reject_reason").count().show()

# 1) the 61 unexpected rejects: which ones are NOT injected dirty rows?
(rejects.filter(F.col("source") != "dirty")
        .select("obs_id", "park_id", "species", "lat", "lon", "reject_reason")
        .show(10, truncate=False))

# 2) clean data: Parquet, partitioned by year
valid.write.mode("overwrite").partitionBy("year").parquet(HDFS + "/clean/observations")

# 3) rejected rows kept for audit
rejects.write.mode("overwrite").option("header", True).csv(HDFS + "/rejects")

# 4) data-quality statistics for the governance page
from datetime import datetime
dq_run = spark.createDataFrame(
    [(datetime.now().isoformat(timespec="seconds"), staged, loaded, rejected)],
    ["run_ts", "staged", "loaded", "rejected"])
dq_run.write.mode("overwrite").parquet(HDFS + "/gold/dq_run")
rejects.groupBy("reject_reason").count().write.mode("overwrite").parquet(HDFS + "/gold/dq_reasons")