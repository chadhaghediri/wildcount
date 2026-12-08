import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("wildcount-perf").getOrCreate()
HDFS = "hdfs://namenode:9000/wildcount"

DDL = ("obs_id string, year int, month int, park_id string, species string, genus string, "
       "family string, class_name string, observer_id string, iucn_category string, "
       "individual_count double, basis_of_record string, is_field_observation boolean, "
       "lat double, lon double, source string")

def timed(label, fn):
    t = time.time()
    r = fn()
    print(f"### {label}: {time.time() - t:.1f} s (result {r})")

def query(df):
    return df.groupBy("park_id").agg(F.countDistinct("species").alias("richness"))

# --- 1) plan, partitions ---
pq = spark.read.parquet(HDFS + "/clean/observations")
print("### PLAN (richness per park)")
query(pq).explain()
print("### PLAN (filter year = 2024)")
pq.filter("year = 2024").groupBy("park_id").count().explain()
print("### input partitions:", pq.rdd.getNumPartitions())
print("### shuffle partitions (setting):", spark.conf.get("spark.sql.shuffle.partitions"))

# --- 2) CSV vs Parquet: same query, run twice each ---
csv = spark.read.schema(DDL).option("header", True).csv(HDFS + "/raw/observations.csv")
for i in (1, 2):
    timed(f"CSV run {i}", lambda: query(csv).count())
for i in (1, 2):
    timed(f"Parquet run {i}", lambda: query(pq).count())

# --- 3) with / without cache (Parquet) ---
for i in (1, 2):
    timed(f"no cache run {i}", lambda: query(pq).count())
pq.cache()
timed("cache fill (first action)", lambda: pq.count())
for i in (1, 2):
    timed(f"with cache run {i}", lambda: query(pq).count())