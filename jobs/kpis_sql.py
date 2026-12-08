from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("wildcount-kpis-sql").getOrCreate()
HDFS = "hdfs://namenode:9000/wildcount"

obs = spark.read.parquet(HDFS + "/clean/observations")
obs.createOrReplaceTempView("obs")

# --- 1) the park KPIs in SQL, compared with the DataFrame version ---
sql_park = spark.sql("""
    SELECT park_id,
           COUNT(*) AS observations,
           SUM(CASE WHEN iucn_category IN ('CR','EN','VU') THEN 1 ELSE 0 END) AS threatened_sightings,
           SUM(individual_count) AS individuals,
           COUNT(DISTINCT species) AS species_richness,
           COUNT(DISTINCT CASE WHEN observer_id <> 'UNKNOWN' THEN observer_id END) AS observers
    FROM obs
    GROUP BY park_id
""")
gold = spark.read.parquet(HDFS + "/gold/kpi_park")
print("rows only in SQL:", sql_park.exceptAll(gold).count())
print("rows only in DataFrame:", gold.exceptAll(sql_park).count())

# --- 2) hand check on 10 rows (park P03, year 2020): 4 threatened + 6 not threatened ---
base = obs.filter((F.col("park_id") == "P03") & (F.col("year") == 2020)).orderBy("obs_id")
sample = (base.filter(F.col("iucn_category") != "NE").limit(4)
          .union(base.filter(F.col("iucn_category") == "NE").limit(6)).cache())
sample.select("obs_id", "species", "iucn_category", "observer_id", "individual_count").show(truncate=False)
sample.agg(
    F.count("*").alias("observations"),
    F.sum(F.col("iucn_category").isin("CR", "EN", "VU").cast("int")).alias("threatened"),
    F.sum("individual_count").alias("individuals"),
    F.countDistinct("species").alias("richness"),
    F.countDistinct(F.when(F.col("observer_id") != "UNKNOWN", F.col("observer_id"))).alias("observers"),
).show()