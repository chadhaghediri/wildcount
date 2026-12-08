from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("wildcount-gold").getOrCreate()
HDFS = "hdfs://namenode:9000/wildcount"
GOLD = HDFS + "/gold"

obs = (spark.read.parquet(HDFS + "/clean/observations")
       .withColumn("is_threatened", F.col("iucn_category").isin("CR", "EN", "VU"))
       .fillna({"class_name": "Unknown"}))
observers = spark.read.option("header", True).csv(HDFS + "/raw/dims/observers.csv")
threat = F.sum(F.col("is_threatened").cast("int")).alias("threatened_sightings")

def save(df, name):
    df.write.mode("overwrite").parquet(GOLD + "/" + name)
    print("### written", name, spark.read.parquet(GOLD + "/" + name).count(), "rows")

# 1) per year, all parks together
save(obs.groupBy("year").agg(
        F.count("*").alias("observations"), threat,
        F.countDistinct("species").alias("species_richness"),
        F.countDistinct(F.when(F.col("observer_id") != "UNKNOWN", F.col("observer_id"))).alias("observers")),
     "kpi_year")

# 2) per park and month (+ ALL parks)
save(obs.cube("park_id", "month").agg(
        F.count("*").alias("observations"), threat,
        F.countDistinct("species").alias("species_richness"))
     .filter(F.col("month").isNotNull()).fillna({"park_id": "ALL"}),
     "kpi_month")

# 3) per park and class (+ ALL parks)
save(obs.cube("park_id", "class_name").agg(
        F.count("*").alias("observations"),
        F.countDistinct("species").alias("species_richness"))
     .filter(F.col("class_name").isNotNull()).fillna({"park_id": "ALL"}),
     "kpi_class")

# 4) per park and observer type (+ ALL parks); observer_id itself is never stored
typed = (obs.join(F.broadcast(observers), "observer_id", "left")
            .withColumn("observer_type", F.coalesce(F.col("observer_type"), F.lit("unknown"))))
save(typed.cube("park_id", "observer_type").agg(
        F.count("*").alias("observations"),
        F.countDistinct(F.when(F.col("observer_id") != "UNKNOWN", F.col("observer_id"))).alias("observers"))
     .filter(F.col("observer_type").isNotNull()).fillna({"park_id": "ALL"}),
     "kpi_observer_type")

# 5) threatened species per park (no coordinates)
threatened = obs.filter("is_threatened")
save(threatened.groupBy("park_id", "species", "iucn_category").agg(F.count("*").alias("sightings")),
     "threatened_species")

# 6) threatened species on a rounded grid (0.1 degree): no exact location, no species, no observer
save(threatened.withColumn("grid_lat", F.round("lat", 1)).withColumn("grid_lon", F.round("lon", 1))
     .groupBy("park_id", "iucn_category", "grid_lat", "grid_lon").agg(F.count("*").alias("sightings")),
     "threatened_grid")