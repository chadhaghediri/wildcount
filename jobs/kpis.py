from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("wildcount-kpis").getOrCreate()
HDFS = "hdfs://namenode:9000/wildcount"

obs = (spark.read.parquet(HDFS + "/clean/observations")
       .withColumn("is_threatened", F.col("iucn_category").isin("CR", "EN", "VU")))

def kpis(df, keys):
    g = df.groupBy(*keys) if keys else df.groupBy()
    return g.agg(
        F.count("*").alias("observations"),
        F.sum(F.col("is_threatened").cast("int")).alias("threatened_sightings"),
        F.sum("individual_count").alias("individuals"),
        F.countDistinct("species").alias("species_richness"),
        F.countDistinct(F.when(F.col("observer_id") != "UNKNOWN", F.col("observer_id"))).alias("observers"),
    )

park_year = kpis(obs, ["park_id", "year"])
park = kpis(obs, ["park_id"])
total = kpis(obs, [])

park_year.write.mode("overwrite").parquet(HDFS + "/gold/kpi_park_year")
park.write.mode("overwrite").parquet(HDFS + "/gold/kpi_park")
total.write.mode("overwrite").parquet(HDFS + "/gold/kpi_total")

park.orderBy("park_id").show()
total.show()
print("sum of the parks' richness:", park.agg(F.sum("species_richness")).first()[0])
print("overall richness:", total.first()["species_richness"])