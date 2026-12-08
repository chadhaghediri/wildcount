from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("q19").getOrCreate()
py = spark.read.parquet("hdfs://namenode:9000/wildcount/gold/kpi_park_year")
yr = spark.read.parquet("hdfs://namenode:9000/wildcount/gold/kpi_year")

print("Species richness per park and year (countDistinct computed by Spark)")
py.groupBy("year").pivot("park_id").agg(F.first("species_richness")).orderBy("year").show(20, False)

print("Sum of the parks' richness vs true regional richness, per year")
s = py.groupBy("year").agg(F.sum("species_richness").alias("sum_of_parks"))
t = yr.select("year", F.col("species_richness").alias("true_richness"))
s.join(t, "year").withColumn("overcount", F.col("sum_of_parks") - F.col("true_richness")).orderBy("year").show(20, False)

spark.stop()
