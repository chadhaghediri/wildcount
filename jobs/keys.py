from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("wildcount-keys").getOrCreate()
HDFS = "hdfs://namenode:9000/wildcount"

obs = spark.read.parquet(HDFS + "/clean/observations")
obs.select("park_id").write.mode("overwrite").text(HDFS + "/keys")
print("keys written:", obs.count())