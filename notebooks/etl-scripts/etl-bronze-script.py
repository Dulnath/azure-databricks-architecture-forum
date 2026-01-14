from pyspark.sql.functions import current_timestamp, col, to_json, struct

mongoConfig = {
  "spark.mongodb.read.connection.uri": "mongodb+srv://geveokumuthu_db_user:dataBricks627@cluster0.odvh5ee.mongodb.net/?appName=Cluster0",
  "spark.mongodb.read.database": "default",
  "spark.mongodb.read.collection": "fabricData",
  "spark.mongodb.write.connection.uri": "mongodb+srv://geveokumuthu_db_user:dataBricks627@cluster0.odvh5ee.mongodb.net/?appName=Cluster0",
  "spark.mongodb.write.database": "default",
  "spark.mongodb.write.collection": "fabricData"
}

raw_df = spark.read.format("mongodb").options(**mongoConfig).load()

bronze_data = raw_df.select(
    col("id").alias("doc_id"),
    to_json(struct("*")).alias("raw_content"),
    col("docType").alias("doc_type"),
    current_timestamp().alias("ingestion_time")
)

bronze_data.write.format("delta") \
  .mode("overwrite") \
  .option("overwriteSchema", "true") \
  .saveAsTable("`fabric-data`.default.`fabric-data-bronze`")