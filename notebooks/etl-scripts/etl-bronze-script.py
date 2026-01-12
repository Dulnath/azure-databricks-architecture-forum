from pyspark.sql.functions import current_timestamp
import cosmosConfig from "../../config.py"

raw_cosmos_df = spark.read.format("cosmos.oltp").options(**cosmosConfig).load()

raw_df = raw_cosmos_df.withColumn("_ingested_at", current_timestamp())

bronze_data = raw_df.select(
    col("id").alias("doc_id"),
    to_json(struct("*")).alias("raw_content"),
    col("docType").alias("doc_type"),
    current_timestamp().alias("ingestion_time")
)

bronze_data.write.format("delta") \
  .mode("overwrite") \
  .option("overwriteSchema", "true") \
  .saveAsTable("fabric-data.default.fabric-data-bronze")