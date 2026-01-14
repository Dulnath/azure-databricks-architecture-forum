from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, DoubleType, ArrayType
from pyspark.sql.functions import current_timestamp, col, to_json, from_json, struct

review_schema = StructType([
    StructField("id", StringType(), False),
    StructField("productId", StringType(), False),
    StructField("categoryName", StringType(), True),
    StructField("customerName", StringType(), True),
    StructField("reviewDate", TimestampType(), True),
    StructField("stars", IntegerType(), True),
    StructField("reviewText", StringType(), True)
])

# Read from Bronze
bronze_data = spark.read.table("`fabric-data`.default.`fabric-data-bronze`")

review_bronze = bronze_data.filter(col("doc_type") == "review")

review_silver_df= review_bronze.withColumn("raw_content", from_json(col("raw_content"), review_schema)) \
                       .select("doc_id", "raw_content.*", "ingestion_time")

review_silver_df_cleaned = review_silver_df.dropna()

#Write to silver tab
review_silver_df_cleaned.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("`fabric-data`.default.`review-silver`")