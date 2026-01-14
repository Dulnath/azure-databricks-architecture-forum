from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, DoubleType, ArrayType
from pyspark.sql.functions import current_timestamp, col, to_json, from_json, struct

product_schema = StructType([
    StructField("id", StringType(), False),
    StructField("productId", StringType(), True),
    StructField("name", StringType(), True),
    StructField("description", StringType(), True),
    StructField("categoryName", StringType(), True),
    StructField("countryOfOrigin", StringType(), True),
    StructField("inventory", IntegerType(), True),
    StructField("firstAvailable", TimestampType(), True),
    StructField("currentPrice", DoubleType(), True),
    StructField("priceHistory", ArrayType(StructType([
        StructField("date", TimestampType(), True),
        StructField("price", DoubleType(), True)
    ])), True)
])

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

product_bronze = bronze_data.filter(col("doc_type") == "product")
review_bronze = bronze_data.filter(col("doc_type") == "review")

product_silver_df = product_bronze.withColumn("raw_content", from_json(col("raw_content"), product_schema)) \
                       .select("doc_id", "raw_content.*", "ingestion_time")

review_silver_df = review_bronze.withColumn("raw_content", from_json(col("raw_content"), review_schema)) \
                       .select("doc_id", "raw_content.*", "ingestion_time")


# Write to Silver SQL Table
product_silver_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("`fabric-data`.default.`product-silver`")

review_silver_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("`fabric-data`.default.`review-silver`")