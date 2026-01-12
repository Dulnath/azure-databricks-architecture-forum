from pyspark.sql.functions import col

# Read from Bronze
bronze_data = spark.read.table("fabric-data.default.fabric-data-bronze")

# Clean and transform
product_silver_df = bronze_data.filter(col("doc_type") == "product") \
    .select(
    col("id").alias("id"),
    col("productId").alias("productId"),
    col("name").alias("name"),
    col("categoryName").alias("categoryName"),
    col("inventory").cast("int"),
    col("currentPrice").cast("decimal(10,2)").alias("currentPrice"),
    col("firstAvailable").cast("timestamp").alias("firstAvailable"),
    "priceHistory" 
)

review_silver_df = bronze_data.filter(col("doc_type") == "review") \
    .select(
    col("id").alias("id"),
    col("productId").alias("productId"),
    col("customerName").alias("customerName"),
    col("categoryName").alias("categoryName"),
    col("reviewDate").cast("reviewDate"),
    col("stars").cast("int").alias("stars"),
    col("reviewText").alias("reviewText")
)

# Write to Silver SQL Table
product_silver_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("fabric-data.`product-silver`")

review_silver_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("fabric-data.`review-silver`")