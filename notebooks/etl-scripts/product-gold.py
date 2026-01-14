from pyspark.sql.functions import explode, col

# Read from Silver
silver_data = spark.read.table("`fabric-data`.default.`product-silver`")

# Explode history for Time-Series forecasting
gold_price_trends = silver_data.withColumn("priceHistory", explode(col("priceHistory"))) \
    .select(
        col("productId"),
        col("categoryName").alias("category"),
        col("priceHistory.date").cast("timestamp").alias("observedDate"),
        col("priceHistory.price").cast("decimal(18,2)").alias("price")
    )

# Write to Gold SQL Table
gold_price_trends.write.format("delta").mode("overwrite").saveAsTable("`fabric-data`.default.`product-gold`")