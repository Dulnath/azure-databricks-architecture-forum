from pyspark.sql.functions import explode

# Read from Silver
silver_data = spark.read.table("fabric-data.default.product-silver")

# Explode history for Time-Series forecasting
gold_price_trends = silver_data.withColumn("priceHistory", explode("priceHistory")) \
    .select(
        "product_id",
        "category",
        col("priceHistory.date").cast("date").alias("date"),
        col("priceHistory.price").cast("decimal(10,2)").alias("price")
    )

# Write to Gold SQL Table
gold_price_trends.write.format("delta").mode("overwrite").saveAsTable("fabric-data.default.product_gold")