from pyspark.sql.functions import explode, col, avg, round

# Read from Silver
silver_data = spark.read.table("`fabric-data`.default.`review-silver`")

review_silver = silver_data \
    .select(
        col("productId"),
        col("categoryName"),
        col("stars"),
    )

review_gold_df = silver_data.groupBy("productId", "categoryName") \
    .agg(
        round(avg("stars"), 2).alias("averageRating")
    )

review_gold_df.write.mode("overwrite").saveAsTable("`fabric-data`.default.`review-gold`")