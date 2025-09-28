from pyspark.sql import SparkSession
from iceberg_config import create_iceberg_spark_session

# Create Spark session (no bucket creation needed for querying)
spark = create_iceberg_spark_session(
    app_name="Iceberg Query - S3",
    create_bucket=False
)

# Example queries
print("\nTotal records:")
spark.sql("SELECT COUNT(*) as total_records FROM local.payments").show()

print("\nRecords by date:")
spark.sql("SELECT date, COUNT(*) as records FROM local.payments GROUP BY date ORDER BY date").show()

print("\nAverage amount by payment_method:")
spark.sql("""
    SELECT payment_method, 
           COUNT(*) as transactions,
           ROUND(AVG(amount), 2) as avg_amount
    FROM local.payments
    GROUP BY payment_method
    ORDER BY avg_amount DESC
""").show()

print("\nTop 5 merchants by transaction volume:")
spark.sql("""
    SELECT merchant_name,
           merchant_category,
           COUNT(*) as transactions,
           ROUND(SUM(amount), 2) as total_amount
    FROM local.payments
    GROUP BY merchant_name, merchant_category
    ORDER BY transactions DESC
    LIMIT 5
""").show(truncate=False)

spark.stop()
