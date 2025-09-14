from pyspark.sql import SparkSession
import os

# Configure environment
os.environ["JAVA_TOOL_OPTIONS"] = "-Djava.security.manager=allow"

# Create Spark session with Iceberg support
warehouse_location = os.path.join(os.getcwd(), 'iceberg_warehouse')
iceberg_jar = os.path.join(os.getcwd(), "iceberg-spark-runtime-3.5_2.12-1.4.2.jar")

spark = SparkSession.builder \
    .appName("Iceberg Query") \
    .master("local[*]") \
    .config("spark.sql.warehouse.dir", warehouse_location) \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "hadoop") \
    .config("spark.sql.catalog.local.warehouse", warehouse_location) \
    .config("spark.jars", iceberg_jar) \
    .config("spark.sql.defaultCatalog", "local") \
    .getOrCreate()

# Configure Hadoop filesystem
spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", f"file://{os.getcwd()}")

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
