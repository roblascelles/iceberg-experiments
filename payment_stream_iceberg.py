from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *
from faker import Faker
import time
import datetime
import random
import os
import uuid

# Initialize Faker
fake = Faker()

def custom_round(num, decimals=2):
    """Round a float to a specified number of decimal places"""
    factor = 10 ** decimals
    return float(int(num * factor)) / factor

def create_spark_session():
    """Create and configure Spark session with Iceberg support"""
    # Set Python path
    python_path = os.path.join(os.getcwd(), ".venv", "bin", "python")
    os.environ["PYSPARK_PYTHON"] = python_path
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_path
    
    # Set Java security manager option
    os.environ["JAVA_TOOL_OPTIONS"] = "-Djava.security.manager=allow"
    
    # Create and configure Spark
    warehouse_location = os.path.join(os.getcwd(), 'iceberg_warehouse')
    os.makedirs(warehouse_location, exist_ok=True)
    
    # Get the path to the Iceberg runtime JAR
    iceberg_jar = os.path.join(os.getcwd(), "iceberg-spark-runtime-3.5_2.12-1.4.2.jar")
    if not os.path.exists(iceberg_jar):
        raise RuntimeError("Iceberg JAR not found. Please download it using: wget https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.4.2/iceberg-spark-runtime-3.5_2.12-1.4.2.jar")
    
    spark = SparkSession.builder \
        .appName("Payment Streaming Demo - Iceberg") \
        .master("local[*]") \
        .config("spark.sql.warehouse.dir", warehouse_location) \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.local.type", "hadoop") \
        .config("spark.sql.catalog.local.warehouse", warehouse_location) \
        .config("spark.jars", iceberg_jar) \
        .config("spark.sql.defaultCatalog", "local") \
        .getOrCreate()
    
    # Configure Hadoop filesystem
    hadoopConf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoopConf.set("fs.defaultFS", f"file://{os.getcwd()}")
    
    return spark

def create_payment_schema():
    """Define schema for payments data"""
    return StructType([
        StructField("id", StringType(), False),
        StructField("timestamp", TimestampType(), False),
        StructField("amount", DoubleType(), False),
        StructField("currency", StringType(), False),
        StructField("card_type", StringType(), True),
        StructField("card_number_last4", StringType(), True),
        StructField("customer_id", StringType(), False),
        StructField("customer_name", StringType(), True),
        StructField("customer_email", StringType(), True),
        StructField("merchant_id", StringType(), False),
        StructField("merchant_name", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("transaction_type", StringType(), False),
        StructField("payment_method", StringType(), False),
        StructField("payment_status", StringType(), False),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("ip_address", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("payment_gateway", StringType(), True),
        StructField("risk_score", DoubleType(), True),
        StructField("error_code", StringType(), True)
    ])

def generate_payment_batch(batch_size=10):
    """Generate a batch of fake payment records"""
    payments = []
    for _ in range(batch_size):
        now = datetime.datetime.now()
        amount = custom_round(random.uniform(1, 1000))
        payment = (
            str(uuid.uuid4()),  # id
            now,  # timestamp
            amount,  # amount
            random.choice(['USD', 'EUR', 'GBP', 'JPY']),  # currency
            random.choice(['VISA', 'MASTERCARD', 'AMEX', 'DISCOVER']),  # card_type
            str(random.randint(1000, 9999)),  # card_number_last4
            str(uuid.uuid4()),  # customer_id
            fake.name(),  # customer_name
            fake.email(),  # customer_email
            str(uuid.uuid4()),  # merchant_id
            fake.company(),  # merchant_name
            random.choice(['RETAIL', 'FOOD', 'TRAVEL', 'ENTERTAINMENT']),  # merchant_category
            random.choice(['PURCHASE', 'REFUND', 'AUTHORIZATION']),  # transaction_type
            random.choice(['CARD', 'WALLET', 'BANK_TRANSFER']),  # payment_method
            random.choice(['SUCCESS', 'PENDING', 'FAILED']),  # payment_status
            fake.country(),  # country
            fake.city(),  # city
            fake.ipv4(),  # ip_address
            random.choice(['MOBILE', 'DESKTOP', 'TABLET']),  # device_type
            random.choice(['STRIPE', 'PAYPAL', 'SQUARE']),  # payment_gateway
            custom_round(random.uniform(0, 1)),  # risk_score
            random.choice([None, 'E001', 'E002', 'E003'])  # error_code
        )
        payments.append(payment)
    return payments

def ensure_table_exists(spark):
    """Ensure the payments table exists"""
    try:
        # Try to read the table to see if it exists
        spark.table("local.payments")
        print("Found existing payments table")

        #spark.sql("DROP TABLE IF EXISTS local.payments")
        #print("Dropped existing payments table")
        return
    except:
        print("Creating new Iceberg payments table...")
        # Create table using SQL
        create_table_sql = """
        CREATE TABLE local.payments (
            id STRING,
            timestamp TIMESTAMP,
            amount DOUBLE,
            currency STRING,
            card_type STRING,
            card_number_last4 STRING,
            customer_id STRING,
            customer_name STRING,
            customer_email STRING,
            merchant_id STRING,
            merchant_name STRING,
            merchant_category STRING,
            transaction_type STRING,
            payment_method STRING,
            payment_status STRING,
            country STRING,
            city STRING,
            ip_address STRING,
            device_type STRING,
            payment_gateway STRING,
            risk_score DOUBLE,
            error_code STRING,
            date STRING
        )
        USING iceberg
        PARTITIONED BY (date)
        SORT BY (id)
        TBLPROPERTIES (
            'write.format.default' = 'parquet',
            'write.metadata.compression-codec' = 'gzip',
            'write.parquet.compression-codec' = 'snappy',
            'write.metadata.metrics.default' = 'full'
        )
        """
        spark.sql(create_table_sql)
        print("Iceberg table created successfully")

def stream_payments(spark, batch_size=10, max_records=None, duration_seconds=None):
    """Stream payments to Iceberg table
    
    Args:
        spark: SparkSession
        batch_size: Number of records per batch
        max_records: Maximum number of records to generate (None for unlimited)
        duration_seconds: How long to run in seconds (None for unlimited)
    """
    schema = create_payment_schema()
    ensure_table_exists(spark)
    
    try:
        start_time = time.time()
        total_records = 0
        
        while True:
            # Check if we've reached max records
            if max_records and total_records >= max_records:
                print(f"\nReached maximum records ({max_records})")
                break
                
            # Check if we've exceeded duration
            if duration_seconds and (time.time() - start_time) >= duration_seconds:
                print(f"\nReached maximum duration ({duration_seconds} seconds)")
                break
            
            # Generate payment batch
            payments = generate_payment_batch(batch_size)
            
            # Create DataFrame and add date partition
            df = spark.createDataFrame(payments, schema) \
                .withColumn('date', date_format('timestamp', 'yyyy-MM-dd'))
            
            # Add date partition column
            df = df.withColumn('date', date_format('timestamp', 'yyyy-MM-dd'))
            
            try:
                # Write to Iceberg table
                df.write \
                    .format("iceberg") \
                    .mode("append") \
                    .saveAsTable("local.payments")
                
                total_records += batch_size
                print(f"Wrote {batch_size} payments at {datetime.datetime.now()} (Total: {total_records})")
                
                # Wait for 1 second before next batch
                # time.sleep(1)
                
            except Exception as e:
                print(f"Error writing batch: {str(e)}")
                raise
            
    except KeyboardInterrupt:
        print(f"\nStopping payment stream... (Total records written: {total_records})")

def main():
    # Create Spark session
    spark = create_spark_session()
    print("Spark session created successfully")
    
    try:
        # Start streaming payments (will run for 30 seconds)
        stream_payments(spark, batch_size=100, duration_seconds=1800)
    finally:
        print("\nStopping Spark session...")
        spark.stop()

if __name__ == "__main__":
    main()
