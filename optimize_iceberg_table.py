from pyspark.sql import SparkSession
import os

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
        raise RuntimeError("Iceberg JAR not found")
    
    spark = SparkSession.builder \
        .appName("Payment Table Optimizer") \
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

def optimize_table(spark):
    """Optimize the payments table by:
    1. Compacting small files
    2. Removing orphan files
    3. Expiring old snapshots
    """
    try:
        print("Starting table optimization...")
        
        # Compact small files by date partition
        print("\n1. Compacting small files...")
        spark.sql("""
            CALL local.system.rewrite_data_files(
                table => 'local.payments',
                strategy => 'binpack',
                options => map(
                    'min-input-files', '2',
                    'target-file-size-bytes', '536870912'
                )
            )
        """)
        
        # Remove orphan files
        print("\n2. Removing orphan files...")
        spark.sql("""
            CALL local.system.remove_orphan_files(
                table => 'local.payments'
            )
        """)
        
        # Expire old snapshots (keep last 5 days)
        print("\n3. Expiring snapshots...")
        spark.sql("""
            CALL local.system.expire_snapshots(
                table => 'local.payments',
                retain_last => 5,
                max_concurrent_deletes => 4
            )
        """)
        
        # Get table statistics
        print("\n4. Table statistics after optimization:")
        stats = spark.sql("SELECT * FROM local.payments.files").collect()
        print(f"Total data files: {len(stats)}")
        
        total_size_bytes = sum(row.file_size_in_bytes for row in stats)
        print(f"Total size: {total_size_bytes / (1024*1024):.2f} MB")
        
        print("\nTable optimization completed successfully!")
        
    except Exception as e:
        print(f"Error during optimization: {str(e)}")
        raise

def main():
    # Create Spark session
    spark = create_spark_session()
    print("Spark session created successfully")
    
    try:
        # Run optimization
        optimize_table(spark)
    finally:
        print("\nStopping Spark session...")
        spark.stop()

if __name__ == "__main__":
    main()