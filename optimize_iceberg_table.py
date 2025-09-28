from pyspark.sql import SparkSession
from iceberg_config import create_iceberg_spark_session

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
    # Create Spark session (no bucket creation needed for optimize)
    spark = create_iceberg_spark_session(
        app_name="Payment Table Optimizer - S3",
        create_bucket=False
    )
    print("Spark session created successfully")
    
    try:
        # Run optimization
        optimize_table(spark)
    finally:
        print("\nStopping Spark session...")
        spark.stop()

if __name__ == "__main__":
    main()