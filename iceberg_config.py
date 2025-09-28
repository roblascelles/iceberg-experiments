from pyspark.sql import SparkSession
import os
import boto3
from botocore.exceptions import ClientError

def create_s3_bucket_if_not_exists():
    """Create S3 bucket in MinIO if it doesn't exist"""
    try:
        # Get S3 configuration from environment
        aws_access_key = os.getenv('AWS_ACCESS_KEY_ID', 'minioadmin')
        aws_secret_key = os.getenv('AWS_SECRET_ACCESS_KEY', 'minioadmin')
        aws_endpoint = os.getenv('AWS_ENDPOINT', 'http://localhost:9000')
        bucket_name = os.getenv('S3_BUCKET', 'iceberg-warehouse')
        
        # If running in Docker, use container endpoint
        if os.path.exists("/.dockerenv"):
            aws_endpoint = os.getenv('AWS_ENDPOINT', 'http://minio:9000')
        
        # Create S3 client
        s3_client = boto3.client(
            's3',
            endpoint_url=aws_endpoint,
            aws_access_key_id=aws_access_key,
            aws_secret_access_key=aws_secret_key,
            region_name=os.getenv('AWS_REGION', 'us-east-1')
        )
        
        # Check if bucket exists, create if not
        try:
            s3_client.head_bucket(Bucket=bucket_name)
            print(f"S3 bucket '{bucket_name}' already exists")
        except ClientError as e:
            if e.response['Error']['Code'] == '404':
                s3_client.create_bucket(Bucket=bucket_name)
                print(f"Created S3 bucket '{bucket_name}'")
            else:
                raise e
                
    except Exception as e:
        print(f"Warning: Could not create/verify S3 bucket: {e}")
        print("Make sure MinIO is running and accessible")

def create_iceberg_spark_session(app_name="Iceberg Application", create_bucket=False):
    """
    Create and configure Spark session with Iceberg and S3 support
    
    Args:
        app_name (str): Name for the Spark application
        create_bucket (bool): Whether to create S3 bucket if it doesn't exist
    
    Returns:
        SparkSession: Configured Spark session
    """
    # Set Python path based on environment
    if os.path.exists("/.dockerenv"):  # Check if we're running in Docker
        python_path = "/usr/bin/python3"
    else:  # Running locally
        python_path = os.path.join(os.getcwd(), ".venv", "bin", "python")
        if not os.path.exists(python_path):
            python_path = "python"  # Fallback to system Python if no venv
    
    os.environ["PYSPARK_PYTHON"] = python_path
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_path
    
    # Set Java security manager option
    os.environ["JAVA_TOOL_OPTIONS"] = "-Djava.security.manager=allow"
    
    # Get S3 configuration from environment
    aws_access_key = os.getenv('AWS_ACCESS_KEY_ID', 'minioadmin')
    aws_secret_key = os.getenv('AWS_SECRET_ACCESS_KEY', 'minioadmin')
    aws_endpoint = os.getenv('AWS_ENDPOINT', 'http://localhost:9000')
    bucket_name = os.getenv('S3_BUCKET', 'iceberg-warehouse')
    aws_region = os.getenv('AWS_REGION', 'us-east-1')
    
    # If running in Docker, use container endpoint
    if os.path.exists("/.dockerenv"):
        aws_endpoint = os.getenv('AWS_ENDPOINT', 'http://minio:9000')
    
    # S3 warehouse location
    warehouse_location = f"s3a://{bucket_name}/iceberg-warehouse"
    print("Using S3 warehouse location:", warehouse_location)
    print("Using S3 endpoint:", aws_endpoint)
    
    # Create S3 bucket if requested
    if create_bucket:
        create_s3_bucket_if_not_exists()
    
    # Get the path to the required JARs
    lib_dir = os.path.join(os.getcwd(), "lib")
    iceberg_jar = os.path.join(lib_dir, "iceberg-spark-runtime-3.5_2.12-1.4.2.jar")
    hadoop_aws_jar = os.path.join(lib_dir, "hadoop-aws-3.3.4.jar")
    aws_sdk_jar = os.path.join(lib_dir, "aws-java-sdk-bundle-1.12.262.jar")
    
    if not os.path.exists(iceberg_jar):
        raise RuntimeError("Iceberg JAR not found. Please download it using: curl -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.4.2/iceberg-spark-runtime-3.5_2.12-1.4.2.jar")
    
    # Combine all JARs
    jars = f"{iceberg_jar},{hadoop_aws_jar},{aws_sdk_jar}"
    
    spark = SparkSession.builder \
        .appName(app_name) \
        .master("local[*]") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.local.type", "hadoop") \
        .config("spark.sql.catalog.local.warehouse", warehouse_location) \
        .config("spark.sql.defaultCatalog", "local") \
        .config("spark.jars", jars) \
        .config("spark.hadoop.fs.s3a.endpoint", aws_endpoint) \
        .config("spark.hadoop.fs.s3a.access.key", aws_access_key) \
        .config("spark.hadoop.fs.s3a.secret.key", aws_secret_key) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .getOrCreate()
    
    # Configure Hadoop filesystem for S3
    hadoopConf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoopConf.set("fs.s3a.endpoint", aws_endpoint)
    hadoopConf.set("fs.s3a.access.key", aws_access_key)
    hadoopConf.set("fs.s3a.secret.key", aws_secret_key)
    hadoopConf.set("fs.s3a.path.style.access", "true")
    hadoopConf.set("fs.s3a.connection.ssl.enabled", "false")
    hadoopConf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hadoopConf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    
    print("Spark session configured for S3 storage")
    return spark