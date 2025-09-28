# Payment Stream Demo

This project demonstrates streaming payment data generation using PySpark, with support for Apache Iceberg table format.

## Setup

### Docker Setup 

The easiest way to run this project is using Docker, which automatically downloads all required JARs:

```bash
# Build and start services
docker compose up --build
```

### Local Development Setup

If you want to run the Python scripts locally:

1. Create a Python virtual environment:
```bash
python -m venv .venv
source .venv/bin/activate  # On Windows use: .venv\Scripts\activate
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

3. Download required JARs for Iceberg and S3 support:
```bash
# Create lib directory
mkdir -p lib

# Iceberg Spark Runtime
curl -o lib/iceberg-spark-runtime-3.5_2.12-1.4.2.jar https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.4.2/iceberg-spark-runtime-3.5_2.12-1.4.2.jar

# Hadoop AWS for S3 support
curl -o lib/hadoop-aws-3.3.4.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar

# AWS Java SDK
curl -o lib/aws-java-sdk-bundle-1.12.262.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
```

4. Start MinIO locally:
```bash
docker compose up -d minio
```

## Running the Demo

### Docker (Recommended)

```bash
# Build and start all services (MinIO + Payment Stream)
docker compose up --build

# Or start MinIO first, then the payment stream
docker compose up -d minio
docker compose up payment-stream

# View logs
docker compose logs -f payment-stream
```

### Local Development

After completing the local setup above:

```bash
# Make sure MinIO is running
docker compose up -d minio

# Run the script locally (make sure you're in your virtual environment)
python payment_stream_iceberg.py
```


### MinIO Console Access

- URL: http://localhost:9001
- Username: minioadmin
- Password: minioadmin

The scripts will:
- Generate 100 payment records per batch
- Write them to a table partitioned by date
- Run for 30 seconds by default

## Configuration Options

You can modify these parameters in `main()` function:

```python
# Run for a different duration (e.g., 60 seconds)
stream_payments(spark, schema, duration_seconds=60)

# Generate a specific number of records
stream_payments(spark, schema, max_records=1000)

# Change the batch size (records per second)
stream_payments(spark, schema, batch_size=20)

# Run indefinitely until Ctrl+C
stream_payments(spark, schema)
```

## Output Data

### Docker Setup
- **MinIO Storage**: `./minio-data/iceberg-warehouse/`
- **Format**: Iceberg (using Parquet as underlying storage)
- **Partitioning**: By date (YYYY-MM-DD)
- **Access**: MinIO Console at http://localhost:9001

### Iceberg Version
- **Docker**: Stored in MinIO at `s3a://iceberg-warehouse/iceberg-warehouse/`
- **Local**: `./iceberg_warehouse/local/payments/` (if running locally)
- Format: Iceberg (using Parquet as underlying storage)
- Partitioning: By date (YYYY-MM-DD)
- Metadata: Stored in Iceberg format for better table management

## Schema

The payment data includes:
- `id`: Unique payment ID (UUID)
- `timestamp`: Payment timestamp
- `amount`: Payment amount (double)
- `currency`: Payment currency (USD, EUR, GBP, JPY)
- `card_type`: Type of card used
- `customer_id`: Unique customer ID
- `merchant_id`: Unique merchant ID
- `transaction_type`: PURCHASE, REFUND, or AUTHORIZATION
- `payment_status`: SUCCESS, PENDING, or FAILED
- ... and more

## Dependencies

### Docker (Recommended)
- Docker and Docker Compose
- All JARs and Python dependencies are handled automatically

### Local Development
- Python 3.x
- PySpark 3.5.0
- Faker
- boto3 (for S3 support)
- Required JARs:
  - Iceberg Spark Runtime 3.5_2.12 JAR
  - Hadoop AWS JAR (for S3 support)
  - AWS Java SDK Bundle JAR
