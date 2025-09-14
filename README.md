# Payment Stream Demo

This project demonstrates streaming payment data generation using PySpark, with support for both Parquet and Apache Iceberg table formats.

## Features

- Generates realistic payment data using Faker library
- Streams data at 10 records per second
- Partitions data by date
- Supports both Parquet and Iceberg table formats
- Full payment schema with 20+ fields including:
  - Transaction details (ID, amount, currency)
  - Customer information
  - Merchant information
  - Payment method details
  - Risk scores and status

### Parquet vs Iceberg

The project provides two implementations:

#### Parquet (`payment_stream_parquet.py`)
- Simple, traditional Parquet file format
- Direct file system writes
- Basic partitioning support
- Suitable for basic data lake scenarios

#### Iceberg (`payment_stream_iceberg.py`)
- Advanced table format with schema evolution
- ACID transactions
- Time travel capabilities
- Partition evolution
- Better metadata management
- Optimistic concurrency support

## Setup

1. Create a Python virtual environment:
```bash
python -m venv .venv
source .venv/bin/activate  # On Windows use: .venv\Scripts\activate
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

3. For Iceberg support, download the runtime JAR:
```bash
curl -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.4.2/iceberg-spark-runtime-3.5_2.12-1.4.2.jar
```

## Running the Demo

The scripts will:
- Generate 10 payment records per second
- Write them to a table partitioned by date
- Run for 30 seconds by default

### Parquet Version
```bash
# Make sure you're in your virtual environment, then:
python payment_stream_parquet.py
```

### Iceberg Version
```bash
python payment_stream_iceberg.py
```

### Querying Iceberg Data
```bash
# Run example queries on the Iceberg table
python query_iceberg.py
```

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

### Parquet Version
- Location: `./warehouse/payment_db.db/payments/`
- Format: Parquet
- Partitioning: By date (YYYY-MM-DD)

### Iceberg Version
- Location: `./iceberg_warehouse/local/payments/`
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

- Python 3.x
- PySpark 3.5.0
- Faker
- pyiceberg[hive] (for Iceberg support)
- Iceberg Spark Runtime 3.5_2.12 JAR (for Iceberg support)
