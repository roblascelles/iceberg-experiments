# Payment Stream Demo

This project demonstrates streaming payment data generation using PySpark, writing to partitioned Parquet tables.

## Features

- Generates realistic payment data using Faker library
- Streams data at 10 records per second
- Partitions data by date
- Full payment schema with 20+ fields including:
  - Transaction details (ID, amount, currency)
  - Customer information
  - Merchant information
  - Payment method details
  - Risk scores and status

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

## Running the Demo

The script will:
- Generate 10 payment records per second
- Write them to a Parquet table partitioned by date
- Run for 30 seconds by default

To run the demo:
```bash
# Make sure you're in your virtual environment, then:
python payment_stream_parquet.py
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

The data is written to:
- Location: `./warehouse/payment_db.db/payments/`
- Format: Parquet
- Partitioning: By date (YYYY-MM-DD)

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

- PySpark 3.5.0
- Faker
- Python 3.x
