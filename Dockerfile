# Use a Python base image with Java
FROM eclipse-temurin:17-jdk-jammy

# Install Python and pip
RUN apt-get update && \
    apt-get install -y python3 python3-pip python3-venv wget && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy requirements and install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Create lib directory and download required JARs for Iceberg and S3 support
RUN mkdir -p lib
RUN wget -O lib/iceberg-spark-runtime-3.5_2.12-1.4.2.jar https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.4.2/iceberg-spark-runtime-3.5_2.12-1.4.2.jar
RUN wget -O lib/hadoop-aws-3.3.4.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
RUN wget -O lib/aws-java-sdk-bundle-1.12.262.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# Copy the Python scripts
COPY payment_stream_iceberg.py .
COPY iceberg_config.py .

# Set environment variables
ENV PYSPARK_PYTHON=/usr/bin/python3
ENV PYSPARK_DRIVER_PYTHON=/usr/bin/python3

# Command to run the script
CMD ["python3", "payment_stream_iceberg.py"]