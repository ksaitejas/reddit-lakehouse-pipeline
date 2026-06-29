"""
Silver Layer Transformation
Reads raw JSON from bronze, cleans data, and writes Delta table to silver layer using PySpark
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_unixtime, col, to_date, lit
from dotenv import load_dotenv

# Load environment variables
load_dotenv()


def create_spark_session():
    """
    Create a Spark session configured for Delta Lake and MinIO (S3A)
    Uses pre-downloaded JARs from /home/airflow/.ivy2/jars
    """
    # Define JAR paths (pre-downloaded in Docker image)
    jar_dir = "/home/airflow/.ivy2/jars"
    jars = [
        f"{jar_dir}/delta-spark_2.12-3.2.0.jar",
        f"{jar_dir}/delta-storage-3.2.0.jar",
        f"{jar_dir}/antlr4-runtime-4.9.3.jar",
        f"{jar_dir}/hadoop-aws-3.3.4.jar",
        f"{jar_dir}/aws-java-sdk-bundle-1.12.367.jar",
        f"{jar_dir}/wildfly-openssl-1.0.7.Final.jar"
    ]
    
    return SparkSession.builder \
        .appName("RedditPipeline-Silver") \
        .config("spark.jars", ",".join(jars)) \
        .config("spark.sql.extensions", 
                "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", 
                "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv('MINIO_ENDPOINT')) \
        .config("spark.hadoop.fs.s3a.access.key", os.getenv('MINIO_ACCESS_KEY')) \
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv('MINIO_SECRET_KEY')) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .master("local[*]") \
        .getOrCreate()


def run_silver(execution_date: str, **kwargs):
    """
    Transform bronze JSON data to cleaned Delta table in silver layer
    
    Args:
        execution_date: Airflow execution date in YYYY-MM-DD format
    """
    print(f"Starting silver transformation for date: {execution_date}")
    
    spark = create_spark_session()
    
    # Set log level to reduce noise
    spark.sparkContext.setLogLevel("WARN")
    
    bucket = os.getenv('MINIO_BUCKET')
    bronze_path = f"s3a://{bucket}/bronze/{execution_date}/*.json"
    silver_path = f"s3a://{bucket}/silver/posts/"
    
    print(f"Reading from bronze: {bronze_path}")
    
    # Read raw JSON from bronze layer
    df_bronze = spark.read.json(bronze_path)
    
    print(f"Bronze records read: {df_bronze.count()}")
    
    # Silver transformations
    df_silver = df_bronze \
        .dropDuplicates(["post_id"]) \
        .filter(col("title").isNotNull()) \
        .withColumn("created_dt", from_unixtime(col("created_utc"))) \
        .withColumn("score", col("score").cast("int")) \
        .withColumn("num_comments", col("num_comments").cast("int")) \
        .withColumn("ingestion_date", lit(execution_date).cast("date")) \
        .select(
            "post_id",
            "title",
            "score",
            "upvote_ratio",
            "num_comments",
            "created_utc",
            "created_dt",
            "author",
            "url",
            "selftext",
            "subreddit",
            "ingestion_date",
            "extracted_at"
        )
    
    print(f"Silver records after transformation: {df_silver.count()}")
    
    # Show sample
    print("Sample of transformed data:")
    df_silver.show(5, truncate=False)
    
    # Write as Delta table to silver layer
    print(f"Writing to silver: {silver_path}")
    df_silver.write \
        .format("delta") \
        .mode("append") \
        .save(silver_path)
    
    print("✓ Successfully wrote data to silver layer")
    
    spark.stop()


if __name__ == "__main__":
    # For local testing
    load_dotenv()
    from datetime import datetime
    run_silver(execution_date=datetime.now().strftime('%Y-%m-%d'))
