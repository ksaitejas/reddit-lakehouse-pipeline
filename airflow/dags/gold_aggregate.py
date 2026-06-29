"""
Gold Layer Aggregation
Reads silver Delta table, performs aggregations, and writes to gold layer using PySpark
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, max as spark_max, min as spark_min, sum as spark_sum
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
        .appName("RedditPipeline-Gold") \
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


def run_gold(execution_date: str, **kwargs):
    """
    Aggregate silver data and write metrics to gold layer
    
    Args:
        execution_date: Airflow execution date in YYYY-MM-DD format
    """
    print(f"Starting gold aggregation for date: {execution_date}")
    
    spark = create_spark_session()
    
    # Set log level to reduce noise
    spark.sparkContext.setLogLevel("WARN")
    
    bucket = os.getenv('MINIO_BUCKET')
    silver_path = f"s3a://{bucket}/silver/posts/"
    gold_path = f"s3a://{bucket}/gold/daily_metrics/"
    
    print(f"Reading from silver: {silver_path}")
    
    # Read silver Delta table
    df_silver = spark.read.format("delta").load(silver_path)
    
    print(f"Silver records read: {df_silver.count()}")
    
    # Daily aggregations
    df_gold = df_silver \
        .groupBy("ingestion_date", "subreddit") \
        .agg(
            avg("score").alias("avg_score"),
            avg("num_comments").alias("avg_comments"),
            count("post_id").alias("total_posts"),
            spark_max("score").alias("max_score"),
            spark_min("score").alias("min_score"),
            spark_sum("num_comments").alias("total_comments"),
            avg("upvote_ratio").alias("avg_upvote_ratio")
        ) \
        .orderBy("ingestion_date")
    
    print(f"Gold records after aggregation: {df_gold.count()}")
    
    # Show aggregated metrics
    print("Aggregated metrics:")
    df_gold.show(truncate=False)
    
    # Write to gold layer (overwrite mode to maintain one record per date)
    print(f"Writing to gold: {gold_path}")
    df_gold.write \
        .format("delta") \
        .mode("overwrite") \
        .save(gold_path)
    
    print("✓ Successfully wrote aggregated data to gold layer")
    
    spark.stop()


if __name__ == "__main__":
    # For local testing
    load_dotenv()
    from datetime import datetime
    run_gold(execution_date=datetime.now().strftime('%Y-%m-%d'))
