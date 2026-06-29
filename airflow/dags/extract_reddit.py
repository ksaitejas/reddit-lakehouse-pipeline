"""
Reddit Data Extraction
Fetches top posts from r/dataengineering using PRAW and saves raw JSON to MinIO bronze layer
"""

import os
import json
import praw
import boto3
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv()


def extract_reddit(execution_date: str, **kwargs):
    """
    Extract top 100 posts from r/dataengineering and save to MinIO bronze layer
    
    Args:
        execution_date: Airflow execution date in YYYY-MM-DD format
    """
    print(f"Starting Reddit extraction for date: {execution_date}")
    
    # Initialize Reddit API client
    reddit = praw.Reddit(
        client_id=os.getenv('REDDIT_CLIENT_ID'),
        client_secret=os.getenv('REDDIT_CLIENT_SECRET'),
        user_agent=os.getenv('REDDIT_USER_AGENT'),
        username=os.getenv('REDDIT_USERNAME'),
        password=os.getenv('REDDIT_PASSWORD')
    )
    
    # Fetch top 100 posts from r/dataengineering
    subreddit = reddit.subreddit('dataengineering')
    posts = []
    
    print("Fetching posts from r/dataengineering...")
    for post in subreddit.hot(limit=100):
        post_data = {
            'post_id': post.id,
            'title': post.title,
            'score': post.score,
            'upvote_ratio': post.upvote_ratio,
            'num_comments': post.num_comments,
            'created_utc': post.created_utc,
            'author': str(post.author),
            'url': post.url,
            'selftext': post.selftext,
            'subreddit': str(post.subreddit),
            'extracted_at': datetime.utcnow().isoformat()
        }
        posts.append(post_data)
    
    print(f"Extracted {len(posts)} posts")
    
    # Convert to JSON
    json_data = json.dumps(posts, indent=2)
    
    # Upload to MinIO bronze layer
    s3_client = boto3.client(
        's3',
        endpoint_url=os.getenv('MINIO_ENDPOINT'),
        aws_access_key_id=os.getenv('MINIO_ACCESS_KEY'),
        aws_secret_access_key=os.getenv('MINIO_SECRET_KEY')
    )
    
    bucket = os.getenv('MINIO_BUCKET')
    bronze_key = f"bronze/{execution_date}/posts.json"
    
    # Ensure bucket exists
    try:
        s3_client.head_bucket(Bucket=bucket)
        print(f"Bucket '{bucket}' exists")
    except:
        print(f"Creating bucket '{bucket}'...")
        s3_client.create_bucket(Bucket=bucket)
    
    # Upload file
    print(f"Uploading to MinIO: s3://{bucket}/{bronze_key}")
    s3_client.put_object(
        Bucket=bucket,
        Key=bronze_key,
        Body=json_data.encode('utf-8'),
        ContentType='application/json'
    )
    
    print(f"✓ Successfully uploaded {len(posts)} posts to bronze layer")
    
    # Return S3 path for downstream tasks (XCom)
    return bronze_key


if __name__ == "__main__":
    # For local testing
    load_dotenv()
    result = extract_reddit(execution_date=datetime.now().strftime('%Y-%m-%d'))
    print(f"Result: {result}")
