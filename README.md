# Reddit Lakehouse Data Pipeline

A production-grade data engineering project implementing a **Medallion Architecture** (Bronze, Silver, Gold) using Apache Airflow, Apache Spark, Delta Lake, and MinIO.

## 🏗️ Architecture

### Tech Stack
- **Orchestration**: Apache Airflow 2.9.1
- **Processing**: Apache Spark 3.5.0 with Delta Lake 3.2.0
- **Storage**: MinIO (S3-compatible object storage)
- **Database**: PostgreSQL (Airflow metadata)
- **Infrastructure**: Docker & Docker Compose

### Medallion Architecture

```
Reddit API
    ↓
┌─────────────────────────────────────┐
│  Bronze Layer (Raw JSON)            │  ← Raw data ingestion
│  s3://reddit-pipeline/bronze/       │
└─────────────────────────────────────┘
    ↓
┌─────────────────────────────────────┐
│  Silver Layer (Delta Lake)          │  ← Cleaned, validated
│  s3://reddit-pipeline/silver/posts/ │
└─────────────────────────────────────┘
    ↓
┌─────────────────────────────────────┐
│  Gold Layer (Delta Lake)            │  ← Aggregated metrics
│  s3://reddit-pipeline/gold/metrics/ │
└─────────────────────────────────────┘
```

1. **Bronze**: Raw JSON data from Reddit API
2. **Silver**: Cleaned, deduplicated Parquet files (Delta format)
3. **Gold**: Aggregated metrics for analytics

## 📁 Project Structure

```
lakehouse-pipeline/
├── airflow/
│   ├── dags/
│   │   ├── reddit_pipeline.py      # Main DAG orchestration
│   │   ├── extract_reddit.py       # Bronze: Reddit API extraction
│   │   ├── silver_transform.py     # Silver: Data cleaning
│   │   └── gold_aggregate.py       # Gold: Aggregations
│   ├── logs/                        # Execution logs (gitignored)
│   └── config/                      # Airflow configurations
├── docker-compose.yml               # Multi-container orchestration
├── Dockerfile.airflow               # Custom Airflow + Spark image
├── requirements.txt                 # Python dependencies
├── sample_reddit_data.json          # Sample data for testing
├── .env.template                    # Environment variables template
└── README.md
```

## 🚀 Quick Start

### Prerequisites
- Docker Desktop installed and running
- 8GB+ RAM recommended

### 1. Setup

```bash
# Clone repository
git clone <your-repo-url>
cd lakehouse-pipeline

# Copy environment template
cp .env.template .env
```

### 2. Start Services

```bash
# Build and start all containers
docker-compose up -d

# Check status (wait for all containers to be healthy)
docker ps
```

### 3. Access Services

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow UI | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |

### 4. Run Pipeline

**Option A - Airflow UI:**
1. Go to http://localhost:8080
2. Find `reddit_pipeline` DAG
3. Toggle ON and trigger

**Option B - Command Line:**
```bash
docker exec airflow-scheduler airflow dags test reddit_pipeline $(date +%Y-%m-%d)
```

### 5. View Results

Open MinIO Console (http://localhost:9001) → `reddit-pipeline` bucket:
- `bronze/YYYY-MM-DD/posts.json`
- `silver/posts/` (Parquet + Delta logs)
- `gold/daily_metrics/` (Parquet + Delta logs)

## 📊 Pipeline Details

### DAG Configuration
- **Schedule**: Daily at midnight UTC (`@daily`)
- **Tasks**: 
  1. `extract_reddit` → Fetch from Reddit API
  2. `silver_transform` → Clean and validate
  3. `gold_aggregate` → Calculate metrics

### Transformations

**Silver Layer:**
- Remove duplicate posts (by `post_id`)
- Filter null titles
- Convert Unix timestamps to datetime
- Type casting (score, num_comments → int)
- Add `ingestion_date` column

**Gold Layer:**
- Group by `ingestion_date` + `subreddit`
- Calculate:
  - `avg_score`, `avg_comments`, `avg_upvote_ratio`
  - `total_posts`, `total_comments`
  - `max_score`, `min_score`

## 🛠️ Development

### Modifying DAGs
1. Edit files in `airflow/dags/`
2. Airflow auto-detects changes (no restart needed)
3. Check UI for parsing errors

### Adding Dependencies
```bash
# Edit requirements.txt
echo "pandas==2.0.0" >> requirements.txt

# Rebuild containers
docker-compose build
docker-compose up -d
```

### Debugging
```bash
# View logs
docker-compose logs -f airflow-scheduler

# Enter container
docker exec -it airflow-scheduler bash

# Test imports
docker exec airflow-scheduler python -c "import pyspark; print(pyspark.__version__)"
```

## 🛑 Stopping Services

```bash
# Stop containers (keeps data)
docker-compose stop

# Stop and remove containers (keeps volumes)
docker-compose down

# Remove everything including data
docker-compose down -v
```

## 🔧 Troubleshooting

### Scheduler not starting
```bash
docker-compose logs airflow-scheduler
docker-compose restart airflow-scheduler
```

### MinIO connection errors
```bash
docker ps | grep minio
docker-compose logs minio
```

### Spark/Delta Lake errors
```bash
# Verify pre-downloaded JARs
docker exec airflow-scheduler ls -lh /home/airflow/.ivy2/jars/
```

## 🔑 Reddit API Setup (Optional)

For production use with real Reddit data:

1. Go to https://www.reddit.com/prefs/apps
2. Create app (type: Script)
3. Copy credentials to `.env`:
   ```bash
   REDDIT_CLIENT_ID=your_id
   REDDIT_CLIENT_SECRET=your_secret
   REDDIT_USERNAME=your_username
   REDDIT_PASSWORD=your_password
   ```

## 📈 Performance

- Bronze ingestion: ~1-2s (100 posts)
- Silver transformation: ~10-15s
- Gold aggregation: ~5-10s
- **Total pipeline**: ~30-40s end-to-end

## 🎯 Future Enhancements

- [ ] Data quality checks (Great Expectations)
- [ ] Incremental processing (CDC)
- [ ] Add Superset for visualization
- [ ] Unit tests for transformations
- [ ] CI/CD pipeline
- [ ] Email/Slack alerts
- [ ] Data lineage tracking

## 📝 License

MIT License

---

**Built with ❤️ using Apache Airflow, Spark, and Delta Lake**
