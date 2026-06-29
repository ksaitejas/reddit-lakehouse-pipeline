# 🐳 Airflow on Docker - Complete Setup Guide

## Overview

Your entire pipeline now runs in Docker containers:
- **MinIO**: Local S3 storage (ports 9000, 9001)
- **PostgreSQL**: Airflow metadata database  
- **Airflow Webserver**: UI (port 8080)
- **Airflow Scheduler**: DAG orchestration

---

## 📋 Prerequisites

1. ✅ **Docker Desktop** installed and running
2. ✅ **Docker Compose** available (comes with Docker Desktop)
3. ⚠️ **Reddit API credentials** (you still need to add these to `.env`)

---

## 🚀 Quick Start

### Step 1: Update `.env` with Reddit Credentials

```env
# Reddit API Credentials
REDDIT_CLIENT_ID=your_actual_client_id
REDDIT_CLIENT_SECRET=your_actual_secret
REDDIT_USER_AGENT=reddit-pipeline-local
REDDIT_USERNAME=SheddyYoureCoreFl4
REDDIT_PASSWORD=your_password

# MinIO (already configured)
MINIO_ENDPOINT=http://minio:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_BUCKET=reddit-pipeline
```

### Step 2: Create Required Folders

```bash
# Windows CMD
mkdir airflow\logs
mkdir airflow\plugins
mkdir airflow\config
mkdir minio-data

# Windows PowerShell
New-Item -ItemType Directory -Force -Path airflow\logs
New-Item -ItemType Directory -Force -Path airflow\plugins
New-Item -ItemType Directory -Force -Path airflow\config
New-Item -ItemType Directory -Force -Path minio-data
```

### Step 3: Set Airflow UID (Windows)

```bash
# Windows CMD
echo AIRFLOW_UID=50000 >> .env

# Windows PowerShell
Add-Content .env "AIRFLOW_UID=50000"
```

### Step 4: Start Everything

```bash
docker-compose up -d
```

This will:
1. Download Docker images (~2GB first time)
2. Start PostgreSQL database
3. Start MinIO storage
4. Initialize Airflow (install packages, create DB, create admin user)
5. Start Airflow webserver and scheduler

**⏱️ First run takes 5-10 minutes** (image downloads + initialization)

---

## 🔍 Verify Services Are Running

```bash
# Check all containers
docker-compose ps

# Should show:
# - postgres-airflow         (healthy)
# - minio-reddit-pipeline    (healthy)
# - airflow-webserver        (healthy)
# - airflow-scheduler        (healthy)
# - airflow-init             (exited - this is normal)
```

---

## 🌐 Access Your Services

### MinIO Console
- **URL**: http://localhost:9001
- **Username**: `minioadmin`
- **Password**: `minioadmin`
- **Action**: Create bucket named `reddit-pipeline`

### Airflow UI
- **URL**: http://localhost:8080
- **Username**: `admin`
- **Password**: `admin`
- **Action**: Enable `reddit_pipeline` DAG (toggle switch)

---

## 📂 Project Structure in Docker

```
Host Machine                    →    Docker Containers
──────────────────────────────────────────────────────────
./airflow/dags/                 →    /opt/airflow/dags/
├── reddit_pipeline.py          →    (mounted, live updates)
├── extract_reddit.py
├── silver_transform.py
└── gold_aggregate.py

./airflow/logs/                 →    /opt/airflow/logs/
                                     (DAG execution logs)

./minio-data/                   →    /data (inside MinIO)
                                     (your bronze/silver/gold data)
```

**Important**: Changes you make to DAG files on your Windows machine are instantly visible in Airflow (volume mount).

---

## 🎯 How the Pipeline Works

### 1. Airflow Scheduler
- Monitors `airflow/dags/reddit_pipeline.py`
- Runs daily at midnight (or manually triggered)
- Executes 3 tasks in order: extract → silver → gold

### 2. Extract Task (Bronze Layer)
- Uses PRAW to fetch Reddit posts
- Saves raw JSON to MinIO: `bronze/YYYY-MM-DD/posts.json`

### 3. Silver Task (Transformation)
- PySpark reads bronze JSON from MinIO
- Cleans data (deduplicates, converts types)
- Writes Delta table to MinIO: `silver/posts/`

### 4. Gold Task (Aggregation)
- PySpark reads silver Delta table
- Aggregates metrics (avg score, counts, etc.)
- Writes Delta table to MinIO: `gold/daily_metrics/`

---

## 🔧 Useful Commands

### Start All Services
```bash
docker-compose up -d
```

### Stop All Services
```bash
docker-compose down
```

### Stop and Remove Data (DESTRUCTIVE)
```bash
docker-compose down -v
```

### View Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f airflow-webserver
docker-compose logs -f airflow-scheduler
docker-compose logs -f minio

# Last 100 lines
docker-compose logs --tail=100 airflow-scheduler
```

### Restart a Service
```bash
docker-compose restart airflow-webserver
docker-compose restart airflow-scheduler
```

### Check Service Health
```bash
docker-compose ps
```

### Execute Command in Container
```bash
# Access Airflow CLI
docker-compose exec airflow-webserver airflow dags list

# Access Python shell
docker-compose exec airflow-scheduler python

# Access bash shell
docker-compose exec airflow-webserver bash
```

---

## 🐛 Troubleshooting

### Issue: "Permission Denied" on airflow/logs

**Windows Solution**:
```bash
# The AIRFLOW_UID in .env handles this automatically
# If still issues, ensure folders exist:
mkdir airflow\logs airflow\plugins airflow\config
```

### Issue: DAG Not Showing in UI

**Fixes**:
1. Check DAG file for syntax errors:
   ```bash
   docker-compose exec airflow-scheduler python /opt/airflow/dags/reddit_pipeline.py
   ```

2. Check scheduler logs:
   ```bash
   docker-compose logs airflow-scheduler | findstr ERROR
   ```

3. Refresh DAGs manually:
   ```bash
   docker-compose exec airflow-scheduler airflow dags list
   ```

### Issue: MinIO Connection Failed

**Fixes**:
1. Check MinIO is running:
   ```bash
   docker-compose ps minio
   ```

2. Verify bucket exists:
   - Open http://localhost:9001
   - Login: minioadmin/minioadmin
   - Create bucket: `reddit-pipeline`

3. Test connection from Airflow:
   ```bash
   docker-compose exec airflow-scheduler python -c "import boto3; s3=boto3.client('s3', endpoint_url='http://minio:9000', aws_access_key_id='minioadmin', aws_secret_access_key='minioadmin'); print(s3.list_buckets())"
   ```

### Issue: Reddit API Credentials Not Working

**Check**:
1. Credentials are in `.env` file
2. `.env` is in same folder as `docker-compose.yml`
3. Restart Airflow after updating:
   ```bash
   docker-compose restart airflow-webserver airflow-scheduler
   ```

### Issue: PySpark/Delta Lake Packages Missing

**Fix**: Airflow-init container installs packages automatically. If missing:
```bash
# Reinstall packages
docker-compose exec airflow-scheduler pip install praw delta-spark python-dotenv
```

### Issue: Airflow Init Failed

**Fix**:
```bash
# Check init logs
docker-compose logs airflow-init

# Manually run init again
docker-compose up airflow-init
```

---

## 📊 Monitoring Your Pipeline

### 1. Airflow UI (http://localhost:8080)
- **DAGs**: View all pipelines
- **Graph View**: See task dependencies (extract → silver → gold)
- **Task Logs**: Debug failures
- **Gantt Chart**: See task timing
- **Calendar View**: See historical runs

### 2. MinIO Console (http://localhost:9001)
- **Buckets**: View reddit-pipeline bucket
- **Browse**: See bronze/, silver/, gold/ folders
- **Download**: Download JSON/Parquet files

### 3. Docker Logs
```bash
# Real-time monitoring
docker-compose logs -f airflow-scheduler

# Check for errors
docker-compose logs | findstr -i error
```

---

## 🧪 Testing the Pipeline

### Manual DAG Trigger

1. Open Airflow UI: http://localhost:8080
2. Find `reddit_pipeline` DAG
3. Click play button (▶️) on the right
4. Click "Trigger DAG"
5. Watch tasks execute: extract → silver → gold
6. Check MinIO for data in bronze/, silver/, gold/

### Check Task Output

```bash
# View extract task logs
docker-compose exec airflow-scheduler airflow tasks test reddit_pipeline extract_reddit 2024-01-15

# View silver task logs  
docker-compose exec airflow-scheduler airflow tasks test reddit_pipeline silver_transform 2024-01-15

# View gold task logs
docker-compose exec airflow-scheduler airflow tasks test reddit_pipeline gold_aggregate 2024-01-15
```

---

## 🔄 Updating DAG Code

**No restart needed!** Just edit files locally:

1. Edit `airflow/dags/reddit_pipeline.py` on Windows
2. Save file
3. Wait 30 seconds (Airflow scans every 30s)
4. Refresh Airflow UI
5. Changes appear automatically!

---

## 🛑 Shutting Down

### Stop Containers (Keep Data)
```bash
docker-compose stop
```

### Stop and Remove Containers (Keep Data)
```bash
docker-compose down
```

### Remove Everything (Including Data)
```bash
docker-compose down -v
rm -rf airflow/logs/*
rm -rf minio-data/*
```

---

## 📦 What Gets Installed in airflow-init

The init container automatically installs:
- ✅ **praw** (7.7.1) - Reddit API client
- ✅ **delta-spark** (3.2.0) - Delta Lake for PySpark
- ✅ **python-dotenv** (1.0.0) - Environment variable management

Base Airflow image already includes:
- ✅ **PySpark** (3.5.0)
- ✅ **boto3** (AWS/MinIO client)
- ✅ **pandas**, **numpy**, **pyarrow**
- ✅ **SQLAlchemy**, **psycopg2**

---

## 🎓 Architecture Summary

```
┌─────────────────────────────────────────────────────────┐
│  Host Machine (Windows)                                 │
│  ┌────────────────────────────────────────────────┐    │
│  │  Docker Compose Network                        │    │
│  │                                                 │    │
│  │  ┌──────────────┐      ┌──────────────┐       │    │
│  │  │  PostgreSQL  │◄─────┤   Airflow    │       │    │
│  │  │   (Metadata) │      │  Scheduler   │       │    │
│  │  └──────────────┘      └───────┬──────┘       │    │
│  │                                 │              │    │
│  │                                 ▼              │    │
│  │                     ┌──────────────────┐       │    │
│  │                     │  DAG:            │       │    │
│  │                     │  Extract → Silver│       │    │
│  │                     │  → Gold          │       │    │
│  │                     └────────┬─────────┘       │    │
│  │                              │                 │    │
│  │                              ▼                 │    │
│  │  ┌──────────────┐    ┌──────────────┐        │    │
│  │  │   MinIO      │◄───┤  Airflow     │        │    │
│  │  │  (S3 Storage)│    │  Webserver   │        │    │
│  │  │  :9001       │    │  :8080       │        │    │
│  │  └──────────────┘    └──────────────┘        │    │
│  │         ▲                                     │    │
│  │         │                                     │    │
│  │  Bronze/Silver/Gold                          │    │
│  │  (Delta Lake Tables)                         │    │
│  └────────────────────────────────────────────────┘   │
│                                                        │
│  ./airflow/dags/  ◄──── Edit here (live updates)     │
└─────────────────────────────────────────────────────────┘
```

---

## ✅ Next Steps

1. ✅ Update `.env` with Reddit credentials
2. ✅ Create required folders
3. ✅ Run `docker-compose up -d`
4. ✅ Create MinIO bucket at http://localhost:9001
5. ✅ Access Airflow at http://localhost:8080
6. ✅ Enable `reddit_pipeline` DAG
7. ✅ Trigger DAG manually to test
8. ✅ Check MinIO for data in bronze/silver/gold/

---

**You're ready to run a production-grade data pipeline!** 🚀
