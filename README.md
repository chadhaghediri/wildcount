# WildCount - Biodiversity Observations in Protected Areas

Lab 9 Spark Dashboard Project (Big Data and Cloud Computing).
Hadoop (HDFS, YARN) + Spark + Streamlit dashboard, with a MapReduce cross-check.

## Architecture

Generator, then HDFS raw zone, then Spark ELT (clean and rejects zones), then Spark KPIs (gold zone, Parquet), then the Streamlit dashboard.
HDFS zones under /wildcount: raw, clean, rejects, gold, keys, mr_out.

## Requirements

Docker Desktop (Docker Compose v2) with about 8 GB of RAM for Docker.
The GBIF download file (not committed, it is 145 MB) must be placed in the data folder.

## Run from scratch

### Step 1. Passwords

Copy .env.example to .env and set two passwords.

### Step 2. Start the platform

```
docker compose -f docker-compose.yml -f docker-compose.spark.yml up -d --build
```

### Step 3. Generate the data

Seed 42. Produces 1,025,100 lines: 1,020,000 fact rows plus 5,100 dirty rows.

```
docker exec driver python3 /jobs/generate_data.py
```

### Step 4. Load the raw data into HDFS

```
docker exec namenode hdfs dfs -mkdir -p /wildcount/raw/dims /wildcount/clean /wildcount/curated /wildcount/gold
docker exec namenode hdfs dfs -put -f /data/observations.csv /wildcount/raw/
docker exec namenode hdfs dfs -put -f /data/parks.csv /data/species.csv /data/observers.csv /data/iucn.csv /wildcount/raw/dims/
```

### Step 5. Run the Spark jobs

Run this command once for each job, in this order: elt, kpis, gold, keys (replace JOB).

```
docker exec driver /usr/local/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=driver --conf spark.hadoop.dfs.replication=2 --driver-memory 1g --executor-memory 1g --executor-cores 1 /jobs/JOB.py
```

### Step 6. MapReduce cross-check

```
docker exec namenode hadoop jar /opt/hadoop-3.2.1/share/hadoop/tools/lib/hadoop-streaming-3.2.1.jar -input /wildcount/keys -output /wildcount/mr_out -mapper cat -reducer "uniq -c"
```

### Step 7. Open the dashboard

http://localhost:8501
Users: analyst (Analytics page) and steward (Analytics and Governance pages). The passwords come from the .env file.

## Security

- Passwords are read from environment variables (.env, never committed).
- The Governance page is restricted to the governance role, and an access log is kept.
- Exact locations of threatened species never reach the gold zone: coordinates are rounded to 0.1 degree.
- Observer identity is not exposed: only the observer type is aggregated.

## Data

Observations derived from GBIF (Tunisia, 2015-2025), completed with generated rows.
Park coordinates are approximate.
GBIF DOI and download date: to be added.
Source: GBIF.org (3 December 2026) GBIF Occurrence Download https://doi.org/10.15468/dl.5e7hup
