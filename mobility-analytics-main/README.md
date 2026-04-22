# 🚦Real-Time Urban Traffic Pipeline Processing and PowerBI Dashboard

> *A streaming data lakehouse that turns noisy vehicle telemetry into clean, analytics-ready intelligence — built with Kafka, Apache Spark, Delta Lake, and Hive.*


Let me tell you a story about a city that never sleeps.

Every second, thousands of vehicles move through its streets. Cars crawling through the CBD at rush hour. Vans speeding down airport expressways at 2 AM. Taxis caught in fog near the train station. Each one of these movements is a data point — and if you could capture all of them, clean them up, and make sense of them in real time, you'd hold a living map of the city's heartbeat.

That's exactly what this project does.

I started with a simple question: **What if I could build a system that watches traffic like a radar — constantly, reliably, and intelligently?**

The challenge is that real-world data is messy. Sensors glitch. Clocks drift. A vehicle might report a speed of `"FAST"` instead of a number. Timestamps sometimes arrive from the past — or bizarrely, from the future. JSON packets get corrupted mid-transmission. Any system that blindly trusts its inputs will eventually break, or worse, silently serve up garbage as truth.

So I designed this pipeline with **paranoia built in**.

Think of it like a water filtration system. The river (your raw traffic data) flows in full of silt, debris, and the occasional shopping trolley. The first filter (Bronze) catches everything — we don't throw anything away yet, because we want a full audit trail. The second filter (Silver) removes the junk — invalid speeds, duplicate readings, corrupted events — and enriches what's left with useful labels like *"Was this during rush hour?"* or *"Is this vehicle going dangerously fast?"* The final tank (Gold) delivers pure, crystal-clear water — structured dimension and fact tables that a BI dashboard can drink straight from.

This layered approach is called a **Medallion Architecture**, and it's one of the most battle-tested patterns in modern data engineering. I implemented it here from scratch, end to end, using entirely open-source tools — the same ones powering data platforms at companies like Uber, LinkedIn, and Airbnb.

The producer intentionally sends dirty data 30% of the time — not because I like chaos, but because that's what production traffic actually looks like. By testing the pipeline against its own adversary, I made sure it's hardened against the real world.

The result? A fully containerised, always-on streaming system that you can spin up with a single command and watch process live vehicle events in real time.

---

## 🏗️ Architecture Snapshot

```
 ┌─────────────────────────────────────────────────────────────────────────┐
 │                     MOBILITY ANALYTICS PIPELINE                         │
 └─────────────────────────────────────────────────────────────────────────┘

  🚗 Traffic Producer
     └─ Simulates vehicle events (70% clean / 30% intentionally dirty)
        │
        ▼
  📨 Apache Kafka  (traffic-topic · 3 partitions · KRaft mode)
     └─ Decouples producers from consumers; buffers the stream
        │
        ▼
  🪙 BRONZE LAYER  (Spark Structured Streaming → Delta Lake)
     └─ Raw ingestion zone. Everything lands here. Nothing is dropped.
        Flexible schema tolerates malformed payloads.
        │
        ▼ (filter & enrich)
  🔬 SILVER LAYER  (Spark Structured Streaming → Delta Lake)
     └─ Data quality flags, type casting, business validation,
        watermarking for late events, deduplication,
        peak-hour flags, speed band classification.
        │
        ▼ (model & serve)
  🏆 GOLD LAYER  (Spark Structured Streaming → Delta Lake)
     ├─ fact_traffic   — core measurements (speed, congestion, weather…)
     ├─ dim_zone       — city zone classifications & traffic risk
     └─ dim_road       — road types & speed limits
        │
        ▼
  📊 HIVE METASTORE + THRIFT SERVER
     └─ BI views with clean type casting.
        Connect Power BI, Tableau, or DBeaver via JDBC.
```

---

## 🔄 Execution Flowchart

```mermaid
flowchart TD
    A([🚗 Start Producer]) --> B[Generate vehicle event]
    B --> C{70% clean?}
    C -->|Yes| D[✅ Valid event\nspeed, zone, road, weather, timestamp]
    C -->|No| E[💀 Dirty event\nnull speed · wrong type · corrupt JSON\nnegative value · future timestamp · duplicate]
    D --> F[📨 Kafka: traffic-topic]
    E --> F
    F --> G[🪙 Bronze Job\nSpark Structured Streaming]
    G --> H[(Delta: traffic_bronze\nEverything stored raw)]
    H --> I[🔬 Silver Job\nSpark Structured Streaming]
    I --> J{DQ Flag?}
    J -->|MISSING_VEHICLE| K[🚫 Dropped]
    J -->|CORRUPT_JSON| K
    J -->|speed out of 0–160 range| K
    J -->|future timestamp| K
    J -->|OK| L[✅ Valid record]
    L --> M[Watermark 15 min\nDedup on vehicle_id + event_ts]
    M --> N[Enrich: peak_flag · speed_band · hour]
    N --> O[(Delta: traffic_silver\nClean & enriched)]
    O --> P[🏆 Gold Job\nSpark Structured Streaming]
    P --> Q[(fact_traffic)]
    P --> R[(dim_zone)]
    P --> S[(dim_road)]
    Q --> T[📊 Hive Views + Thrift Server]
    R --> T
    S --> T
    T --> U([📈 BI Dashboard / SQL Client])

    style A fill:#f59e0b,color:#000
    style F fill:#f59e0b,color:#000
    style H fill:#cd7f32,color:#fff
    style O fill:#64748b,color:#fff
    style Q fill:#eab308,color:#000
    style R fill:#eab308,color:#000
    style S fill:#eab308,color:#000
    style T fill:#22c55e,color:#000
    style K fill:#ef4444,color:#fff
```

---

## 📂 Project Structure

```
mobility-analytics-main/
│
├── docker-compose.yml              # Full infrastructure — spin up with one command
├── commands.txt                    # Step-by-step operational runbook
├── SQL.txt                         # Hive DB, tables & BI views setup
│
├── hive-conf/
│   └── hive-site.xml               # Hive Metastore → PostgreSQL connection config
│
├── producer/
│   └── traffic_dirty_producer.py   # Kafka event producer (clean + dirty mix)
│
└── apps/
    ├── traffic_bronze.py           # Bronze layer — raw Kafka ingestion
    ├── traffic_silver.py           # Silver layer — DQ, validation, enrichment
    └── traffic_gold.py             # Gold layer — fact & dimension tables
```

---

## ⚙️ Tech Stack

| Component | Technology | Purpose |
|---|---|---|
| **Streaming Broker** | Apache Kafka (KRaft) | Event transport & buffering |
| **Processing Engine** | Apache Spark 3.5.1 | Structured Streaming jobs |
| **Storage Format** | Delta Lake 3.2.0 | ACID-compliant lakehouse tables |
| **Schema Registry** | Apache Hive 3.1.3 | Centralised table metadata |
| **Metastore DB** | PostgreSQL 13 | Hive Metastore backend |
| **Containerisation** | Docker Compose | One-command environment |
| **BI Access** | Thrift Server (port 10000) | JDBC/ODBC for dashboards |
| **Monitoring** | Kafka UI (port 8090) | Topic & consumer inspection |

---

## 🚀 How to Run It

### Prerequisites

Make sure you have these installed on your machine:

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Compose V2)
- Python 3.8+ (for the producer only)
- At least **6 GB RAM** allocated to Docker

---

### Step 1 — Clone & Start the Infrastructure

```bash
git clone https://github.com/YOUR_USERNAME/mobility-analytics.git
cd mobility-analytics

# Spin up all services (Kafka, Spark, Hive, PostgreSQL, Kafka UI)
docker compose up -d
```

Wait about 30–60 seconds for all containers to be healthy.

---

### Step 2 — Create the Kafka Topic

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --create \
  --topic traffic-topic \
  --bootstrap-server kafka:9092 \
  --partitions 3 \
  --replication-factor 1
```

---

### Step 3 — Install Producer Dependencies & Start the Producer

In a **new terminal**, run the producer locally (it connects to Kafka on `localhost:29092`):

```bash
pip install kafka-python faker pytz

python producer/traffic_dirty_producer.py
```

You'll see events scrolling in real time — a mix of clean records and intentionally broken ones. Leave this running.

---

### Step 4 — Run the Bronze Spark Job

In a **new terminal**:

```bash
docker exec -it spark-worker /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/spark-apps/traffic_bronze.py
```

This job reads from Kafka and writes raw data to the Bronze Delta table. Let it run — it's a streaming job.

---

### Step 5 — Run the Silver Spark Job

In a **new terminal**:

```bash
docker exec -it spark-worker /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/spark-apps/traffic_silver.py
```

This reads from Bronze, validates, deduplicates, and enriches records before writing to Silver.

---

### Step 6 — Run the Gold Spark Job

In a **new terminal**:

```bash
docker exec -it spark-worker /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/spark-apps/traffic_gold.py
```

This builds the `fact_traffic`, `dim_zone`, and `dim_road` Delta tables from the clean Silver data.

---

### Step 7 — Set Up the Hive Database & BI Views

```bash
# Enter the Spark Worker container
docker exec -it spark-worker bash

# Download Delta JARs for Thrift Server
cd /opt/spark/jars
wget https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar
wget https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar

# Launch Spark SQL (connected to Hive Metastore)
/opt/spark/bin/spark-sql \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  --conf spark.jars.ivy=/tmp/.ivy \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.sql.catalogImplementation=hive \
  --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore:9083 \
  --conf spark.sql.warehouse.dir=/tmp/spark-warehouse
```

Then paste in the contents of `SQL.txt` to create the `mobility` database, tables, and BI views.

---

### Step 8 — Start the Thrift Server (for BI Tools)

```bash
/opt/spark/sbin/start-thriftserver.sh \
  --master spark://spark-master:7077 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.sql.catalogImplementation=hive \
  --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore:9083 \
  --conf spark.sql.warehouse.dir=/opt/spark/warehouse
```

Connect your BI tool (Power BI, Tableau, DBeaver) to `localhost:10000` using the Hive JDBC driver.

---

### Step 9 — Verify Data (Quick Sanity Check)

```sql
-- Inside Spark SQL or any JDBC client connected to localhost:10000

USE mobility;

SELECT COUNT(*) FROM fact_traffic;
SELECT * FROM dim_road;
SELECT * FROM dim_zone;

-- Peak hour traffic summary
SELECT peak_flag, speed_band, COUNT(*) as events, AVG(speed) as avg_speed
FROM bi_fact_traffic
GROUP BY peak_flag, speed_band
ORDER BY peak_flag, speed_band;
```

---

## 🛑 Tear Down

```bash
# Stop all containers and remove volumes
docker compose down -v
```

---

## 📊 Data Quality Rules (Silver Layer)

| Rule | Condition | Action |
|---|---|---|
| Missing vehicle | `vehicle_id IS NULL` | DQ flag → dropped |
| Missing timestamp | `event_time IS NULL` | DQ flag → dropped |
| Corrupt payload | JSON contains `"CORRUPTED"` | DQ flag → dropped |
| Invalid speed | Speed < 0 or > 160 km/h | Filtered out |
| Future timestamp | Event time > now + 10 min | Filtered out |
| Late arrival | Event time > 15 min late | Handled by watermark |
| Duplicate reading | Same `vehicle_id` + `event_ts` | Deduplicated |

---

## 🗂️ Gold Layer Schema

### `fact_traffic`
| Column | Type | Description |
|---|---|---|
| vehicle_id | STRING | Unique vehicle identifier |
| road_id | STRING | Road segment (R100–R400) |
| city_zone | STRING | Geographic zone |
| speed_int | DOUBLE | Vehicle speed in km/h |
| congestion_level | INT | Traffic congestion (1–5) |
| event_ts | TIMESTAMP | Event timestamp (UTC) |
| peak_flag | STRING | 1 = rush hour, 0 = off-peak |
| speed_band | STRING | LOW / MEDIUM / HIGH |
| weather | STRING | CLEAR / RAIN / FOG / STORM |
| date | DATE | Derived event date |
| hour | INT | Hour of day (0–23) |

### `dim_zone`
| Column | Type | Description |
|---|---|---|
| city_zone | STRING | Zone name |
| zone_type | STRING | Commercial / IT HUB / Transit Hub / Residential |
| traffic_risk | STRING | HIGH / MEDIUM / LOW |

### `dim_road`
| Column | Type | Description |
|---|---|---|
| road_id | STRING | Road identifier |
| road_type | STRING | Highway / City Road |
| speed_limit | INT | Legal speed limit (km/h) |

---

## 💡 What I Learned Building This

- **Real data is always dirty.** Building the producer to deliberately break things forced me to design a pipeline that assumes failure, not success.
- **Watermarks are non-negotiable** in streaming. Without them, late events either cause unbounded state growth or get silently dropped.
- **Delta Lake checkpoints** are your best friend — they let you restart any streaming job exactly where it left off, without reprocessing or data loss.
- **The Medallion Architecture** is simple to explain but powerful in practice. Having a clear Bronze/Silver/Gold boundary makes debugging infinitely easier — you always know which layer introduced a problem.

---

## 🤝 Contributing

Pull requests are welcome. For major changes, please open an issue first to discuss what you'd like to change.

---

## 📜 License

MIT — use it, learn from it, build on it.

