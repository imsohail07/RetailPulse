# RetailPulse DE Platform — Windows 11 Setup Guide
# Complete step-by-step installation and execution workflow

## SYSTEM REQUIREMENTS
- Windows 11 (64-bit)
- RAM: 16 GB minimum (32 GB recommended)
- Storage: 50 GB free SSD space
- CPU: 4+ cores
- Internet connection for downloads

---

## STEP 0: VERSION COMPATIBILITY MATRIX

| Component         | Version      | Notes                            |
|-------------------|--------------|----------------------------------|
| Python            | 3.11.x       | 3.12 not yet fully supported     |
| Java (JDK)        | 11.0.x       | Required by Spark                |
| Apache Spark      | 3.5.1        | With Hadoop 3                    |
| Delta Lake        | 3.1.0        | Matches Spark 3.5.x              |
| Kafka             | 3.7.x        | With Zookeeper or KRaft          |
| Airflow           | 2.9.1        | Python 3.11 compatible           |
| Streamlit         | 1.35.0       |                                  |
| VS Code           | Latest       |                                  |

---

## STEP 1: INSTALL JAVA 11

1. Download JDK 11 from:
   https://adoptium.net/temurin/releases/?version=11

2. Run installer → Install to: C:\Program Files\Eclipse Adoptium\jdk-11.0.23.9-hotspot

3. Set environment variables (Run as Administrator):
```
setx JAVA_HOME "C:\Program Files\Eclipse Adoptium\jdk-11.0.23.9-hotspot" /M
setx PATH "%PATH%;%JAVA_HOME%\bin" /M
```

4. Verify:
```
java -version
# Expected: openjdk version "11.0.23"
```

---

## STEP 2: INSTALL PYTHON 3.11

1. Download from: https://www.python.org/downloads/release/python-3119/
   Choose: Windows installer (64-bit)

2. During install:
   ✅ Check "Add Python 3.11 to PATH"
   ✅ Check "Install for all users"
   Click "Customize installation" → ✅ pip, ✅ py launcher

3. Verify:
```
python --version
# Expected: Python 3.11.x
pip --version
```

---

## STEP 3: INSTALL APACHE SPARK 3.5.1

1. Download Spark (with Hadoop 3.3):
   https://spark.apache.org/downloads.html
   Choose: Spark 3.5.1 + Pre-built for Apache Hadoop 3.3

2. Extract to: C:\spark
   Final path: C:\spark\bin\spark-submit.exe

3. Download winutils.exe for Hadoop:
   https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe
   Place at: C:\hadoop\bin\winutils.exe

4. Set environment variables:
```
setx SPARK_HOME "C:\spark" /M
setx HADOOP_HOME "C:\hadoop" /M
setx PYSPARK_PYTHON "python" /M
setx PATH "%PATH%;C:\spark\bin;C:\hadoop\bin" /M
```

5. Verify:
```
spark-shell --version
# Expected: Welcome to Spark version 3.5.1
```

---

## STEP 4: INSTALL APACHE KAFKA 3.7

1. Download from:
   https://kafka.apache.org/downloads
   Choose: kafka_2.13-3.7.0.tgz

2. Extract to: C:\kafka

3. Edit C:\kafka\config\server.properties:
```
log.dirs=C:/kafka-logs
zookeeper.connect=localhost:2181
listeners=PLAINTEXT://localhost:9092
advertised.listeners=PLAINTEXT://localhost:9092
```

4. Edit C:\kafka\config\zookeeper.properties:
```
dataDir=C:/zookeeper-data
clientPort=2181
```

5. Add to PATH:
```
setx PATH "%PATH%;C:\kafka\bin\windows" /M
```

---

## STEP 5: INSTALL AIRFLOW

> Run in PowerShell (NOT CMD) as Administrator

```powershell
# Install WSL2 for Airflow (recommended on Windows)
wsl --install -d Ubuntu-22.04
# Restart when prompted

# Inside WSL2 terminal:
sudo apt update && sudo apt install -y python3.11 python3-pip python3.11-venv

pip install "apache-airflow==2.9.1" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.1/constraints-3.11.txt"

airflow db init
airflow users create \
  --username admin --password admin \
  --firstname RetailPulse --lastname Admin \
  --role Admin --email admin@retailpulse.com
```

---

## STEP 6: PROJECT SETUP

Open PowerShell in the project folder:

```powershell
# Clone or extract project
cd C:\Projects
# Extract RetailPulse-DE.zip here

cd RetailPulse-DE

# Create virtual environment
python -m venv venv
.\venv\Scripts\Activate.ps1

# Install all dependencies
pip install --upgrade pip
pip install -r requirements.txt

# Set environment variables
$env:DELTA_BASE_PATH    = "C:\retailpulse\delta"
$env:CHECKPOINT_BASE    = "C:\retailpulse\checkpoints"
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
$env:METRICS_PATH       = "C:\retailpulse\metrics"
$env:FORECAST_OUTPUT_PATH = "C:\retailpulse\forecasts"

# Create data directories
New-Item -ItemType Directory -Force -Path "C:\retailpulse\delta"
New-Item -ItemType Directory -Force -Path "C:\retailpulse\checkpoints"
New-Item -ItemType Directory -Force -Path "C:\retailpulse\metrics"
New-Item -ItemType Directory -Force -Path "C:\retailpulse\forecasts"
New-Item -ItemType Directory -Force -Path "C:\retailpulse\logs"
```

---

## STEP 7: EXECUTION WORKFLOW (Windows)

Open **4 separate PowerShell windows** and run each:

### Window 1 — Start Kafka

```powershell
# Start Zookeeper
C:\kafka\bin\windows\zookeeper-server-start.bat C:\kafka\config\zookeeper.properties

# (In a new PowerShell tab)
# Start Kafka Broker
C:\kafka\bin\windows\kafka-server-start.bat C:\kafka\config\server.properties
```

### Window 2 — Create Topics & Start Producer

```powershell
cd C:\Projects\RetailPulse-DE
.\venv\Scripts\Activate.ps1

# Create Kafka topics
python kafka/configs/topic_setup.py

# Start POS event producer (generates live transactions)
python kafka/producers/retail_producer.py --interval 0.3

# Or dry-run (no Kafka needed):
python kafka/producers/retail_producer.py --dry-run --max-events 20
```

### Window 3 — Start Spark Streaming (Bronze Layer)

```powershell
cd C:\Projects\RetailPulse-DE
.\venv\Scripts\Activate.ps1

$env:DELTA_BASE_PATH = "C:\retailpulse\delta"
$env:CHECKPOINT_BASE = "C:\retailpulse\checkpoints"
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

spark-submit `
  --master local[*] `
  --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.1.0" `
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" `
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" `
  spark/streaming/bronze_streaming.py
```

### Window 4 — Run ETL Batch Jobs (after streaming has data)

```powershell
cd C:\Projects\RetailPulse-DE
.\venv\Scripts\Activate.ps1

# Wait 2-3 minutes for Bronze to accumulate data, then:

# Silver transformation
spark-submit `
  --master local[*] `
  --packages "io.delta:delta-spark_2.12:3.1.0" `
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" `
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" `
  spark/jobs/silver_transformation.py

# Gold layer
spark-submit `
  --master local[*] `
  --packages "io.delta:delta-spark_2.12:3.1.0" `
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" `
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" `
  spark/jobs/gold_layer.py

# Data Quality checks
python quality/data_quality.py

# Delta Optimization
spark-submit `
  --master local[*] `
  --packages "io.delta:delta-spark_2.12:3.1.0" `
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" `
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" `
  scripts/delta_optimize.py

# Warehouse (star schema)
spark-submit `
  --master local[*] `
  --packages "io.delta:delta-spark_2.12:3.1.0" `
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" `
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" `
  warehouse/star_schema.py
```

### Window 5 — Start API & Dashboard

```powershell
cd C:\Projects\RetailPulse-DE
.\venv\Scripts\Activate.ps1

# Terminal A: FastAPI
$env:DELTA_BASE_PATH = "C:\retailpulse\delta"
python api/main.py
# API available at: http://localhost:8000
# Swagger docs:    http://localhost:8000/docs

# Terminal B: Streamlit Dashboard
$env:DELTA_BASE_PATH = "C:\retailpulse\delta"
streamlit run streamlit/app.py --server.port 8501
# Dashboard: http://localhost:8501
```

### Run Forecasting

```powershell
cd C:\Projects\RetailPulse-DE
.\venv\Scripts\Activate.ps1
python forecasting/demand_forecasting.py
```

### Run Tests

```powershell
cd C:\Projects\RetailPulse-DE
.\venv\Scripts\Activate.ps1

# Unit tests only
python -m pytest tests/test_retailpulse.py -v

# With coverage
python -m pytest tests/test_retailpulse.py -v --cov=. --cov-report=html

# Integration tests (requires API running)
python tests/test_retailpulse.py --integration
```

---

## STEP 8: AIRFLOW SETUP (WSL2)

```bash
# Inside WSL2:
cd /mnt/c/Projects/RetailPulse-DE

# Copy DAGs
cp airflow/dags/retailpulse_dags.py ~/airflow/dags/

# Set Airflow variables
airflow variables set DELTA_BASE_PATH "/mnt/c/retailpulse/delta"
airflow variables set SPARK_HOME      "/usr/local/spark"
airflow variables set JOBS_DIR        "/mnt/c/Projects/RetailPulse-DE/spark/jobs"

# Start services
airflow webserver --port 8082 &
airflow scheduler &

# Access: http://localhost:8082
# Login: admin / admin
```

---

## STEP 9: PORT REFERENCE

| Service             | Port  | URL                           |
|---------------------|-------|-------------------------------|
| Kafka               | 9092  | localhost:9092                |
| Zookeeper           | 2181  | localhost:2181                |
| Spark UI            | 4040  | http://localhost:4040         |
| Airflow Web         | 8082  | http://localhost:8082         |
| FastAPI             | 8000  | http://localhost:8000         |
| API Swagger         | 8000  | http://localhost:8000/docs    |
| Streamlit           | 8501  | http://localhost:8501         |
| Kafka UI (Docker)   | 8080  | http://localhost:8080         |

---

## STEP 10: TROUBLESHOOTING

### "kafka.errors.NoBrokersAvailable"
- Ensure Kafka is running: `netstat -an | findstr 9092`
- Check KAFKA_BOOTSTRAP_SERVERS env var is set

### "Java not found" / Spark fails
- Verify: `echo %JAVA_HOME%` → should show JDK 11 path
- Run: `where java` → should show java.exe in JDK path

### "winutils.exe not found"
- Ensure winutils.exe is at: C:\hadoop\bin\winutils.exe
- Verify HADOOP_HOME is set

### "delta table not found"
- Run Bronze streaming for 2-3 mins before Silver/Gold jobs
- Check: `dir C:\retailpulse\delta\bronze\transactions`

### Streamlit shows synthetic data (no Delta)
- This is expected if ETL hasn't run yet
- Dashboard works with synthetic fallback data for demo

### "Module not found" errors
- Activate venv: `.\venv\Scripts\Activate.ps1`
- Reinstall: `pip install -r requirements.txt`

### Spark OOM errors
- Reduce `spark.sql.shuffle.partitions` to 4
- Add `--driver-memory 4g` to spark-submit commands

---

## STEP 11: DOCKER ALTERNATIVE (Recommended for full stack)

```powershell
# Install Docker Desktop for Windows:
# https://www.docker.com/products/docker-desktop/

# Start full stack:
cd C:\Projects\RetailPulse-DE
docker-compose up -d

# Check status:
docker-compose ps

# View logs:
docker-compose logs -f kafka-producer
docker-compose logs -f streamlit

# Stop:
docker-compose down
```

Access points after docker-compose up:
- Dashboard:  http://localhost:8501
- API:        http://localhost:8000
- Airflow:    http://localhost:8082 (admin/admin)
- Kafka UI:   http://localhost:8080

---

## STEP 12: DATABRICKS COMMUNITY EDITION

1. Sign up free: https://community.cloud.databricks.com/
2. Create cluster: DBR 14.3 LTS (Spark 3.5.1, Python 3.11)
3. Install libraries on cluster:
   - delta-spark==3.1.0
   - kafka-python==2.0.2
4. Upload notebooks from: notebooks/ folder
5. Set environment variables in cluster config

---

Generated by RetailPulse DE Platform v1.0
