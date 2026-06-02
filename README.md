# 🛒 RetailPulse: Real-Time Retail Analytics Lakehouse

Enterprise-grade data engineering platform for retail analytics. Real-time transaction processing, demand forecasting, fraud detection, and inventory optimization—built with production-ready patterns.

[![Python 3.11](https://img.shields.io/badge/Python-3.11-blue.svg)](https://python.org)
[![Apache Spark 3.5.1](https://img.shields.io/badge/Spark-3.5.1-orange.svg)](https://spark.apache.org)
[![Delta Lake 3.1](https://img.shields.io/badge/Delta_Lake-3.1-00a86b.svg)](https://delta.io)
[![Apache Kafka 3.7](https://img.shields.io/badge/Kafka-3.7-231f20.svg)](https://kafka.apache.org)

---

## 🎯 Problem & Solution

**Problem:**  
Retailers face critical challenges: analyzing millions of daily transactions, detecting fraud in real-time, maintaining inventory accuracy, and forecasting demand—all with end-to-end data quality assurance.

**Solution:**  
RetailPulse is a **medallion-architecture lakehouse** that ingests streaming POS data, applies real-time transformations, and surfaces actionable insights through APIs and dashboards. Built for scale and reliability.

---

## 🏗 Architecture

```
POS Events → Kafka → Spark Streaming → Delta Lake (Bronze/Silver/Gold)
                                            ↓
                                    Airflow Orchestration
                                            ↓
                        FastAPI + Streamlit Dashboards
```

**Data Flow:**
1. **Event Generation**: POS transactions (~300/min) 
2. **Streaming Ingestion**: Kafka brokers with 3 topics (transactions, inventory, customer events)
3. **Processing**: Spark Structured Streaming with watermarks & windowing
4. **Storage**: Delta Lake with 3-layer medallion architecture
5. **Orchestration**: Airflow DAGs for daily ETL, reconciliation, and reporting
6. **Consumption**: REST API + Streamlit dashboard + BI tools

---

## 🚀 Key Features

| Feature | Use Case |
|---------|----------|
| **Real-time Streaming** | Process 300+ transactions/min with sub-minute latency |
| **Data Quality Framework** | Automated validation, duplicate detection, schema enforcement |
| **Fraud Detection** | Identify anomalous transactions in real-time |
| **Demand Forecasting** | ARIMA-based predictions for inventory optimization |
| **Inventory Alerts** | Automated low-stock notifications |
| **REST API** | Query processed data, trigger workflows |
| **Streamlit Dashboard** | Interactive analytics on sales, trends, KPIs |

---

## 📋 Tech Stack

| Layer | Technology |
|-------|-----------|
| **Event Generation** | Python (mock POS simulator) |
| **Streaming** | Apache Kafka 3.7, Spark Structured Streaming |
| **Storage** | Delta Lake 3.1 (HDFS/Local) |
| **Processing** | Apache Spark 3.5.1 (PySpark) |
| **Orchestration** | Apache Airflow |
| **APIs** | FastAPI |
| **Dashboards** | Streamlit |
| **Testing** | pytest |

---

## 📦 Installation

### Prerequisites
- Python 3.11+
- Java 11+ (for Spark)
- Docker & Docker Compose (optional, for Kafka)

### Setup Steps

1. **Clone & Navigate**
   ```bash
   git clone https://github.com/imsohail07/RetailPulse.git
   cd RetailPulse-DE
   ```

2. **Create Virtual Environment**
   ```bash
   python -m venv venv
   # Windows
   venv\Scripts\activate
   # macOS/Linux
   source venv/bin/activate
   ```

3. **Install Dependencies**
   ```bash
   pip install -r requirements.txt
   ```

4. **Start Kafka** (using Docker Compose)
   ```bash
   docker-compose up -d
   # Verify: Check localhost:9092
   ```

5. **Verify Setup** (Windows)
   ```bash
   .\setup_windows.md  # Follow the detailed setup guide
   ```

---

## 🏃 Running the System

### 1. Start Data Generation
```bash
python streaming/pos_generator.py
# Generates mock POS transactions to Kafka
```

### 2. Start Spark Streaming Pipeline
```bash
python spark/streaming/bronze_streaming.py
# Consumes Kafka events, writes to Bronze layer (Delta Lake)
```

### 3. Run Transformations (Silver → Gold)
```bash
python spark/jobs/silver_transformation.py
python spark/jobs/gold_layer.py
# Cleans, deduplicates, aggregates data
```

### 4. Start Orchestration (Airflow)
```bash
airflow db init
airflow scheduler &
airflow webui  # Access http://localhost:8080
# Automates daily ETL, reconciliation, reporting
```

### 5. Launch API
```bash
python api/main.py
# REST endpoints at http://localhost:8000/docs
```

### 6. Open Dashboard
```bash
streamlit run streamlit/app.py
# Interactive analytics at http://localhost:8501
```

---

## 📊 Directory Structure

```
RetailPulse-DE/
├── airflow/              # DAG definitions for orchestration
├── kafka/                # Kafka producers, consumers, config
├── spark/                # Spark jobs (streaming, transformations)
├── streaming/            # POS data generator
├── quality/              # Data quality checks
├── forecasting/          # ARIMA demand forecasting
├── scripts/              # Utilities (fraud alerts, inventory checks)
├── streamlit/            # Dashboard application
├── api/                  # FastAPI REST service
├── delta/                # Delta Lake storage (bronze/silver/gold)
├── data/                 # Sample datasets
├── tests/                # Unit & integration tests
├── deployment/           # Docker & Kubernetes configs
└── docs/                 # Architecture diagrams
```

---

## 🧪 Testing

Run all tests:
```bash
pytest tests/
```

Run specific test suite:
```bash
pytest tests/unit/           # Unit tests
pytest tests/integration/    # Integration tests
```

---

## 🔍 Key Workflows

**Daily ETL Pipeline (Airflow):**
```
Bronze Ingest → Silver Cleaning → Gold Aggregation → Quality Checks → Fraud Detection
```

**Real-time Streaming (Spark):**
- Watermark: 10 minutes
- Window: 5-minute tumbling windows
- Checkpoint: `/tmp/checkpoints` (auto-recovery)

**Data Quality:**
- Schema validation
- Duplicate detection & removal
- Null value handling
- Referential integrity checks

---

## 💡 Real-World Use Cases

1. **Fraud Detection**: Flag suspicious transactions within seconds
2. **Inventory Optimization**: Predict demand, prevent stockouts
3. **Customer Insights**: Analyze purchase patterns, segment customers
4. **Revenue Analytics**: Track sales by store, category, time period
5. **Operational Monitoring**: Monitor pipeline health, alert on failures

---

## 📈 Performance Targets

- **Throughput**: 300+ events/minute
- **Latency**: <2 minute end-to-end
- **Availability**: 99.5% uptime (with proper infra)
- **Data Quality**: 99.9% accuracy (post-validation)

---

## 🛠 Troubleshooting

| Issue | Solution |
|-------|----------|
| Kafka connection fails | Verify `docker-compose up -d`, check localhost:9092 |
| Spark jobs hang | Check `/tmp/checkpoints` permissions, restart streaming job |
| Airflow DAG not running | Run `airflow scheduler`, check logs in `airflow/logs/` |
| API endpoint slow | Check Gold layer materialization, optimize SQL queries |

---

## 📚 Documentation

- **Architecture**: See `docs/architecture/architecture_diagram.md`
- **Setup Guide**: See `setup_windows.md` (Windows-specific)
- **Deployment**: See `deployment/docker/` and `deployment/k8s/`

---

## 🤝 Contributing

Contributions welcome! Follow these steps:
1. Fork the repository
2. Create a feature branch: `git checkout -b feature/your-feature`
3. Commit changes: `git commit -m "Add feature"`
4. Push to branch: `git push origin feature/your-feature`
5. Open a Pull Request

---

## 📝 License

MIT License - See LICENSE file for details

---

## 📧 Support

For issues, questions, or suggestions:
- Open an Issue on GitHub
- Check existing documentation in `docs/`
- Review test cases in `tests/` for usage examples

---

**Made with ❤️ for retail data engineers & analytics professionals**
