architecture: RetailPulse DE Platform — Full Data Flow
generated: 2025-01-01
format: mermaid

---

```mermaid
flowchart TD
    subgraph GEN["🔴 Event Generation Layer"]
        POS["POS Transaction Generator\npos_generator.py\n~300 events/min"]
    end

    subgraph KAFKA["🟠 Kafka Message Layer (localhost:9092)"]
        T1["transactions_topic\n6 partitions | 7-day retention"]
        T2["inventory_topic\n4 partitions | 3-day retention"]
        T3["customer_events\n4 partitions | 14-day retention"]
        DLQ["dlq_topic\n2 partitions | 30-day retention"]
    end

    subgraph STREAM["🟡 Spark Structured Streaming"]
        BS["bronze_streaming.py\nWatermark: 10 min\nWindow: 5 min tumbling\nCheckpoint: /tmp/checkpoints"]
    end

    subgraph BRONZE["🥉 Bronze Layer (Delta Lake)"]
        BT["bronze/transactions\nPartitioned: year/month/day/store"]
        BI["bronze/inventory\nAppend-only raw events"]
        BC["bronze/customers\nAll customer events"]
    end

    subgraph SILVER["🥈 Silver Layer (Delta Lake)"]
        ST["silver/transactions_enriched\nCleaned + Deduped + Enriched\nDelta MERGE upsert"]
        SI["silver/inventory\nStock status derived"]
        SC["silver/customers\nEvent deduplication"]
    end

    subgraph GOLD["🥇 Gold Layer (7 Marts)"]
        G1["daily_revenue\nevent_date × store"]
        G2["sales_summary\ncategory × region"]
        G3["store_performance\nranked by revenue"]
        G4["rfm_scores\nper-customer RFM + CLV"]
        G5["customer_segments\n6-segment summary"]
        G6["inventory_metrics\nstock turnover + days_of_supply"]
        G7["fraud_alerts\nmulti-signal fraud scores"]
    end

    subgraph DW["🏛 Data Warehouse (Star Schema)"]
        F1["fact_sales"]
        F2["fact_transactions"]
        F3["fact_inventory"]
        D1["dim_date"]
        D2["dim_store"]
        D3["dim_product"]
        D4["dim_customer"]
    end

    subgraph AIRFLOW["⏰ Airflow Orchestration (5 DAGs)"]
        A1["daily_etl\n02:00 UTC daily"]
        A2["gold_refresh\nevery 6h"]
        A3["customer_refresh\n03:00 UTC daily"]
        A4["fraud_refresh\nevery 2h"]
        A5["inventory_refresh\nhourly"]
    end

    subgraph SERVE["📡 Serving Layer"]
        API["FastAPI\nlocalhost:8000\n8 endpoints"]
        DASH["Streamlit Dashboard\nlocalhost:8501\n8 pages"]
        PBI["Power BI Desktop\nDirect Query on Delta"]
    end

    subgraph QUALITY["✅ Quality & Observability"]
        DQ["Data Quality\nSchema + Nulls + Drift"]
        MON["Pipeline Monitor\nKafka lag + Spark metrics"]
        FORE["Forecasting\nARIMA + Prophet + LSTM"]
    end

    POS --> T1
    POS --> T2
    POS --> T3
    T1 & T2 & T3 --> BS
    BS --> BT & BI & BC
    BT --> ST
    BI --> SI
    BC --> SC
    ST & SI --> G1 & G2 & G3 & G4 & G5 & G6 & G7
    ST --> DW
    G1 & G2 & G3 & G4 & G5 & G6 & G7 --> API
    G1 & G2 & G3 & G4 & G5 & G6 & G7 --> DASH
    G1 & G2 & G3 & G4 & G5 & G6 & G7 --> PBI
    A1 --> ST
    A2 --> G1 & G2 & G3
    A3 --> G4 & G5
    A4 --> G7
    A5 --> G6
    ST --> DQ
    BS --> MON
    G1 --> FORE
```

---

Star Schema ER Diagram:

```
       dim_date          dim_store        dim_product       dim_customer
      ┌──────────┐      ┌──────────┐     ┌───────────┐     ┌────────────┐
      │ date_key │      │store_key │     │product_key│     │customer_key│
      │ full_date│      │store_id  │     │product_id │     │customer_id │
      │ year     │      │store_name│     │prod_name  │     │cust_tier   │
      │ quarter  │      │city      │     │category   │     │first_purch │
      │ month    │      │state     │     │sub_cat    │     │last_purch  │
      │ week     │      │region    │     │brand      │     │total_txns  │
      │ is_wkend │      │store_type│     │department │     │lifetime_val│
      └────┬─────┘      └────┬─────┘     └─────┬─────┘     └─────┬──────┘
           │                 │                 │                   │
           └─────────────────┤   fact_sales    ├───────────────────┘
                             │  ┌──────────────┴──┐
                             └──┤ date_key         │
                                │ store_key         │
                                │ product_key       │
                                │ units_sold        │
                                │ net_revenue       │
                                │ gross_revenue     │
                                │ transaction_count │
                                │ unique_customers  │
                                │ avg_selling_price │
                                └──────────────────┘
```
