# Big Data ETL Pipeline – Countries Data (Spark + Airflow + Hadoop + MySQL)

## Overview

This project implements an **end-to-end Big Data ETL pipeline** using:
- **Apache Spark** for distributed data processing  
- **Apache Airflow** for orchestration and scheduling  
- **Hadoop (HDFS + YARN)** for distributed storage and cluster resource management  
- **MySQL** as the final warehouse layer  

The pipeline ingests data from the [RestCountries API](https://restcountries.com/v3.1/independent?status=true), transforms and cleans it, and then loads it into MySQL for analytics.

Everything runs locally via **Docker Compose**.

---

## Architecture

REST API (restcountries.com)
        │
        ▼
+-----------------------------------+
|          Airflow DAG              |
|-----------------------------------|
| 1. Ingest (API → HDFS/raw)        |
| 2. Extract (semi → structured)    |
| 3. Transform (clean, enrich)      |
| 4. Load (→ MySQL)                 |
+-----------------------------------+
        │
        ▼
HDFS: raw/ → foundation/ → trusted/
                     │
                     ▼
              MySQL Database

---

## Project Structure
```
LIGHTHOUSE_PROJECT/
│
├── airflow/                         # Airflow orchestration
│ ├── dags/                          # Airflow DAG definitions
│ │ ├── pycache/
│ │ └── etl_dag.py                   # Main ETL DAG
│ ├── Dockerfile                     # Airflow image build
│ └── requirements.txt               # Airflow Python dependencies
│
├── hadoop/                          # Hadoop setup and configs
│ ├── conf/
│ │ ├── capacity-scheduler.xml
│ │ ├── core-site.xml
│ │ ├── hdfs-site.xml
│ │ ├── log4j.properties
│ │ ├── mapred-site.xml
│ │ └── yarn-site.xml
│ └── Dockerfile.nodemanager         # NodeManager Docker setup
│
├── spark/                           # Spark ETL applications
│ ├── apps/
│ │ ├── transform_utils/             # Helper transformation functions
│ │ ├── extract_data.py              # Job 2 – raw → foundation
│ │ ├── ingest_data.py               # Job 1 – API → raw
│ │ ├── load_data.py                 # Job 4 – trusted → MySQL
│ │ └── transform_data.py            # Job 3 – foundation → trusted
│ ├── conf/                          # Spark cluster configurations
│ │ ├── core-site.xml
│ │ ├── fairscheduler.xml.template
│ │ ├── hdfs-site.xml
│ │ ├── log4j2.properties.template
│ │ ├── metric.properties.template
│ │ ├── spark-defaults.conf
│ │ ├── spark-defaults.conf.template
│ │ ├── spark-env.sh
│ │ ├── spark-env.sh.template
│ │ ├── workers.template
│ │ └── yarn-site.xml
│ └── Dockerfile                     # Spark image build
│
├── .gitignore
├── README.md
├── docker-compose.airflow.yml       # Airflow stack
├── docker-compose.hadoop.yml        # Hadoop + Spark cluster
└── .env                             # Environment variables
```
---

## Quick Start

### Start the cluster
```bash
# Start Hadoop + Spark + MySQL
docker compose -f docker-compose.hadoop.yml up -d

# Start Airflow
docker compose -f docker-compose.airflow.yml up -d
```

### Initialize HDFS folders
```bash
docker exec -it namenode hdfs dfs -mkdir -p /data/raw /data/foundation /data/trusted/countries /data/trusted/country_currency
```

---

## Airflow DAG Overview

The ETL pipeline is orchestrated by Airflow and consists of **4 main Spark jobs** executed on YARN.

### Job 1 – Ingest (`ingest_data.py`)
Fetch country data from API and store raw JSON into HDFS `/data/raw/`.

### Job 2 – Extract (`extract_data.py`)
Flatten and normalize JSON into structured tabular data, saved as Parquet in `/data/foundation/`.

### Job 3 – Transform (`transform_data.py`)
Enrich, clean, and localize data (rename columns to Vietnamese).

**Transformations:**
| Field | Operation |
|--------|------------|
| `capital`, `altSpellings` | Concatenate array elements with "|" |
| `latlng` | Split into `kinh_do` (longitude) and `vi_do` (latitude) |
| `maps` | Keep only `googleMaps` |
| `flags` | Keep only `svg` |
| `timezones` | Take first value |
| `translations` | Flatten into multiple columns |
| `currencies` | Extract into separate DataFrame |
| `quoc_gia_id` | `uuid5(namespace="9a5963f8-5a5c-4b8c-aa46-1068af074546", name=name.common+name.official)` |
| `su_dung_tieng_anh` | True if language includes English |

**Outputs:**
- `/data/trusted/countries/`
- `/data/trusted/country_currency/`

### Job 4 – Load (`load_data.py`)
Write trusted data into MySQL tables (`countries`, `country_currency`, `currencies`).

```python
(df.write
   .format("jdbc")
   .option("url", "jdbc:mysql://mysql:3306/countries_db")
   .option("dbtable", "countries")
   .option("user", "root")
   .option("password", "123456")
   .mode("overwrite")
   .save())
```

---

## Web UIs

| Service | URL |
|----------|-----|
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master | http://localhost:8080 |
| Airflow Web UI | http://localhost:8089 |
| MySQL (Adminer) | http://localhost:8082 or port 3306 |

---

## Tech Stack

| Component | Version | Description |
|------------|----------|--------------|
| Apache Spark | 3.5.x | Distributed ETL Engine |
| Apache Hadoop | 3.3.x | HDFS + YARN |
| Apache Airflow | 2.x | Orchestration & Scheduling |
| MySQL | 8.x | Data Warehouse |
| Docker Compose | ≥ v2 | Containerized deployment |

---

## Workflow Summary

1. Airflow DAG triggers daily (`@daily`)  
2. `Job 1` – Fetch API data → `/raw/`  
3. `Job 2` – Flatten JSON → `/foundation/`  
4. `Job 3` – Clean & enrich → `/trusted/`  
5. `Job 4` – Load into MySQL tables  

---

## Example DAG (`countries_etl_dag.py`)

```python
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime

with DAG(
    dag_id="countries_etl_dag",
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"owner": "airflow"}
) as dag:

    ingest = SparkSubmitOperator(
        task_id="job1_ingest_api",
        application="/opt/spark/apps/ingest_data.py",
        conn_id="spark_default"
    )

    extract = SparkSubmitOperator(
        task_id="job2_extract_data",
        application="/opt/spark/apps/extract_data.py"
    )

    transform = SparkSubmitOperator(
        task_id="job3_transform_data",
        application="/opt/spark/apps/transform_data.py"
    )

    load = SparkSubmitOperator(
        task_id="job4_load_data",
        application="/opt/spark/apps/load_data.py"
    )

    ingest >> extract >> transform >> load
```

---

## Future Improvements

- [ ] Add Great Expectations for data quality checks  
- [ ] Implement incremental load (CDC)  
- [ ] Add Delta Lake / Iceberg  
- [ ] CI/CD with GitHub Actions  
- [ ] Visualization with Metabase  

---

## Author

**Nguyễn Hải Đăng**  
_Data Engineer_  
[nguyenhaidanglh0903@gmail.com](mailto:nguyenhaidanglh0903@gmail.com)  
[GitHub: Lighthouse0903](https://github.com/Lighthouse0903)  
PTIT – Post and Telecommunications Institute of Technology  

---

## License

MIT License
