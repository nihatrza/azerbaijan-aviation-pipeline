<div align="left">

# ✈️ Azerbaijan Aviation & Sky Network

### Automated Real-Time Flight Data Engineering & Analytics Pipeline

*From live flight telemetry to executive-grade insights: Airflow → BigQuery → Power BI*

![Python](https://img.shields.io/badge/Python-3.10-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.7-017CEE?style=for-the-badge&logo=Apache%20Airflow&logoColor=white)
![Google BigQuery](https://img.shields.io/badge/Google%20BigQuery-DWH-4285F4?style=for-the-badge&logo=googlecloud&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-Dashboard-F2C94C?style=for-the-badge&logo=powerbi&logoColor=black)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Oracle Cloud](https://img.shields.io/badge/OCI-Infrastructure-F80000?style=for-the-badge&logo=oracle&logoColor=white)
![Pandas](https://img.shields.io/badge/Pandas-Transform-150458?style=for-the-badge&logo=pandas&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-Analytics-336791?style=for-the-badge&logo=postgresql&logoColor=white)

![Status](https://img.shields.io/badge/status-active-success?style=flat-square)
![Airports](https://img.shields.io/badge/airports-GYD%20%7C%20NAJ%20%7C%20GNJ%20%7C%20LLK%20%7C%20FZL-blue?style=flat-square)
![Last Commit](https://img.shields.io/github/last-commit/NihatRz/azerbaijan-aviation-pipeline?style=flat-square)
![Repo Size](https://img.shields.io/github/repo-size/NihatRz/azerbaijan-aviation-pipeline?style=flat-square)
![Stars](https://img.shields.io/github/stars/NihatRz/azerbaijan-aviation-pipeline?style=flat-square)

[Overview](#-overview) •
[Architecture](#-system-architecture) •
[Data Model](#-data-warehouse-star-schema) •
[Dashboard](#-power-bi-dashboard) •
[Insights](#-key-analytical-findings) •
[Quick Start](#-quick-start) •
[Roadmap](#-roadmap)

</div>

---

## 📑 Table of Contents

- [Overview](#-overview)
- [Executive Summary & Key Metrics](#-executive-summary--key-metrics)
- [System Architecture](#-system-architecture)
- [Pipeline Logic (ETL)](#-pipeline-logic-etl)
- [Key Engineering Features](#-key-engineering-features)
- [Data Warehouse (Star Schema)](#-data-warehouse-star-schema)
- [Power BI Dashboard](#-power-bi-dashboard)
- [Key Analytical Findings](#-key-analytical-findings)
- [Tech Stack](#-tech-stack)
- [Quick Start](#-quick-start)
- [Configuration](#-configuration)
- [Repository Structure](#-repository-structure)
- [Engineering Challenges & Solutions](#-engineering-challenges--solutions)
- [Roadmap](#-roadmap)
- [Troubleshooting](#-troubleshooting)
- [Security](#-security)
- [Author](#-author)

---

## 🎯 Overview

An enterprise-grade, automated data engineering and business intelligence solution that **extracts, transforms, warehouses and analyzes real-time flight telemetry** across Azerbaijani airports:

| Code | Airport |
|:----:|---------|
| **GYD** | Heydar Aliyev International Airport (Baku) |
| **NAJ** | Nakhchivan International Airport |
| **GNJ** | Ganja International Airport |
| **LLK** | Lankaran International Airport |
| **FZL** | Fuzuli International Airport |

A containerized **Apache Airflow** DAG runs on **Oracle Cloud Infrastructure (OCI)**, ingests live flight feeds from the AeroDataBox API, cleans and normalizes raw JSON payloads with **Python / Pandas**, models a **Star Schema Data Warehouse in Google BigQuery**, and powers an executive **Power BI** report with custom DAX measures.

---

## 📌 Executive Summary & Key Metrics

The pipeline continuously monitors flight operations, evaluating carrier performance, delays, terminal utilization and fleet assignment dynamics.

| Metric | Value |
|--------|------:|
| ✈️ Total Flights Processed | **3,135** |
| 🏢 Active Airlines Monitored | **33 carriers** |
| 🌍 Destination Reach | **30 countries** |
| ⏱️ On-Time Arrival Rate | **86.89%** |
| 🛬 Average Arrival Delay | **10.3 min** |
| 🛫 Average Departure Delay | **9.6 min** |
| Delayed Flights | **230** |

> Dashboard snapshot: December 2026, with all slicers set to All. The recorded flight count grew from 1,570 to 3,135 (+99.68%). These are snapshot metrics, not live counters. Flight records include scheduled and expected operations, not only completed flights.

---

## 🏗️ System Architecture

```mermaid
flowchart TD
    A["🌐 AeroDataBox Live API<br/>(RapidAPI)"] -->|"HTTP GET<br/>Multi-Key Failover"| B

    subgraph OCI["☁️ Oracle Cloud Compute · Ubuntu"]
        subgraph AF["🐳 Apache Airflow · Docker"]
            B["Extractor<br/>Rate-Limit Logic"] --> C["Transformer<br/>Fallback Delay Calc"]
            C --> D["Quality Layer<br/>Dedup · UTC Normalization"]
        end
    end

    D -->|"Google Cloud Client"| E

    subgraph BQ["🗄️ Google BigQuery · flight_dw"]
        E[("fact_flights")]
        F["dim_airlines"] --- E
        G["dim_airports"] --- E
        H["dim_aircraft_models"] --- E
        I["dim_date"] --- E
    end

    E -->|"Import Mode + DAX"| J

    subgraph PBI["📊 Power BI Executive Dashboard"]
        J["Page 1: Sky Network & Overview"]
        K["Page 2: Operations & Fleet Analytics"]
    end
```

---

## ⚙️ Pipeline Logic (ETL)

```mermaid
flowchart LR
    S1([Start]) --> S2[Fetch flights<br/>per airport]
    S2 --> S3{HTTP 403 / 429?}
    S3 -- Yes --> S4[Rotate API key<br/>& retry]
    S4 --> S2
    S3 -- No --> S5[Parse JSON<br/>to DataFrame]
    S5 --> S6[Normalize timestamps<br/>to UTC]
    S6 --> S7{Actual departure<br/>available?}
    S7 -- Yes --> S8[delay = actual_dep − sched_dep]
    S7 -- No --> S9[delay = actual_arr − sched_arr]
    S8 --> S10[Generate date_key<br/>YYYYMMDD]
    S9 --> S10
    S10 --> S11[drop_duplicates<br/>keep=last]
    S11 --> S12[(Load into<br/>BigQuery)]
    S12 --> S13([End])
```

---

## 🌟 Key Engineering Features

<table>
<tr>
<td width="50%" valign="top">

### 🔑 Multi-Key API Failover
Dynamic API key rotation handles HTTP `403` and `429` rate-limit responses gracefully, keeping the pipeline running without failures.

</td>
<td width="50%" valign="top">

### 🧮 Dynamic Fallback Delay Computation
Prioritizes actual departure timestamps (`Actual − Scheduled`) and falls back to arrival timestamp deltas when departure telemetry is pending or missing from radar feeds.

</td>
</tr>
<tr>
<td width="50%" valign="top">

### 🧹 Data Quality & Deduplication
Applies the following logic to make incremental re-runs idempotent and prevent duplicate records in BigQuery:

```python
df.drop_duplicates(
    subset=["flight_number", "date_key", "origin_iata"],
    keep="last",
)
```

</td>
<td width="50%" valign="top">

### 🕒 Timezone & Surrogate Key Standardization
All incoming dates are converted to UTC `TIMESTAMP`, and integer surrogate date keys (`YYYYMMDD`) are generated for dimensional slicing.

</td>
</tr>
</table>

---

## 🗄️ Data Warehouse (Star Schema)

The BigQuery warehouse (`flight_dw`) is designed as a clean **Star Schema** optimized for OLAP-style analytical queries.

```mermaid
erDiagram
    dim_airlines ||--o{ fact_flights : "airline_id"
    dim_airports ||--o{ fact_flights : "origin_iata / destination_iata"
    dim_aircraft_models ||--o{ fact_flights : "aircraft_model_id"
    dim_date ||--o{ fact_flights : "date_key"

    fact_flights {
        string flight_number
        string origin_iata FK
        string destination_iata FK
        string airline_id FK
        string aircraft_model_id FK
        int date_key FK
        timestamp sched_dep_utc
        timestamp actual_dep_utc
        timestamp sched_arr_utc
        timestamp actual_arr_utc
        string dep_terminal
        string status
        float delay_minutes
    }
    dim_airlines {
        string airline_id PK
        string airline_name
    }
    dim_airports {
        string iata_code PK
        string airport_name
        string city_name
        string country_code
        float latitude
        float longitude
    }
    dim_aircraft_models {
        string aircraft_model_id PK
        string aircraft_model
    }
    dim_date {
        int date_key PK
        date full_date
        int year
        int month
        int day
    }
```

<details>
<summary><b>📖 Data Dictionary (click to expand)</b></summary>

<br/>

| Table | Column | Description |
|-------|--------|-------------|
| `fact_flights` | `flight_number` | Flight identifier (e.g. carrier code + number) |
| `fact_flights` | `origin_iata` / `destination_iata` | FK → `dim_airports.iata_code` |
| `fact_flights` | `airline_id` | FK → `dim_airlines` |
| `fact_flights` | `aircraft_model_id` | FK → `dim_aircraft_models` |
| `fact_flights` | `date_key` | FK → `dim_date` (`YYYYMMDD` surrogate key) |
| `fact_flights` | `sched_dep_utc`, `actual_dep_utc` | Scheduled / actual departure (UTC) |
| `fact_flights` | `sched_arr_utc`, `actual_arr_utc` | Scheduled / actual arrival (UTC) |
| `fact_flights` | `dep_terminal` | Departure terminal |
| `fact_flights` | `status` | Flight status reported by the feed |
| `fact_flights` | `delay_minutes` | Computed delay (departure-first, arrival fallback) |
| `dim_airports` | `iata_code` | Primary key |
| `dim_airports` | `airport_name`, `city_name`, `country_code` | Descriptive attributes |
| `dim_airports` | `latitude`, `longitude` | Used for the Power BI route map |
| `dim_date` | `date_key`, `full_date`, `year`, `month`, `day` | Calendar dimension |

</details>

---

## 📊 Power BI Dashboard

The report features custom DAX measures, dynamic slicers and cross-filtering across **2 interactive pages**.

### 📄 Page 1 · Overview & Network Coverage

![Dashboard Page 1 – Overview](assets/01_overview.png)

- **Top KPI Strip:** 3,135 flight records, 33 active airlines, 30 destination countries, 10.3 min average arrival delay and 9.6 min average departure delay.
- **Destination Ranking:** Istanbul (439), Moscow (325), Tbilisi (231), Tel Aviv (166), Dubai (110) and Ankara (102).
- **Airline Share & Route Map:** AZAL Azerbaijan leads with 1,899 flights (60.57%), followed by Turkish (201) and AJet (124). The map visualizes airport locations.
- **Daily Flight Trend:** The displayed series reaches 84 flights per day and falls to 4 around November 22; the cause of this dip is not established by the dashboard.

### 📄 Page 2 · Operations & Fleet Analytics

![Dashboard Page 2 – Operations](assets/02_operations.png)

- **Operational Performance:** 230 delayed flights and a reported on-time arrival rate of 86.89%.
- **Fleet Breakdown:** Airbus A320 (929), Embraer 190 (416), Airbus A319 (220), Boeing 737 (197) and Boeing 737-800 (165).
- **Terminal Operations:** Terminal 1 accounts for 2,530 records (80.70%), followed by 2S (310), 2N (214) and 2 (81).
- **Flight Status Distribution:** Expected (1,138), CheckIn (903), Departed (774), Unknown (304) and Canceled (4), as displayed. These categories sum to 3,123 rather than 3,135; the remaining 12 records require validation.
- **Top Destination Airports:** IST (265), TBS (231), SAW (174), VKO (170) and TLV (166).
- **Detailed Operations Log:** Flight number, airline, origin, destination, aircraft, scheduled departure (UTC) and status.

> The on-time arrival rate is reported directly from Power BI. Its denominator and delay threshold must be verified in the actual DAX measures; it should not be inferred from the total flight count and delayed-flight KPI.

<details>
<summary><b>🧠 Example DAX Measures (illustrative)</b></summary>

```dax
Total Flights = COUNTROWS ( fact_flights )

Active Airlines = DISTINCTCOUNT ( fact_flights[airline_id] )

Avg Delay (min) = AVERAGE ( fact_flights[delay_minutes] )

Delayed Flights =
CALCULATE (
    COUNTROWS ( fact_flights ),
    fact_flights[delay_minutes] > 15
)

On-Time Rate % =
DIVIDE (
    [Total Flights] - [Delayed Flights],
    [Total Flights]
)
```

> The delay threshold and exact measure definitions in the `.pbix` file may differ; the snippet above shows the modeling approach.

</details>

---

## 🔍 Key Analytical Findings

> Findings from the December 2026 Power BI dashboard snapshot (3,135 flight records). Percentages below are calculated from the displayed total unless otherwise stated.

| # | Finding | Detail |
|:-:|---------|--------|
| 1 | **Dataset Growth** | Flight records increased from 1,570 to 3,135 (+99.68%). |
| 2 | **Carrier Concentration** | AZAL Azerbaijan accounts for 1,899 records (60.57%). |
| 3 | **Destination Concentration** | Istanbul, Moscow and Tbilisi account for 995 records (31.74%). |
| 4 | **Fleet Utilization** | Airbus A320 leads with 929 records (29.63%), followed by Embraer 190 with 416 (13.27%). |
| 5 | **Terminal Concentration** | Terminal 1 accounts for 2,530 records (80.70%). |
| 6 | **Operational Performance** | Reported on-time arrival rate declined from 91.35% to 86.89%; average arrival and departure delays increased to 10.3 and 9.6 minutes respectively. |

Earlier SQL findings about departure peaks, hub-and-spoke patterns and route-to-fleet matching require re-running [`sql/analytical_queries.sql`](sql/analytical_queries.sql) against the expanded dataset before publishing refreshed figures.

<details>
<summary><b>🧾 Sample query: departure peaks by hour (illustrative)</b></summary>

```sql
SELECT
  EXTRACT(HOUR FROM sched_dep_utc)                         AS dep_hour_utc,
  COUNT(*)                                                 AS flights,
  ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)         AS share_pct
FROM `flight_dw.fact_flights`
GROUP BY dep_hour_utc
ORDER BY flights DESC;
```

</details>

---

## 🧰 Tech Stack

| Layer | Technology |
|-------|------------|
| **Data Source** | AeroDataBox API (RapidAPI) |
| **Orchestration** | Apache Airflow 2.7 (Docker) |
| **Infrastructure** | Oracle Cloud Infrastructure (Ubuntu Compute) |
| **Transformation** | Python 3.10, Pandas |
| **Data Warehouse** | Google BigQuery (Star Schema) |
| **Analytics** | SQL (BigQuery Standard SQL) |
| **BI & Visualization** | Power BI, DAX |
| **Containerization** | Docker, Docker Compose |

---

## 🚀 Quick Start

### Prerequisites

- 🐳 Docker & Docker Compose
- ☁️ Google Cloud Platform account with BigQuery enabled
- 🔑 AeroDataBox API key(s) from RapidAPI
- 🐍 Python 3.10+

### Installation

**1️⃣ Clone the repository**

```bash
git clone https://github.com/NihatRz/azerbaijan-aviation-pipeline.git
cd azerbaijan-aviation-pipeline
```

**2️⃣ Configure the GCP service account**

```bash
mkdir -p config
cp /path/to/your-gcp-key.json config/gcp_key.json
```

**3️⃣ Deploy the containerized Airflow stack**

```bash
docker-compose up -d
```

**4️⃣ Initialize the BigQuery schema**

Run the DDL script in the Google Cloud Console SQL Editor, or via the `bq` CLI:

```bash
bq query --use_legacy_sql=false < sql/schema_setup.sql
```

**5️⃣ Trigger the Airflow DAG**

Open the Airflow UI at **http://localhost:8080** (default credentials: `airflow` / `airflow`) and enable the `flight_etl_pipeline` DAG.

---

## 🔧 Configuration

| Item | Location | Description |
|------|----------|-------------|
| GCP credentials | `config/gcp_key.json` | Service account key with BigQuery write access |
| API keys | `.env` / Airflow Variables | One or more RapidAPI keys used for rotation on `403` / `429` |
| Airports | DAG source | Monitored IATA codes: `GYD`, `NAJ`, `GNJ`, `LLK`, `FZL` |
| DAG ID | `dags/flight_etl_dag.py` | `flight_etl_pipeline` |
| BigQuery dataset | `sql/schema_setup.sql` | `flight_dw` |

---

## 📁 Repository Structure

```text
azerbaijan-aviation-pipeline/
├── assets/
│   ├── 01_overview.png                  # Dashboard screenshot (Page 1)
│   └── 02_operations.png                # Dashboard screenshot (Page 2)
├── dags/
│   └── flight_etl_dag.py                   # Airflow DAG & Python ETL script
├── sql/
│   ├── schema_setup.sql                    # BigQuery Star Schema DDL
│   └── analytical_queries.sql              # 5 advanced analytical business queries
├── powerbi/
│   └── Azerbaijan_Aviation_Dashboard.pbix  # Power BI interactive report
├── docker-compose.yaml                     # Airflow stack definition
├── requirements.txt                        # Python dependencies
├── .gitignore                              # Security & exclusion rules
└── README.md                               # Project documentation
```

---

## 🧩 Engineering Challenges & Solutions

| Challenge | Solution |
|-----------|----------|
| API rate limits (`403` / `429`) interrupting runs | Multi-key rotation with automatic retry |
| Missing departure telemetry on live radar feeds | Departure-first delay logic with arrival-based fallback |
| Duplicate rows on incremental re-runs | Deduplication on `flight_number + date_key + origin_iata` (`keep="last"`) |
| Inconsistent time zones across airports | UTC normalization and integer `date_key` surrogate keys |
| Reproducible deployment across environments | Fully containerized Airflow stack via Docker Compose |

---

## 🗺️ Roadmap

- [x] Multi-airport live ingestion with API key failover
- [x] BigQuery Star Schema warehouse
- [x] 2-page Power BI executive dashboard
- [x] SQL analytical layer with business insights
- [ ] Incremental loading with `MERGE` upserts
- [ ] Data quality checks (Great Expectations / dbt tests)
- [ ] Alerting on DAG failures (email / Telegram)
- [ ] Delay prediction model (ML)
- [ ] Scheduled Power BI refresh via gateway
- [ ] CI/CD with GitHub Actions

---

## 🛠️ Troubleshooting

<details>
<summary><b>Airflow UI is not reachable at localhost:8080</b></summary>

Check that the containers are running and inspect the logs:

```bash
docker-compose ps
docker-compose logs -f airflow-webserver
```

</details>

<details>
<summary><b>BigQuery permission denied</b></summary>

Make sure the service account in `config/gcp_key.json` has the **BigQuery Data Editor** and **BigQuery Job User** roles on the target project.

</details>

<details>
<summary><b>HTTP 429 / 403 from the API</b></summary>

Your API quota is exhausted. Add additional RapidAPI keys so the failover mechanism can rotate to them.

</details>

---

## 🔒 Security

Never commit credentials. Add the following to your `.gitignore`:

```text
# GCP Credentials & Secret Keys
*.json
config/gcp_key.json
.env

# Python & Airflow Artifacts
__pycache__/
*.pyc
logs/
.pytest_cache/

# System Files
.DS_Store
Thumbs.db
```

---

## 👨‍💻 Author

<div align="left">

**Nihat Rzaguluzada**

*Junior Data Engineer / Data Analyst*

🎓 Information Technologies Undergraduate @ Azerbaijan State University of Economics (UNEC)

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Nihat%20Rzaguluzada-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/nihat-rzaguluzada/)
[![GitHub](https://img.shields.io/badge/GitHub-@NihatRza-181717?style=for-the-badge&logo=github&logoColor=white)](https://github.com/nihatrza)

⭐ If you found this project useful, consider giving it a star!

</div>
