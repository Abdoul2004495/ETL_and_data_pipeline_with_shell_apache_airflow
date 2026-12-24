# 🚀 ETL Pipeline | Shell & Apache Airflow

A collection of hands-on data engineering projects focused on building automated ETL pipelines using Apache Airflow, Python, Bash and Docker.

## 📋 Table of Contents

- [Projects](#-projects)
- [Technology Stack](#-technology-stack)
- [Project 1 – Agricultural Crop ETL](#-project-1--agricultural-crop-etl)
- [Project 2 – Toll Traffic ETL](#-project-2--toll-traffic-etl)
- [Getting Started](#-getting-started)
- [Skills Demonstrated](#-skills-demonstrated)
- [Author](#-author)

## 📂 Projects

| Project | Tools | Description |
|---|---|---|
| 🌾 Agricultural Crop ETL | PythonOperator, Python, Airflow | Process and validate agricultural crop yield data. |
| 🛣️ Toll Traffic ETL | BashOperator, Bash, Python, Airflow | Consolidate traffic data from multiple file formats. |

## 🛠️ Technology Stack

| Technology | Purpose |
|---|---|
| Apache Airflow | Workflow orchestration |
| Python | Data processing and transformation |
| Bash | Shell commands and file processing |
| Docker | Containerized environments |
| Docker Compose | Airflow service management |
| Git & GitHub | Version control and project sharing |
| CSV / TSV | Structured data processing |

## 🌾 Project 1 – Agricultural Crop ETL

### Objective

Automate the extraction, transformation, loading and validation of agricultural crop yield data using Apache Airflow.

### Workflow

```text
Extract
   ↓
Transform
   ↓
Load
   ↓
Check
```

### Key Features

- PythonOperator implementation
- Daily DAG scheduling
- CSV data processing
- Task dependencies
- Output validation
- Task retries and monitoring

### Results

All four tasks completed successfully.

The output contains three crop records.

## 🛣️ Project 2 – Toll Traffic ETL

### Objective

Build an automated Airflow pipeline that consolidates highway traffic records from CSV, TSV and fixed-width files into a standardized staging dataset.

### Architecture

![Successful Toll Traffic DAG](dags/etl_bashoperator_airflow/images/dag_tasks_graph.png)

### Workflow

```text
                  unzip_data
                       |
         +-------------+-------------+
         |             |             |
        CSV           TSV        Fixed-width
         |             |             |
         +-------------+-------------+
                       |
                consolidate_data
                       |
                 transform_data
                       |
           staging/transformed_data.csv
```

### Input Data

| File | Format | Description |
|---|---|---|
| `vehicle-data.csv` | CSV | Vehicle information |
| `tollplaza-data.tsv` | TSV | Toll plaza information |
| `payment-data.txt` | Fixed-width | Payment and vehicle codes |
| `tolldata.tgz` | Gzip archive | Compressed input files |

### Airflow Tasks

| Task | Operator | Function |
|---|---|---|
| `unzip_data` | BashOperator | Extract the archive |
| `extract_data_from_csv` | BashOperator | Extract vehicle fields |
| `extract_data_from_tsv` | BashOperator | Extract toll plaza fields |
| `extract_data_from_fixed_width` | BashOperator | Extract payment and vehicle codes |
| `consolidate_data` | BashOperator | Combine extracted columns |
| `transform_data` | BashOperator | Uppercase vehicle types and save staging data |

### ETL Process

**Extract**

Read the three input formats and select the required fields.

**Transform**

Consolidate the extracted columns and convert vehicle types to uppercase.

**Load**

Write the transformed dataset to the staging directory.

### Output Schema

| Column | Description |
|---|---|
| Rowid | Record identifier |
| Timestamp | Traffic record timestamp |
| Anonymized Vehicle number | Anonymized vehicle identifier |
| Vehicle type | Vehicle category in uppercase |
| Number of axles | Vehicle axle count |
| Tollplaza id | Toll plaza identifier |
| Tollplaza code | Toll plaza code |
| Type of Payment code | Payment method code |
| Vehicle Code | Vehicle classification code |

### Output File

```text
dags/etl_bashoperator_airflow/staging/transformed_data.csv
```

### Execution Results

![Successful DAG run](dags/etl_bashoperator_airflow/images/dag_runs.png)

### Implementation Screenshots

[View the complete Toll Traffic ETL documentation](dags/etl_bashoperator_airflow/README.md)

## 🚀 Getting Started

### Prerequisites

- Docker
- Docker Compose
- Git


### 1. Start Apache Airflow

Configure the local `.env` file as required by your Docker Compose setup.

```bash
docker compose up -d
```

### 2. Open Airflow

Visit [http://localhost:8080](http://localhost:8080).

### 3. List Available DAGs

```bash
docker compose exec airflow-scheduler airflow dags list
```

### 4. Unpause the Toll DAG

```bash
docker compose exec airflow-scheduler airflow dags unpause ETL_toll_data
```

### 5. Trigger the Pipeline

```bash
docker compose exec airflow-scheduler airflow dags trigger ETL_toll_data
```

### 6. Monitor Execution

```bash
docker compose exec airflow-scheduler airflow tasks list ETL_toll_data

docker compose exec airflow-scheduler airflow dags list-runs -d ETL_toll_data
```

### 7. Stop Airflow

```bash
docker compose down
```

## 🎯 Skills Demonstrated

- Apache Airflow DAG development
- PythonOperator and BashOperator
- ETL pipeline design
- CSV, TSV and fixed-width file processing
- Bash scripting
- Data transformation
- Task dependencies and parallel execution
- Docker Compose
- Logging and retries
- Git version control

## 📚 Project Background

These projects were developed through hands-on data engineering exercises, including the IBM Skills Network toll traffic assignment.

The toll pipeline combines records by position. Its inputs must have matching record counts and corresponding row order.

## 👨‍💻 Author

**Abdoul**

Data Engineering | Python | Apache Airflow | Bash | Docker

---

⭐ If you find this repository useful, consider giving it a star.