# Toll Traffic ETL with Apache Airflow

An Apache Airflow project that consolidates toll traffic records from CSV, TSV and fixed-width files into a standardized staging dataset. Built as part of the IBM data engineering assignment.

## Project overview

Different toll operators supply traffic data in different formats. The `ETL_toll_data` DAG extracts the required fields, combines corresponding records and converts vehicle types to uppercase.

## Technologies

- Apache Airflow with `BashOperator`
- Python standard library for CSV processing and archive extraction
- Bash and Docker Compose
- CSV, TSV and fixed-width text files

## Workflow

![Airflow DAG graph showing successful tasks](images/dag_tasks_graph.png)

The DAG runs daily. After archive extraction, the three input files are processed in parallel. Consolidation waits for all three extraction tasks, followed by transformation.

| Task | Purpose |
| --- | --- |
| `unzip_data` | Extract the contents of `tolldata.tgz`. |
| `extract_data_from_csv` | Select vehicle identifiers, timestamps and vehicle types. |
| `extract_data_from_tsv` | Select axle counts and toll plaza identifiers and codes. |
| `extract_data_from_fixed_width` | Extract payment and vehicle codes. |
| `consolidate_data` | Combine the extracted columns into `extracted_data.csv`. |
| `transform_data` | Uppercase vehicle types and write `staging/transformed_data.csv`. |

![Task dependencies in code](images/task_pipeline.png)

## Input and output

| Input | Extracted output |
| --- | --- |
| `vehicle-data.csv` | `csv_data.csv` |
| `tollplaza-data.tsv` | `tsv_data.csv` |
| `payment-data.txt` | `fixed_width_data.csv` |

The final staging file contains these columns in order

`Rowid`, `Timestamp`, `Anonymized Vehicle number`, `Vehicle type`, `Number of axles`, `Tollplaza id`, `Tollplaza code`, `Type of Payment code`, `Vehicle Code`.

The consolidation uses `paste` to combine rows by position. This assumes the input records are in the same order and have matching counts. The input files are headerless in the examples shown, so the extraction tasks add output headers.

## Getting started

### Prerequisites

- Docker and Docker Compose
- An Airflow Compose environment with the DAG directory mounted
- The toll data archive in `dags/etl_bashoperator_airflow/`

### Run the DAG

From the directory containing `docker-compose.yaml`, start the environment

```bash
docker compose up -d
```

Check that Airflow discovers the DAG

```bash
docker compose exec airflow-scheduler airflow dags list | grep ETL_toll_data
```

If it is missing, inspect import errors

```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
```

Unpause and trigger the DAG

```bash
docker compose exec airflow-scheduler airflow dags unpause ETL_toll_data
docker compose exec airflow-scheduler airflow dags trigger ETL_toll_data
```

List tasks and monitor runs

```bash
docker compose exec airflow-scheduler airflow tasks list ETL_toll_data
docker compose exec airflow-scheduler airflow dags list-runs -d ETL_toll_data
```

The Airflow UI is typically available at [localhost:8080](http://localhost:8080) with the standard Compose configuration. Check the latest run and task logs there. The staging output is written beneath the DAG's data directory.

If using `AIRFLOW_EMAIL`, pass it into the Airflow containers through the Compose environment configuration. Keep the local `.env` file out of version control. Email delivery also requires an Airflow email backend.

## Implementation screenshots

### DAG configuration

![DAG arguments](images/dag_args.png)

![DAG definition](images/dag_definition.png)

### Extraction and consolidation

![Archive extraction](images/unzip_data.png)

![CSV extraction](images/extract_data_from_csv.png)

![TSV extraction](images/extract_data_from_tsv.png)

![Fixed-width extraction](images/extract_data_from_fixed_width.png)

![Consolidation task](images/consolidate_data.png)

### Transformation

![Transformation task](images/transform.png)

## Execution evidence

### DAG discovery

![DAG listed in the CLI](images/submit_dag.png)

### Triggering

![CLI trigger output](images/unpause_trigger_dag.png)

### Task list

![Airflow task list](images/dag_tasks.png)

### DAG runs

![Successful DAG run and task instances](images/dag_runs.png)

## Notes

The archive extraction shown uses Python's `tarfile` module through `BashOperator`. The assignment's original `tar -xzf` command requires a working `gzip` executable in the container. The screenshots document the implementation and a successful run; validate the output records as well as the task states when running the pipeline.
