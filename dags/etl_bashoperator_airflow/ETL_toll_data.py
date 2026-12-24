
from textwrap import dedent
import os
from pathlib import Path
from dotenv import load_dotenv
from airflow import DAG
from shlex import quote
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta


load_dotenv(Path.home() / "airflow-data-engineering" / ".env")

default_args = {
    'owner': 'Abdoul',
    'start_date': datetime.today(),
    'email':  os.environ["AIRFLOW_EMAIL"],
    'email_on_failure': True,
    'email_on_retry': True,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    dag_id="ETL_toll_data", #Name of my workflow
    default_args=default_args,
    schedule="@daily", #Run once every day
    description="Apache Airflow Final Assignment", # Description of the workflow
    catchup=False  # Skip missed historical runs
)

data_dir = Path(__file__).resolve().parent

unzip_data = BashOperator(
    task_id="unzip_data",
    bash_command=dedent(f"""
python3 - {quote(str(data_dir / 'tolldata.tgz'))} {quote(str(data_dir))} <<'PY'
import sys
import tarfile

with tarfile.open(sys.argv[1], "r:gz") as archive:
    archive.extractall(path=sys.argv[2], filter="data")

print("Data extracted successfully")
PY
"""),
    dag=dag
)
extract_data_from_csv = BashOperator(
    task_id="extract_data_from_csv",
    bash_command=dedent(f"""
        python3 - {quote(str(data_dir / 'vehicle-data.csv'))} {quote(str(data_dir / 'csv_data.csv'))} <<'PY'
        import csv
        import sys

        with open(sys.argv[1], newline="", encoding="utf-8-sig") as source:
            reader = csv.reader(source)

            with open(sys.argv[2], "w", newline="") as destination:
                writer = csv.writer(destination, lineterminator=chr(10))

                writer.writerow([
                    "Rowid",
                    "Timestamp",
                    "Anonymized Vehicle number",
                    "Vehicle type"
                ])

                for row in reader:
                    if row:
                        writer.writerow([row[0], row[1], row[2], row[3]])
        PY
    """),
    dag=dag
)


extract_data_from_tsv = BashOperator(
    task_id="extract_data_from_tsv",
    bash_command=dedent(f"""
        python3 - {quote(str(data_dir / 'tollplaza-data.tsv'))} {quote(str(data_dir / 'tsv_data.csv'))} <<'PY'
        import csv
        import sys

        with open(sys.argv[1], newline="", encoding="utf-8-sig") as source:
            reader = csv.reader(source, delimiter=chr(9))

            with open(sys.argv[2], "w", newline="") as destination:
                writer = csv.writer(destination, lineterminator=chr(10))
                writer.writerow(["Number of axles", "Tollplaza id", "Tollplaza code"])

                for row in reader:
                    if row:
                        writer.writerow([row[4], row[5], row[6]])
        PY
    """),
    dag=dag
)


extract_data_from_fixed_width = BashOperator(
    task_id="extract_data_from_fixed_width",
    bash_command=dedent(f"""
python3 - {quote(str(data_dir / 'payment-data.txt'))} {quote(str(data_dir / 'fixed_width_data.csv'))} <<'PY'
import csv
import sys

with open(sys.argv[1]) as source:
    with open(sys.argv[2], "w", newline="") as destination:
        writer = csv.writer(destination, lineterminator=chr(10))

        writer.writerow(["Type of Payment code", "Vehicle Code"])

        for line in source:
            fields = line.split()
            if fields:
                writer.writerow([fields[-2], fields[-1]])
PY
"""),
    dag=dag
)


consolidate_data = BashOperator(
    task_id="consolidate_data",
    bash_command=f"""
paste -d ',' \
{quote(str(data_dir / 'csv_data.csv'))} \
{quote(str(data_dir / 'tsv_data.csv'))} \
{quote(str(data_dir / 'fixed_width_data.csv'))} \
> {quote(str(data_dir / 'extracted_data.csv'))}
""",
    dag=dag
)

transform_data = BashOperator(
    task_id="transform_data",
    bash_command=dedent(f"""
mkdir -p {quote(str(data_dir / 'staging'))}

python3 - {quote(str(data_dir / 'extracted_data.csv'))} {quote(str(data_dir / 'staging' / 'transformed_data.csv'))} <<'PY'
import csv
import sys

with open(sys.argv[1], newline="") as source:
    reader = csv.DictReader(source)
    fieldnames = reader.fieldnames

    with open(sys.argv[2], "w", newline="") as destination:
        writer = csv.DictWriter(destination, fieldnames=fieldnames)
        writer.writeheader()

        for row in reader:
            row["Vehicle type"] = row["Vehicle type"].upper()
            writer.writerow(row)
PY
"""),
    dag=dag
)

unzip_data >> [
    extract_data_from_csv,
    extract_data_from_tsv,
    extract_data_from_fixed_width
]

[
    extract_data_from_csv,
    extract_data_from_tsv,
    extract_data_from_fixed_width
] >> consolidate_data >> transform_data