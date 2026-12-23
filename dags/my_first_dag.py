from datetime import timedelta, datetime
import csv
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from pathlib import Path


base_dir = Path(__file__).resolve().parent #Path(__file__).resolve().parent finds the folder containing your DAG file.

input_file = base_dir / "agricultural_data.csv" #The / operator joins that folder with each filename.
extracted_file = base_dir / "extracted-data.csv"
transformed_file = base_dir / "transformed.csv"
output_file = base_dir / "data_for_analytics.csv"

def extract():
	print("Inside Extract")

	with open(input_file, "r", newline ="") as infile, \
		open(extracted_file, "w", newline="") as outfile:
		

		reader = csv.DictReader(infile)
		writer = csv.DictWriter(
			outfile, fieldnames=["crop", "yield_tonnes"]
		)

		writer.writeheader()

		for row in reader:
			writer.writerow({
				"crop": row["crop"],
				"yield_tonnes": row["yield_tonnes"],
				})

def transform():
	print("Inside Transform")
	with open(extracted_file, "r", newline="") as infile, \
		open(transformed_file, "w", newline="") as outfile:

		reader = csv.DictReader(infile)
		writer = csv.DictWriter(
			outfile, fieldnames = ["crop", "yield_tonnes"]
		)

		writer.writeheader()

		for row in reader:
			writer.writerow({
				"crop": row["crop"].upper(),
				"yield_tonnes": float(row["yield_tonnes"]),
			})

def load():
	print("Inside Load")

	with open(transformed_file, "r", newline = "") as infile, \
		open(output_file, "w", newline="") as outfile:

		reader = csv.DictReader(infile)
		writer = csv.DictWriter(
			outfile, fieldnames=["crop", "yield_tonnes"]
		)

		writer.writeheader()
		for row in reader:
			writer.writerow(row)

def check():
	print("Inside Check")

	with open(output_file, "r", newline="") as infile:
		reader = csv.DictReader(infile)
		rows = list(reader)

		if not rows:
			raise ValueError("Output CSV is empty")

		for row in rows:
			if not row["crop"]:
				raise ValueError("Missing crop name")

			if float(row["yield_tonnes"]) < 0:
                		raise ValueError("Negative crop yield")
	print(f"Check passed: {len(rows)} records")


default_args = {
	"owner": "abdoul",
	"start_date": datetime(2026, 12, 1),
	"retries": 1,
	"retry_delay": timedelta(minutes=5),
}

dag = DAG(
	dag_id="my-first-python-etl-dag",
	default_args=default_args,
	description="My first agricultural ETL pipeline",
	schedule="@daily",
	catchup=False,
)


execute_extract = PythonOperator(
	task_id="extract",
	python_callable=extract,
	dag=dag,
)

execute_transform = PythonOperator(
	task_id="transform",
	python_callable=transform,
	dag=dag,
)

execute_load = PythonOperator(
	task_id = "load",
	python_callable=load,
	dag=dag,
)

execute_check = PythonOperator(
	task_id="check",
	python_callable=check,
	dag=dag,
)

execute_extract >> execute_transform >> execute_load >> execute_check
