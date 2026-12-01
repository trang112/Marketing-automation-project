import os
from pathlib import Path

from google.cloud import bigquery
from dotenv import load_dotenv
from decimal import Decimal

load_dotenv(Path(__file__).resolve().parents[2] / ".env")

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "")
LOCATION   = os.environ.get("BQ_LOCATION", "US")
SCHEMA_DIR = Path(__file__).resolve().parents[1] / "schemas"     # dags/schemas/*.json


def get_client():
    """Create a BigQuery client for our own project. Credentials come from GOOGLE_APPLICATION_CREDENTIALS."""
    if PROJECT_ID == "":
        raise RuntimeError("missing GCP_PROJECT_ID -> check file .env")
    return bigquery.Client(project=PROJECT_ID, location=LOCATION)


def load_df(df, dataset, table, schema_file="ads_bronze.json"):
    """Load a DataFrame into one table per report_date: {table}_YYYYMMDD (e.g. ads_meta_20261128).
    Each daily table is replaced (WRITE_TRUNCATE). The schema comes from dags/schemas/{schema_file};
    the load fails if the DataFrame has missing or extra columns. The dataset is created if it does not exist.
    """
    if df.empty:
        raise ValueError(f"No rows to load into {dataset}.{table}")

    client = get_client()
    client.create_dataset(f"{PROJECT_ID}.{dataset}", exists_ok=True)   # first run creates it, then does nothing
    schema = client.schema_from_json(SCHEMA_DIR / schema_file)

    columns = [f.name for f in schema]
    missing, extra = set(columns) - set(df.columns), set(df.columns) - set(columns)
    if missing or extra:
        raise ValueError(f"{table}: columns differ from {schema_file}: "
                         f"missing {sorted(missing)}, extra {sorted(extra)}")

    df = df.copy()
    for f in schema:
        if f.field_type == "NUMERIC":                              # float -> Decimal (2 decimals)
            df[f.name] = df[f.name].round(2).map(lambda x: Decimal(str(x)))

    total = 0
    for day, df_day in df.groupby("report_date"):
        suffix = str(day).replace("-", "")                         # '2026-11-28' -> '20261128'
        table_id = f"{PROJECT_ID}.{dataset}.{table}_{suffix}"
        job_config = bigquery.LoadJobConfig(
            schema=schema,                                         # always use the schema file
            write_disposition="WRITE_TRUNCATE",                    # replace only this day's table
        )
        job = client.load_table_from_dataframe(df_day, table_id, job_config=job_config)
        job.result()
        print(f"Loaded {job.output_rows} rows into {dataset}.{table}_{suffix}")
        total += job.output_rows
    return total


def run_sql(sql, labels=None):
    """Run a SQL statement (MERGE, CREATE, SELECT...) and wait for it. Return the job."""
    client = get_client()
    job_config = bigquery.QueryJobConfig(labels=labels or {})
    job = client.query(sql, job_config=job_config)
    job.result()
    return job

if __name__ == "__main__":
    # Quick check of the schema file (no BigQuery call): python3 -m load.load from dags/
    for f in get_client().schema_from_json(SCHEMA_DIR / "ads_bronze.json"):
        print(f"{f.name:<16}{f.field_type:<11}{f.mode}")


