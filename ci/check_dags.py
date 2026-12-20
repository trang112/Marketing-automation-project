"""CI check: every file in dags/ imports without errors and the expected DAGs exist.
Runs inside the project's Airflow image (see .github/workflows/ci.yml). No .env and no
credentials are needed: the DAG files only read them when a task runs.
"""
import sys
from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

DAGS_FOLDER = Path(__file__).resolve().parents[1] / "dags"
EXPECTED = {
    "ads_combined_ingest_transform": "20 7 * * *",
    "firebase_ingest_transform": "30 7 * * *",
    "ops_monitoring": "30 8 * * *",
}

bag = DagBag(dag_folder=str(DAGS_FOLDER))
problems = []

# 1. Import errors (syntax error, missing library, wrong import path...)
for file, error in bag.import_errors.items():
    problems.append(f"Import error in {file}:\n{error}")

# 2. Each expected DAG exists, with its schedule, a failure alert and no catchup
for dag_id, schedule in EXPECTED.items():
    dag = bag.dags.get(dag_id)
    if dag is None:
        problems.append(f"{dag_id}: DAG not found")
        continue
    print(f"{dag_id}: {len(dag.tasks)} tasks, schedule {dag.schedule}")
    if str(dag.schedule) != schedule:
        problems.append(f"{dag_id}: schedule is {dag.schedule}, expected {schedule}")
    if dag.catchup:
        problems.append(f"{dag_id}: catchup must be False")
    if not dag.on_failure_callback and not dag.default_args.get("on_failure_callback"):
        problems.append(f"{dag_id}: no on_failure_callback (Discord alert)")

# 3. No unexpected DAG (e.g. a ghost DAG after a rename)
for dag_id in set(bag.dags) - set(EXPECTED):
    problems.append(f"{dag_id}: unexpected DAG, add it to EXPECTED in ci/check_dags.py")

if problems:
    print("\n".join(problems))
    sys.exit(1)
print(f"OK: {len(bag.dags)} DAGs, no import errors")
