FROM apache/airflow:3.3.2

COPY requirements.txt /requirements.txt

# Libraries installed the way the official docs recommend:
# - Pin "apache-airflow==${AIRFLOW_VERSION}" so pip never upgrades/downgrades Airflow.
# - Use the constraints file for this Airflow version + the image's Python version.
# (AIRFLOW_VERSION is set in the base image.)
RUN PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" \
    && pip install --no-cache-dir \
        "apache-airflow==${AIRFLOW_VERSION}" \
        -r /requirements.txt \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
