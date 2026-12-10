# Start from the official Airflow image and add our Python libraries.
FROM apache/airflow:3.1.5

COPY requirements.txt /requirements.txt

# Installing apache-airflow with the same version stops pip from
# accidentally upgrading or downgrading Airflow itself.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt