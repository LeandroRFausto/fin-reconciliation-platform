FROM apache/airflow:2.10.5-python3.12

USER airflow
RUN pip install --no-cache-dir \
    apache-airflow-providers-google==10.26.0 \
    apache-airflow-providers-databricks==6.13.0 \
    google-cloud-secret-manager==2.22.0 \
    requests==2.32.3
