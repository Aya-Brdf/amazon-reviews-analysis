FROM apache/airflow:2.8.0-python3.8

USER airflow

RUN pip install --no-cache-dir \
    pymongo \
    apache-airflow-providers-mongo

RUN pip install kafka-python pymongo apache-airflow-providers-apache-kafka