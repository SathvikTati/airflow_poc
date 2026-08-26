FROM apache/airflow:3.1.8

ENV PYTHONPATH=/opt/project \
    ETL_PROJECT_ROOT=/opt/project \
    PIP_DISABLE_PIP_VERSION_CHECK=1

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /opt/project