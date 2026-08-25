FROM apache/airflow:3.0.4

# The ETL framework lives on the PYTHONPATH as a set of top-level packages
# (config, connectors, extract, transform, load, etl, utils).
ENV PYTHONPATH=/opt/project \
    ETL_PROJECT_ROOT=/opt/project \
    PIP_DISABLE_PIP_VERSION_CHECK=1

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /opt/project
