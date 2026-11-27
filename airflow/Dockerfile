FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends git libpq-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Create an isolated Python 3.11 virtualenv for dbt-postgres & SQLAlchemy 2.x
# so project dependencies never conflict with Airflow's internal SQLAlchemy 1.4 pin.
RUN python -m venv /opt/airflow/recon_venv \
    && chown -R airflow:0 /opt/airflow/recon_venv

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN /opt/airflow/recon_venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/airflow/recon_venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
