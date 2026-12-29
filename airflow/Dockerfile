# Use the official Apache Airflow 3 image as the base
FROM apache/airflow:3.3.2

# Copy the dbt requirements file to leverage Docker layer caching
COPY requirements-dbt.txt .

# Create an isolated virtual environment for dbt and install dependencies
RUN python -m venv /opt/airflow/dbt_venv && . /opt/airflow/dbt_venv/bin/activate && \
    pip install --no-cache-dir -r requirements-dbt.txt && deactivate

# Install Apache Airflow and Astronomer Cosmos
RUN pip install --no-cache-dir apache-airflow==3.3.2 astronomer-cosmos==1.16.1


