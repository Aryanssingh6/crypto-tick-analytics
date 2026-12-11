FROM apache/airflow:2.10.5-python3.11

USER airflow

COPY --chown=airflow:root requirements.txt /tmp/requirements.txt

RUN python -m venv /home/airflow/pipeline_venv

RUN /home/airflow/pipeline_venv/bin/pip install \
    --no-cache-dir \
    -r /tmp/requirements.txt

RUN /home/airflow/pipeline_venv/bin/pip check
