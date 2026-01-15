from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Project directory
PROJECT_DIR = '/Users/chimaojini/Documents/optiride_eetl'
PYTHON_PATH = '/Users/chimaojini/airflow_env/bin/python'

# DAG settings
default_args = {
    'owner': 'chima',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Create DAG
dag = DAG(
    'optiride_etl',
    default_args=default_args,
    description='NYC Bike and Weather ETL Pipeline',
    schedule='0 * * * *',  # Every hour - FIXED: changed from schedule_interval
    start_date=datetime(2024, 1, 1),
    catchup=False,
)

# Task 1: Extract
extract = BashOperator(
    task_id='extract',
    bash_command=f'cd {PROJECT_DIR} && {PYTHON_PATH} extract.py',
    dag=dag,
)

# Task 2: Transform
transform = BashOperator(
    task_id='transform',
    bash_command=f'cd {PROJECT_DIR} && {PYTHON_PATH} transform.py',
    dag=dag,
)

# Task 3: Load
load = BashOperator(
    task_id='load',
    bash_command=f'cd {PROJECT_DIR} && {PYTHON_PATH} load.py',
    dag=dag,
)

# Order: extract → transform → load
extract >> transform >> load