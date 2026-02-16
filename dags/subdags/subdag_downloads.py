from airflow import DAG
from airflow.operators.bash import BashOperator
 
from datetime import datetime

def subdag_downloads(parent_dag_id, child_dag_id, args):
    with DAG(f'{parent_dag_id}.{child_dag_id}', start_date=args['start_date'],
             catchup=args['catchup']
             ) as dag:
        download_a = BashOperator(
        task_id='download_a',
        bash_command='sleep 10'
        )
 
        download_b = BashOperator(
        task_id='download_b',
        bash_command='sleep 10'
        )
 
        download_c = BashOperator(
        task_id='download_c',
        bash_command='sleep 10'
        )
    return dag