from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
 
from datetime import datetime
 
def _t1(ti): #this is the task id which operator is created to run the task
    ti.xcom_push(key='my_key', value=42)
    
 
def _t2(ti):
    ti.xcom_pull(key='my_key', task_ids = 't2')

def _branch(ti):  # ti is the task_id of the task in which _branch is called from.
    value = ti.xcom_pull(key='my_key', task_ids='t1')
    if value == 42:
        return 't2'
    else:
        return 't3'
 
with DAG("xcom_dag", start_date=datetime(2022, 1, 1), 
    schedule_interval='@daily', catchup=False) as dag:
 
    t1 = PythonOperator(
        task_id='t1',
        python_callable=_t1
    )
 
    t2 = PythonOperator(
        task_id='t2',
        python_callable=_t2
    )
 
    t3 = BashOperator(
        task_id='t3',
        bash_command="echo ''"
    )
    t4 = BashOperator(
        task_id='t4',
        bash_command="echo ''",
        trigger_rule='all_done'
    )
    branch = BranchPythonOperator(
        task_id='branch',
        python_callable=_branch
    )
 
    t1 >> branch >> [t2 , t3] >> t4