from airflow import DAG 
from datetime import datetime
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.http.operators.http import SimpleHttpOperator
import json
from airflow.operators.python import PythonOperator
from pandas import json_normalize


# create function to process users as fourth task
def _process_user(ti):
    user = ti.xcom_pull(task_ids = "extract_user")
    user = user['results'][0]
    processed_user = json_normalize({
        'first_name': user['name']['first'],
        'last_name': user['name']['last'],
        'country': user['location']['country'],
        'username': user['login']['username'],
        'password': user['login']['password'],
        'email': user['email']
    }) 
    processed_user.to_csv('/tmp/process_user.csv', index=False, header = False)

# create a function for fifth task 
def _store_user():
    hook = PostgresHook(postgres_conn_id = 'postgres')
    hook.copy_expert(
        sql = "COPY users from stdin with DELIMITER as ','",
        filename = '/tmp/process_user.csv'
    )


with DAG('user_processing', start_date=datetime(2025,4,4), catchup = False) as dag:
    # first task is to create a connection with postgres sql and create a table.
    create_table = PostgresOperator(task_id = 'create_table',
                                    postgres_conn_id = 'postgres',
                                    sql = '''CREATE TABLE IF NOT EXISTS users 
                                    (firstname TEXT NOT NULL,
                                    lastname TEXT NOT NULL,
                                    country TEXT NOT NULL,
                                    username TEXT NOT NULL,
                                    password TEXT NOT NULL,
                                    email TEXT NOT NULL);'''
                                    )

    # second task is to call and API and check if it's available or not.
    # first go to airflow and create a connection for HTTP requests.
    # Name: user_api
    # Connection type: HTTP
    # Host: https://randomuser.me/
    is_api_available = HttpSensor(
        task_id='is_api_available',
        http_conn_id='user_api',
        endpoint='api/',
        # method='GET',
        # poke_interval=5,
        # timeout=60,
        # retry_delay=timedelta(seconds=10),
        # dag=dag
    )

    # third task is to fetch data from the API and and extract user.
    extract_user = SimpleHttpOperator(
        task_id='extract_user',
        http_conn_id='user_api',
        endpoint='api/',
        method='GET',
        response_filter=lambda response: json.loads(response.text),
        log_response=True
        # body='',
        # headers={'Content-Type': 'application/json'},
        # response_type='json',
        # xcom_push=True,
        # dag=dag

    )

    # fourth task is to process the extracted users
    process_user = PythonOperator(
        task_id='process_user',
        python_callable=_process_user,
        # op_kwargs={'users': extract_user.output},
        # dag=dag
    )

    # fifth task is to insert the processed users into the postgres table.
    store_user = PythonOperator(
        task_id='store_user',
        python_callable=_store_user,
    )


    # creating dependencies
    # these dependencies are used to create arrows among the task nodes to tell dag about the schedule order.
    # these below are task names not task_ids, keep a note.
    create_table >> is_api_available >> extract_user >> process_user >> store_user







