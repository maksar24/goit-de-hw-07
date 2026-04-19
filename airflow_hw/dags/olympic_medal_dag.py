from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.sensors.sql import SqlSensor

from datetime import datetime
import random
import time


def pick_medal():
    medal = random.choice(['Bronze', 'Silver', 'Gold'])
    return medal

def branch_func(ti):
    medal = ti.xcom_pull(task_ids='pick_medal')

    if medal == 'Bronze':
        return 'calc_Bronze'
    elif medal == 'Silver':
        return 'calc_Silver'
    else:
        return 'calc_Gold'

def delay_func():
    time.sleep(35)  # 35 сек → сенсор впаде (для демонстрації)

with DAG(
    dag_id='olympic_medal_dag',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=['hw_airflow']
) as dag:

    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres_default',
        sql="""
        CREATE TABLE IF NOT EXISTS medal_counts (
            id SERIAL PRIMARY KEY,
            medal_type VARCHAR(10),
            count INT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
    )

    pick_medal_task = PythonOperator(
        task_id='pick_medal',
        python_callable=pick_medal
    )

    pick_medal_task_branch = BranchPythonOperator(
        task_id='pick_medal_task',
        python_callable=branch_func
    )

    calc_Bronze = PostgresOperator(
        task_id='calc_Bronze',
        postgres_conn_id='postgres_default',
        sql="""
        INSERT INTO medal_counts (medal_type, count)
        SELECT 'Bronze', COUNT(*)
        FROM public.athlete_event_results
        WHERE medal = 'Bronze';
        """
    )

    calc_Silver = PostgresOperator(
        task_id='calc_Silver',
        postgres_conn_id='postgres_default',
        sql="""
        INSERT INTO medal_counts (medal_type, count)
        SELECT 'Silver', COUNT(*)
        FROM public.athlete_event_results
        WHERE medal = 'Silver';
        """
    )

    calc_Gold = PostgresOperator(
        task_id='calc_Gold',
        postgres_conn_id='postgres_default',
        sql="""
        INSERT INTO medal_counts (medal_type, count)
        SELECT 'Gold', COUNT(*)
        FROM public.athlete_event_results
        WHERE medal = 'Gold';
        """
    )

    generate_delay = PythonOperator(
        task_id='generate_delay',
        python_callable=delay_func,
        trigger_rule='none_failed_min_one_success'
    )

    check_for_correctness = SqlSensor(
        task_id='check_for_correctness',
        conn_id='postgres_default',
        sql="""
        SELECT 1
        FROM medal_counts
        WHERE NOW() - created_at < INTERVAL '30 seconds'
        ORDER BY created_at DESC
        LIMIT 1;
        """,
        poke_interval=5,
        timeout=40,
        mode='poke'
    )

    create_table >> pick_medal_task >> pick_medal_task_branch

    pick_medal_task_branch >> calc_Bronze
    pick_medal_task_branch >> calc_Silver
    pick_medal_task_branch >> calc_Gold

    calc_Bronze >> generate_delay
    calc_Silver >> generate_delay
    calc_Gold >> generate_delay

    generate_delay >> check_for_correctness