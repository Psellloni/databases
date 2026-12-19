from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from hotel_analytics import (
    check_query_result,
    prepare_data,
    query_1_stay_duration,
    query_2_cancellations_2025,
    query_3_lead_time,
    query_4_revenue_pivot,
    query_5_repeated_guests,
    query_6_daily_occupancy,
)

def report_final_status(**context):
    task_ids = [
        "query_1", "query_2", "query_3", "query_4", "query_5", "query_6",
        "check_query_1", "check_query_2", "check_query_3", "check_query_4",
        "check_query_5", "check_query_6",
    ]
    dag_run = context["dag_run"]
    failed = []
    for task_id in task_ids:
        task_instance = dag_run.get_task_instance(task_id)
        if task_instance is None or task_instance.state != "success":
            failed.append(task_id)
    if failed:
        raise RuntimeError("DAG завершился неуспешно. Проблемные задачи: " + ", ".join(failed))
    print("DAG успешно выполнен: подготовка, все запросы и проверки завершены.")


with DAG(
    dag_id="hotel_bookings_daily_analytics",
    description="Ежедневная PySpark-аналитика бронирований отеля",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["hotel", "pyspark", "analytics"],
) as dag:
    prepare = PythonOperator(task_id="prepare_data", python_callable=prepare_data)

    queries = [
        PythonOperator(task_id="query_1", python_callable=query_1_stay_duration),
        PythonOperator(task_id="query_2", python_callable=query_2_cancellations_2025),
        PythonOperator(task_id="query_3", python_callable=query_3_lead_time),
        PythonOperator(task_id="query_4", python_callable=query_4_revenue_pivot),
        PythonOperator(task_id="query_5", python_callable=query_5_repeated_guests),
        PythonOperator(task_id="query_6", python_callable=query_6_daily_occupancy),
    ]

    checks = [
        PythonOperator(
            task_id=f"check_query_{number}",
            python_callable=check_query_result,
            op_args=[f"query_{number}"],
        )
        for number in range(1, 7)
    ]

    final_status = PythonOperator(
        task_id="report_final_status",
        python_callable=report_final_status,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    prepare >> queries
    for query, check in zip(queries, checks):
        query >> check
    checks >> final_status
