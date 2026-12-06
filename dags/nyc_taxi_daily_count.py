"""
查詢 source-db 裡「這次執行對應那一天」的資料筆數

核心概念：
    Airflow 每次執行一個 DAG，都會有一個對應的「這次是在處理哪一天」的日期，
    叫做 logical_date（舊版Airflow叫execution_date，觀念一樣）。
    這不是「現在的日期」，而是「這次run負責的那個時間區段」，
    這也是為什麼可以用 backfill 補跑過去的日期 —— 每一次補跑，
    logical_date 就是對應被補跑的那一天，程式碼完全不用改。
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from common_alerts import slack_alert_on_failure


def count_trips_for_day(logical_date, **context):
    """
    查詢 source-db，算出 logical_date 這一天有幾筆上車紀錄。

    這個函式故意寫成「獨立函式」而不是直接把SQL寫在DAG檔案最外層，
    這樣之後要幫它寫單元測試、或是要複用這段查詢邏輯到別的DAG，都比較方便。
    """
    import os

    import psycopg2

    # 這次要處理的那一天，範圍是 [當天00:00:00, 隔天00:00:00)
    day_start = logical_date.strftime("%Y-%m-%d")
    day_end = (logical_date + timedelta(days=1)).strftime("%Y-%m-%d")

    conn = psycopg2.connect(
        host=os.environ.get("TAXI_DB_HOST", "source-db"),
        port=os.environ.get("TAXI_DB_PORT", 5432),
        user="taxi_user",
        password="taxi_pass",
        dbname="nyc_taxi_source",
    )

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM yellow_taxi_trips
                WHERE tpep_pickup_datetime >= %s
                  AND tpep_pickup_datetime < %s
                """,
                (day_start, day_end),
            )
            count = cur.fetchone()[0]
    finally:
        conn.close()

    print(f"[{day_start}] 這一天共有 {count:,} 筆上車紀錄")

    # 用 XCom 把結果傳出去，之後其他 task 可以取用這個數字
    # （例如之後要判斷「今天資料是不是異常地少，代表資料源可能有問題」）
    return count


with DAG(
    dag_id="nyc_taxi_daily_count",
    description="查詢NYC Taxi資料，算出每天的上車筆數（第一個練習用DAG）",
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 3, 31),
    schedule_interval="@daily",
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": slack_alert_on_failure,
    },
    tags=["nyc-taxi"],
) as dag:

    count_daily_trips = PythonOperator(
        task_id="count_daily_trips",
        python_callable=count_trips_for_day,
    )