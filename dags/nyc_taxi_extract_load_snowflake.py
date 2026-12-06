"""
查詢 source-db 裡「這次執行對應那一天」的完整資料，
真正寫進 Snowflake 的 raw schema。

跟第一版（nyc_taxi_daily_count.py）的差異：
    第一版只是SELECT COUNT(*)驗證查詢邏輯，這一版是抓「完整那一天的所有欄位資料」，
    並且用 write_pandas 寫進 Snowflake，這才是真正的「抽取與載入」。

設計上的取捨（值得記錄，之後面試可能被問到）：
    這裡刻意把「查詢Postgres」跟「寫入Snowflake」合併在同一個task裡，
    而不是拆成兩個task用XCom傳遞資料。原因是XCom設計上是給小型資料
    （狀態、少量數值）用的，不適合拿來傳遞整份DataFrame這種大資料量，
    硬要這樣做效能會很差、甚至可能讓Airflow metadata db爆掉。
    真正實務上如果要拆成多個task，會讓中間資料寫到一個共用的暫存位置
    （例如GCS/S3的暫存路徑），而不是透過XCom傳遞。
"""

import os
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from common_alerts import slack_alert_on_failure
from sqlalchemy import create_engine


def extract_and_load_to_snowflake(logical_date, **context):
    import snowflake.connector
    from snowflake.connector.pandas_tools import write_pandas

    day_start = logical_date.strftime("%Y-%m-%d")
    day_end = (logical_date + timedelta(days=1)).strftime("%Y-%m-%d")

    # ── 第一步：從 source-db 查出這一天的完整資料 ──
    pg_engine = create_engine(
        "postgresql+psycopg2://taxi_user:taxi_pass"
        f"@{os.environ.get('TAXI_DB_HOST', 'source-db')}:{os.environ.get('TAXI_DB_PORT', 5432)}"
        "/nyc_taxi_source"
    )

    df = pd.read_sql(
        """
        SELECT *
        FROM yellow_taxi_trips
        WHERE tpep_pickup_datetime >= %(day_start)s
          AND tpep_pickup_datetime < %(day_end)s
        """,
        pg_engine,
        params={"day_start": day_start, "day_end": day_end},
    )

    print(f"[{day_start}] 從 source-db 查到 {len(df):,} 筆")

    if df.empty:
        print(f"[{day_start}] 這一天沒有資料，跳過寫入 Snowflake")
        return 0

    # Snowflake 預設欄位名稱是大寫，這裡統一轉換，避免之後dbt對欄位名稱時產生困惑
    df.columns = [c.upper() for c in df.columns]

    # 重要：pandas 的 datetime 欄位底層是用奈秒數字儲存，如果直接丟給
    # write_pandas，它有時候會把型別誤判成 NUMBER，寫進 Snowflake 會變成
    # 一長串像 1704070675000000000 這樣的數字，不是我們要的 TIMESTAMP。
    # 這裡先明確轉成字串格式，讓 write_pandas 能正確推斷成 TIMESTAMP。
    datetime_columns = ["TPEP_PICKUP_DATETIME", "TPEP_DROPOFF_DATETIME"]
    for col in datetime_columns:
        if col in df.columns:
            df[col] = df[col].dt.strftime("%Y-%m-%d %H:%M:%S")

    # 加一個欄位記錄「這是哪次DAG run處理進來的」，方便之後追蹤資料來源、
    # 也方便之後如果重跑同一天，能用這個欄位分辨新舊批次
    df["_LOADED_AT"] = datetime.utcnow()
    df["_LOGICAL_DATE"] = day_start

    # ── 第二步：寫進 Snowflake ──
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "NYC_TAXI_ANALYTICS"),
        schema=os.environ.get("SNOWFLAKE_SCHEMA", "RAW"),
    )

    try:
        success, n_chunks, n_rows, _ = write_pandas(
            conn,
            df,
            table_name="YELLOW_TAXI_TRIPS",
            auto_create_table=True,  # 表不存在的話自動建立，第一次執行時會用到
            overwrite=False,          # 不要覆蓋既有資料，是用append的方式累加進去
        )
        print(f"[{day_start}] 成功寫入 Snowflake：{n_rows:,} 筆")
    finally:
        conn.close()

    return n_rows


with DAG(
    dag_id="nyc_taxi_extract_load_snowflake",
    description="把NYC Taxi每日資料從Postgres抽取並載入Snowflake raw層",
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
    tags=["nyc-taxi", "snowflake"],
) as dag:

    extract_load = PythonOperator(
        task_id="extract_and_load_to_snowflake",
        python_callable=extract_and_load_to_snowflake,
    )