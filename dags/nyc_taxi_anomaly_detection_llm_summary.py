"""
對 fct_hourly_trip_stats 做 z-score 異常偵測，
針對抓出來的異常時段呼叫 Claude 生成一句話摘要，寫回 Snowflake。

跟前兩個DAG的關鍵差異：
    nyc_taxi_daily_count / nyc_taxi_extract_load_snowflake 都是「每天處理一天」，
    用backfill模擬過去每一天的執行。這個DAG不一樣——z-score需要對照整個
    資料集的分佈才有意義，不能切成一天一天算，所以這裡是「手動觸發一次，
    處理整張mart表」，schedule_interval設成None，不用backfill。

z-score分組邏輯：
    按照 (is_weekend, hour_of_day) 分組計算基準線，不是全部混在一起算。
    這是根據實際資料觀察得出的設計：平日呈現通勤雙峰（早尖峰+晚尖峰），
    週末則轉移到深夜時段，兩種模式完全不同，如果不分組，深夜的週末
    高峰會被誤判成「異常」，因為那本來就是週末的正常模式。
"""

import os
from datetime import datetime

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from common_alerts import slack_alert_on_failure

Z_SCORE_THRESHOLD = 2.5  # 絕對值超過這個門檻視為異常，可以之後依實際結果調整


def _get_snowflake_connection(schema="DBT_DEV"):
    import snowflake.connector

    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "NYC_TAXI_ANALYTICS"),
        schema=schema,
    )


def detect_anomalies(**context):
    conn = _get_snowflake_connection()
    try:
        df = pd.read_sql("SELECT * FROM fct_hourly_trip_stats", conn)
    finally:
        conn.close()

    df.columns = [c.lower() for c in df.columns]

    # 分組計算z-score：「平日的09:00」只跟其他「平日的09:00」互相比較
    df["trip_count_zscore"] = df.groupby(["is_weekend", "hour_of_day"])["trip_count"].transform(
        lambda x: (x - x.mean()) / x.std()
    )

    anomalies = df[df["trip_count_zscore"].abs() > Z_SCORE_THRESHOLD].copy()
    print(f"共掃描 {len(df):,} 筆小時資料，發現 {len(anomalies)} 筆異常（|z-score| > {Z_SCORE_THRESHOLD}）")

    if anomalies.empty:
        return []

    # 轉成可以放進XCom的格式。XCom設計上適合小量資料，異常筆數通常是
    # 個位數到幾十筆的規模，遠小於原始千萬筆資料，這裡用XCom沒有問題
    # （對比之前extract那個DAG，那邊資料量太大，才刻意避免用XCom傳遞）
    records = anomalies[
        ["pickup_hour", "pickup_date", "hour_of_day", "day_of_week",
         "is_weekend", "trip_count", "trip_count_zscore"]
    ].astype(str).to_dict(orient="records")

    return records


def generate_summaries_and_write(**context):
    ti = context["ti"]
    anomalies = ti.xcom_pull(task_ids="detect_anomalies")

    if not anomalies:
        print("沒有偵測到異常，不需要呼叫LLM，任務結束")
        return

    import anthropic

    client = anthropic.Anthropic(api_key=os.environ["ANTHROPIC_API_KEY"])

    # 目前可用的模型名稱請參考 https://docs.anthropic.com/en/docs/about-claude/models
    model_name = os.environ.get("ANTHROPIC_MODEL", "claude-sonnet-5-5")

    results = []
    for row in anomalies:
        day_type = "週末" if row["is_weekend"] == "True" else "平日"
        prompt = (
            "以下是一筆NYC計程車每小時上車量的異常偵測結果，"
            "用一句繁體中文話簡短說明這筆異常，不要加開場白或客套話：\n"
            f"時間：{row['pickup_hour']}（{row['day_of_week']}，{day_type}）\n"
            f"該小時上車量：{row['trip_count']}\n"
            f"z-score：{float(row['trip_count_zscore']):.2f}"
        )

        message = client.messages.create(
            model=model_name,
            max_tokens=150,
            messages=[{"role": "user", "content": prompt}],
        )
        summary = message.content[0].text.strip()

        row["llm_summary"] = summary
        results.append(row)
        print(f"[{row['pickup_hour']}] {summary}")

    result_df = pd.DataFrame(results)
    result_df.columns = [c.upper() for c in result_df.columns]

    conn = _get_snowflake_connection()
    try:
        from snowflake.connector.pandas_tools import write_pandas

        # 這裡用overwrite=True：因為每次重跑這個DAG，都是針對「當下整張
        # mart表」重新算一次異常，用全新結果整批覆蓋比較合理，不會有
        # 「舊異常紀錄跟新異常紀錄混在一起、分不清楚是哪次跑出來的」的問題
        success, n_chunks, n_rows, _ = write_pandas(
            conn,
            result_df,
            table_name="ANOMALY_SUMMARY",
            auto_create_table=True,
            overwrite=True,
        )
        print(f"成功寫入 {n_rows} 筆異常摘要到 Snowflake")
    finally:
        conn.close()


with DAG(
    dag_id="nyc_taxi_anomaly_detection_llm_summary",
    description="對mart層資料做z-score異常偵測，並呼叫Claude生成摘要",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  # 不用排程，手動觸發即可，因為是對整張表做一次性分析
    catchup=False,
    default_args={"owner": "airflow", "retries": 1, "on_failure_callback": slack_alert_on_failure},
    tags=["nyc-taxi", "anomaly-detection", "llm"],
) as dag:

    detect = PythonOperator(
        task_id="detect_anomalies",
        python_callable=detect_anomalies,
    )

    summarize_and_write = PythonOperator(
        task_id="generate_summaries_and_write",
        python_callable=generate_summaries_and_write,
    )

    detect >> summarize_and_write