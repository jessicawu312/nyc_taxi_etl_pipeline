"""
共用的失敗通知函式。放在dags/資料夾底下，讓其他DAG檔案可以直接import使用。

注意：這個檔案本身不是一個DAG（沒有建立DAG物件），Airflow掃描dags/資料夾
時雖然會解析這個檔案，但因為裡面沒有DAG，不會被當成一個排程項目顯示出來，
這是Airflow社群常見的做法：共用邏輯直接放在dags/底下的其他.py檔案，
用import的方式在各個DAG檔案裡引用。
"""

import os

import requests


def slack_alert_on_failure(context):
    """
    task失敗時會被Airflow自動呼叫的callback函式。
    用法：在DAG的default_args裡加上 "on_failure_callback": slack_alert_on_failure
    """
    webhook_url = os.environ.get("SLACK_WEBHOOK_URL")

    if not webhook_url:
        # 沒設定就跳過，不要讓「發通知失敗」這件事反過來讓task也跟著失敗
        print("未設定 SLACK_WEBHOOK_URL，略過發送Slack通知")
        return

    task_instance = context.get("task_instance")
    dag = context.get("dag")
    dag_id = dag.dag_id if dag else "unknown_dag"
    task_id = task_instance.task_id if task_instance else "unknown_task"
    logical_date = context.get("logical_date") or context.get("execution_date")
    log_url = task_instance.log_url if task_instance else ""

    message = {
        "text": (
            ":rotating_light: *Airflow Task 失敗*\n"
            f"*DAG*: `{dag_id}`\n"
            f"*Task*: `{task_id}`\n"
            f"*對應日期*: {logical_date}\n"
            f"*Log連結*: {log_url}"
        )
    }

    try:
        response = requests.post(webhook_url, json=message, timeout=10)
        response.raise_for_status()
        print("已發送Slack失敗通知")
    except Exception as e:
        # 通知本身失敗，只印出來，不要讓這個callback的錯誤影響到主流程
        print(f"發送Slack通知時發生錯誤：{e}")