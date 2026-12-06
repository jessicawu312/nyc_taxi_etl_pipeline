"""
下載 NYC Yellow Taxi 三個月份的 parquet 檔案

用法：
    python download_taxi_data.py

會下載到 ./data/ 資料夾底下，每個月份一個檔案。
如果檔案已經存在就會跳過，不會重複下載（方便中斷後重跑）。
"""

import os
import urllib.request

DATA_DIR = "data"
MONTHS = ["2024-01", "2024-02", "2024-03"]
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{}.parquet"


def download_file(month: str):
    os.makedirs(DATA_DIR, exist_ok=True)
    filename = f"yellow_tripdata_{month}.parquet"
    filepath = os.path.join(DATA_DIR, filename)

    if os.path.exists(filepath):
        print(f"[跳過] {filename} 已存在")
        return

    url = BASE_URL.format(month)
    print(f"[下載中] {url}")
    try:
        urllib.request.urlretrieve(url, filepath)
        size_mb = os.path.getsize(filepath) / (1024 * 1024)
        print(f"[完成] {filename}（{size_mb:.1f} MB）")
    except Exception as e:
        print(f"[失敗] {filename}：{e}")
        # 下載失敗要把殘留的不完整檔案刪掉，避免之後誤用
        if os.path.exists(filepath):
            os.remove(filepath)


def main():
    print(f"準備下載 {len(MONTHS)} 個月份的資料到 ./{DATA_DIR}/\n")
    for month in MONTHS:
        download_file(month)
    print("\n全部處理完畢，請檢查 data 資料夾確認檔案都在。")


if __name__ == "__main__":
    main()