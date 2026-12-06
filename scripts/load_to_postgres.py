"""
把下載好的 NYC Taxi parquet 檔案讀進來，做基本檢查，寫進 Postgres

用法：
    python load_to_postgres.py

前置需求：
    pip install pandas pyarrow sqlalchemy psycopg2-binary

注意：這個腳本模擬的是「地端系統本來就有這些資料」的情境，
所以是一次性把資料匯入 source-db，之後 Airflow 才會去「查詢」這個資料庫，
而不是每次都重新匯入 parquet。這一步只需要成功跑過一次。
"""

import glob
import os

import pandas as pd
from sqlalchemy import create_engine

DATA_DIR = "data"
TABLE_NAME = "yellow_taxi_trips"

# 之後 Airflow 會用 pickup_datetime 做「每天切一片」的增量查詢邏輯，
# 所以這個欄位一定要確保型別是正確的 timestamp，不能是字串
DATETIME_COLUMNS = ["tpep_pickup_datetime", "tpep_dropoff_datetime"]

# 這幾欄位是後續 dbt/異常偵測會用到的核心欄位，會做基本合理性檢查
NUMERIC_COLUMNS_TO_CHECK = ["trip_distance", "fare_amount", "passenger_count"]

# host/port 從環境變數讀，這樣同一份code：
#   - 在 Docker 容器裡跑：docker-compose.yml 會設定 DB_HOST=source-db, DB_PORT=5432
#   - 你自己在本機直接用 python 跑（不透過容器）：沒設環境變數就會用預設值，
#     對應到 docker-compose.yml 裡對外開放的 5433 port
DB_CONFIG = {
    "user": "taxi_user",
    "password": "taxi_pass",
    "host": os.environ.get("DB_HOST", "localhost"),
    "port": int(os.environ.get("DB_PORT", 5433)),
    "database": "nyc_taxi_source",
}


def get_engine():
    url = (
        f"postgresql+psycopg2://{DB_CONFIG['user']}:{DB_CONFIG['password']}"
        f"@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"
    )
    return create_engine(url)


def load_and_check_parquet(filepath: str) -> pd.DataFrame:
    print(f"\n讀取 {filepath} ...")
    df = pd.read_parquet(filepath)
    print(f"  原始筆數：{len(df):,}")

    # 型別檢查：確保時間欄位是 datetime，不是字串
    for col in DATETIME_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    # 基本合理性檢查：這幾欄不該是負數或明顯離譜的值
    # 這裡先只做「看看有多少筆異常」的檢查並印出來，
    # 不在這一步就刪除資料，因為刪不刪是之後 dbt/資料品質那一步該做的決定，
    # 這一步的職責只是「忠實地把原始資料搬進資料庫」
    for col in NUMERIC_COLUMNS_TO_CHECK:
        if col in df.columns:
            negative_count = (df[col] < 0).sum()
            if negative_count > 0:
                print(f"  [提醒] {col} 有 {negative_count:,} 筆負值（先原樣保留，之後dbt再處理）")

    null_pickup = df["tpep_pickup_datetime"].isna().sum()
    if null_pickup > 0:
        print(f"  [提醒] tpep_pickup_datetime 有 {null_pickup:,} 筆是空值/格式錯誤")

    return df


def main():
    parquet_files = sorted(glob.glob(os.path.join(DATA_DIR, "*.parquet")))

    if not parquet_files:
        print(f"在 {DATA_DIR}/ 找不到任何 parquet 檔案，請先執行 download_taxi_data.py")
        return

    print(f"找到 {len(parquet_files)} 個檔案：{[os.path.basename(f) for f in parquet_files]}")

    engine = get_engine()

    for i, filepath in enumerate(parquet_files):
        df = load_and_check_parquet(filepath)

        # 第一個檔案用 replace（重新建表），後面的檔案用 append（累加進去）
        # 這樣重跑這個腳本時，資料不會無限重複累加
        write_mode = "replace" if i == 0 else "append"

        print(f"  寫入 Postgres 資料表 {TABLE_NAME}（模式：{write_mode}）...")
        df.to_sql(
            TABLE_NAME,
            engine,
            if_exists=write_mode,
            index=False,
            chunksize=50000,  # 分批寫入，避免單次資料量太大造成問題
        )
        print(f"  完成，已寫入 {len(df):,} 筆")

    # 最後確認一下資料庫裡總共有多少筆
    with engine.connect() as conn:
        result = conn.exec_driver_sql(f"SELECT COUNT(*) FROM {TABLE_NAME}")
        total = result.scalar()
        print(f"\n全部完成，{TABLE_NAME} 資料表目前共有 {total:,} 筆資料")


if __name__ == "__main__":
    main()