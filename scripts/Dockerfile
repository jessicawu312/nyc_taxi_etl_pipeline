# 這個 image 專門用來跑 download/load 這類一次性的資料處理腳本
# 之後 Airflow 會用另外的 image（官方 apache/airflow），不會共用這個

FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# 預設不執行任何指令，實際要跑哪支腳本由 docker-compose 或 docker run 時指定
# 這樣同一個 image 可以彈性拿來跑 download_taxi_data.py 或 load_to_postgres.py
CMD ["python", "--version"]