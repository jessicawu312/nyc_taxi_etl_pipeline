FROM python:3.11-slim

WORKDIR /dbt

# 裝git是為了讓 `dbt debug` 的檢查項目全部通過（dbt支援從git安裝套件，
# 例如之後如果想用dbt_utils這類常用套件會用到），現階段沒有它也完全
# 不影響連線Snowflake、跑model，是可有可無的，順手裝起來比較乾淨
RUN apt-get update && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["dbt", "--version"]