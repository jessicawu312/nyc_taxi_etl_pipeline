-- mart層的職責：把intermediate層的聚合結果，加上分析時會用到的
-- 描述性欄位（可讀性、分類標記），整理成「可以直接拿來用」的最終表。
--
-- 這裡加的 day_of_week / is_weekend 欄位，不只是為了好看，是刻意
-- 為了下一步異常偵測做準備：同樣是「凌晨車次暴增」，發生在週六
-- 可能只是正常的夜生活尖峰，發生在平日就更值得標記成異常，
-- 之後Airflow那邊做z-score判斷時，可以依照這幾個欄位分組計算，
-- 而不是把所有日子混在一起比較。

with hourly_stats as (

    select * from {{ ref('int_hourly_trip_stats') }}

),

enriched as (

    select
        pickup_hour,
        pickup_date,
        extract(hour from pickup_hour) as hour_of_day,
        dayname(pickup_date) as day_of_week,
        -- Snowflake的DAYOFWEEK預設 0=Sunday, 6=Saturday
        case
            when dayofweek(pickup_date) in (0, 6) then true
            else false
        end as is_weekend,
        trip_count,
        avg_trip_distance,
        avg_fare_amount,
        avg_total_amount,
        total_revenue

    from hourly_stats

)

select * from enriched
order by pickup_hour