-- intermediate層的職責：從staging的乾淨明細資料，做業務邏輯層面的聚合，
-- 這裡是「每小時」的顆粒度（grain），是之後z-score異常偵測會直接架在
-- 這個model上面的基礎資料。

-- 已知的限制（先記錄，之後接異常偵測那週要處理）：
--   之前發現機場行程（rate_code_id=2,3）的車資/距離明顯高於一般市區行程，
--   如果不分開統計，機場班機多的時段容易被誤判成「異常」。這一版先不分,
--   等做z-score異常偵測時，再評估是否要拆分成「整體」跟「排除機場後」
--   兩個版本一起比較。

with trips as (

    select * from {{ ref('stg_yellow_taxi_trips') }}

),

hourly_stats as (

    select
        date_trunc('hour', pickup_datetime) as pickup_hour,
        cast(date_trunc('day', pickup_datetime) as date) as pickup_date,
        count(*) as trip_count,
        avg(trip_distance) as avg_trip_distance,
        avg(fare_amount) as avg_fare_amount,
        avg(total_amount) as avg_total_amount,
        sum(total_amount) as total_revenue

    from trips

    group by 1, 2

)

select * from hourly_stats
order by pickup_hour