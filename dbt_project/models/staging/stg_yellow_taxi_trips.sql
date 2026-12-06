-- staging層的職責：欄位改成小寫、有意義的命名，統一型別，
-- 排除已知的明顯異常資料。不做任何業務邏輯的計算或聚合，
-- 那些留給intermediate層處理。

with source as (

    select * from {{ source('raw', 'yellow_taxi_trips') }}

),

renamed as (

    select
        vendorid as vendor_id,
        tpep_pickup_datetime::timestamp as pickup_datetime,
        tpep_dropoff_datetime::timestamp as dropoff_datetime,
        passenger_count,
        trip_distance,
        ratecodeid as rate_code_id,
        pulocationid as pickup_location_id,
        dolocationid as dropoff_location_id,
        payment_type,
        fare_amount,
        tip_amount,
        total_amount,
        _loaded_at as loaded_at,
        _logical_date as logical_date

    from source

    -- 排除已知的資料異常：TLC原始資料集裡混入了極少數時間戳記
    -- 錯得離譜的紀錄（例如出現2002年的資料），這裡明確過濾掉，
    -- 只保留這批資料理論上該有的時間範圍（2024年1-3月）。
    -- 之後dbt test那週，會另外寫一個singular test驗證這個範圍
    -- 沒有被違反，而不是只靠這裡的WHERE條件默默把關。
    where tpep_pickup_datetime >= '2024-01-01'
      and tpep_pickup_datetime < '2024-04-01'

)

select * from renamed