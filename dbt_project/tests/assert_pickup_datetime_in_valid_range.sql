-- singular test：針對特定業務規則寫的一次性測試，不像generic test那樣
-- 設計成可以重複套用在不同model/欄位上。
--
-- 這個test驗證：staging層裡不應該存在pickup_datetime超出2024年1-3月
-- 範圍的資料。還記得raw層那筆2002年的離譜資料嗎？stg_yellow_taxi_trips.sql
-- 裡已經用WHERE條件把它濾掉了，但「有沒有濾乾淨」不該只靠自己相信寫對了，
-- 這個test就是明確地把這個假設驗證一次，如果之後有人（或未來的自己）不小心
-- 改動了staging的過濾邏輯，這個test會抓到問題。
--
-- 跟generic test一樣的規則：這段SQL要回傳「違反規則的資料列」，
-- 回傳空結果代表test通過。

select *
from {{ ref('stg_yellow_taxi_trips') }}
where pickup_datetime < '2024-01-01'
   or pickup_datetime >= '2024-04-01'