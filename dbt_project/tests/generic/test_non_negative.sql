{% test non_negative(model, column_name) %}
-- 自訂generic test：驗證某個欄位的值都不應該是負數。
-- dbt內建的test（not_null, unique, accepted_values, relationships）
-- 沒有現成的「數值必須為正」，所以自己寫一個，之後任何model的任何
-- 數值欄位都可以重複套用這個test，不用每個欄位各寫一次singular test。
--
-- dbt generic test的寫法規則：這段SQL要回傳「不合格的資料列」，
-- dbt會檢查回傳結果是不是空的，是空的代表test通過，有資料代表test失敗。

select *
from {{ model }}
where {{ column_name }} < 0

{% endtest %}