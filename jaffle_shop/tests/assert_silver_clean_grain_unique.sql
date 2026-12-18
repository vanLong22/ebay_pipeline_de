{{ config(severity='error', tags=['silver_test']) }}

SELECT
item_id,
load_date
FROM {{ ref('ebay_data_cleaned') }}
GROUP BY item_id, load_date
HAVING count(*) > 1
