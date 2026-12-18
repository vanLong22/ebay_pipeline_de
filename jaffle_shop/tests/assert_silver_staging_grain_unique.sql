{{ config(severity='error', tags=['silver_test']) }}

SELECT
item_id,
load_date
FROM {{ ref('stg_ebay_raw') }}
GROUP BY item_id, load_date
HAVING count(*) > 1
