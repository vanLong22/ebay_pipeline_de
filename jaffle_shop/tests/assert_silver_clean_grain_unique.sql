{{ config(severity='error', tags=['silver_test']) }}

select item_id, load_date
from {{ ref('ebay_data_cleaned') }}
group by item_id, load_date
having count(*) > 1
