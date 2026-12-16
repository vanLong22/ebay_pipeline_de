{{ config(severity='error', tags=['silver_test']) }}

select item_id, load_date
from {{ ref('stg_ebay_raw') }}
group by item_id, load_date
having count(*) > 1
