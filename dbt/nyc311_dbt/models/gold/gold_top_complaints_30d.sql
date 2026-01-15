{{ config(materialized='table') }}

select
  complaint_type,
  count(*) as total_requests
from {{ source('nyc311', 'requests_clean') }}
where created_ts >= timestamp_sub(current_timestamp(), interval 30 day)
group by 1
order by total_requests desc
limit 20
