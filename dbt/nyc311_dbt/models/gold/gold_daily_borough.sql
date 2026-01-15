{{ config(materialized='table') }}

select
  date(created_ts) as created_date,
  borough,
  count(*) as total_requests
from {{ source('nyc311', 'requests_clean') }}
where created_ts is not null
group by 1, 2
order by 1, 2


