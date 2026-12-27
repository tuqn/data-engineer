select cast(occurred_at as date) as day, severity, count(*) as quakes, max(magnitude) as max_magnitude
from {{ ref('fct_earthquakes') }}
group by 1, 2
