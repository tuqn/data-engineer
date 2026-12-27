select
    id as event_id,
    epoch_ms(time_ms) as occurred_at,
    place,
    -- "35 km SSW of Hualien City, Taiwan" -> "Taiwan"
    trim(coalesce(nullif(split_part(place, ',', -1), ''), 'Unknown')) as region,
    mag as magnitude,
    case when mag < 5 then 'light' when mag < 6 then 'moderate' when mag < 7 then 'strong' else 'major' end as severity,
    depth_km, lat, lon,
    tsunami = 1 as has_tsunami_flag
from {{ source('raw', 'earthquakes') }}
