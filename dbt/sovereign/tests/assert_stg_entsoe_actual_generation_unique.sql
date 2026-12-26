SELECT country_code, production_type_code, direction, measured_at, count(*)
from {{ ref('stg_entsoe__actual_generation') }}
GROUP BY country_code, production_type_code, direction, measured_at
HAVING count(*) > 1