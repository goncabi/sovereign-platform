SELECT country_code, size_class_code, industry_code, indicator_code, unit_code, year, count(*)
from {{ ref('stg_eurostat__isoc_cicce_use') }}
GROUP BY country_code, size_class_code, industry_code, indicator_code, unit_code, year
HAVING count(*) > 1