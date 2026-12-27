SELECT country_code, service_name, size_class_name, year, count(*)
from {{ ref('mart_cloud_adoption') }}
GROUP BY country_code, service_name, size_class_name, year
HAVING count(*) > 1