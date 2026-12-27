SELECT country_code, fuel_name, year, count(*)
from {{ ref('mart_energy_import_dependency') }}
GROUP BY country_code, fuel_name, year
HAVING count(*) > 1