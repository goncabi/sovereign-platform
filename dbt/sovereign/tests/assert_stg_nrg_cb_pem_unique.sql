-- Grain: one row per country, fuel, unit and month.
-- Returns duplicated combinations; dbt passes the test if there are none.
-- Written as plain SQL to avoid depending on the dbt_utils package.
SELECT country_code, fuel_code, unit_code, month, count(*)
from {{ ref('stg_eurostat__nrg_cb_pem') }}
GROUP BY country_code, fuel_code, unit_code, month
HAVING count(*) > 1