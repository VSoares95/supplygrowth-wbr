select
  ca.country_code,
  ca."3pl_fleet_id",
  ca.city_code,
  ca.courier_id,
  DATE_FORMAT(ca.first_order_date_time_at, '%y%v') as week
from delta.courier_attributes_odp.courier_attributes ca
where ca.is_staff = False
AND DATE_TRUNC('week', ca.first_order_date_time_at) = DATE_TRUNC('week', (date_add('week', -1, current_timestamp)))
and ca.first_order_date_time_at IS NOT NULL
AND (ca.cross_docking_mode != 'DEDICATED' OR ca.cross_docking_mode IS NULL)
and ca.country_code IN ('PL','RO','BG','HR','MD','ME','BA','RS','KZ')
ORDER BY 1 DESC