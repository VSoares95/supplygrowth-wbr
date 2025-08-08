select
  ca.country_code,
  ca."3pl_fleet_id",
  ca.city_code,
  ca.courier_id,
  DATE_FORMAT(ca.onboarding_date, '%y%v') as week
from delta.courier_attributes_odp.courier_attributes ca
where ca.is_staff = False
AND DATE_TRUNC('week', ca.onboarding_date) = DATE_TRUNC('week', (date_add('week', -1, current_timestamp)))
and (ca.cross_docking_mode != 'DEDICATED' OR ca.cross_docking_mode IS NULL)
AND CA.country_code IN ('PL','RO','BG','HR','MD','ME','BA','RS','KZ')
ORDER BY 1 DESC