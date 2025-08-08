select
  ca.country_code,
  REPLACE(utm_campaign, '3PL-', '')  as fleet_user_id,
  DATE_FORMAT(cc.courier_candidates_created_at, '%y%v') as week_or_month,
  COUNT(DISTINCT cc.courier_candidates_id)              as leads
from delta.courier_attributes_odp.courier_candidates cc
    left join delta.courier_attributes_odp.courier_attributes ca
        ON cc.courier_candidates_id = ca.courier_candidates_id
where 1=1
  and ca.is_staff = False
  AND DATE_TRUNC('week', cc.courier_candidates_created_at) >= DATE_TRUNC('week', (date_add('week', -1, current_timestamp)))
  AND utm_campaign LIKE '3PL-%' and ca.country_code IN ('PL','RO','BG','HR','MD','ME','SI','BA','RS','KZ')
GROUP BY 1, 2, 3
ORDER BY 1,2 DESC