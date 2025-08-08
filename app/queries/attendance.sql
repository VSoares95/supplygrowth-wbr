SELECT ca.country_code   as glovo_country,
       ca.city_code,
       ca."3pl_fleet_id",
       ROUND(AVG(CASE
                     WHEN DATE_TRUNC('week', wcm.week_start_date) =
                          DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) THEN wcm.collaboration_rate
                     ELSE NULL END),
             2)          AS attendance_w1,
       ROUND(AVG(CASE
                     WHEN DATE_TRUNC('week', wcm.week_start_date) =
                          DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) THEN wcm.collaboration_rate
                     ELSE NULL END),
             2)          AS attendance_w2,
       ROUND(AVG(CASE
                     WHEN DATE_TRUNC('week', wcm.week_start_date) =
                          DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) THEN wcm.collaboration_rate
                     ELSE NULL END),
             2)          AS attendance_w3,
       ROUND(AVG(CASE
                     WHEN DATE_TRUNC('week', wcm.week_start_date) =
                          DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) THEN wcm.collaboration_rate
                     ELSE NULL END),
             2)          AS attendance_w4,
       ROUND(SUM(CASE
                     WHEN DATE_TRUNC('week', wcm.week_start_date) =
                          DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) THEN wcm.total_hours_worked
                     ELSE 0 END),
             2)          AS worked_hours_w1,
       ROUND(SUM(CASE
                     WHEN DATE_TRUNC('week', wcm.week_start_date) =
                          DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) THEN wcm.total_hours_worked
                     ELSE 0 END),
             2)          AS worked_hours_w2,
       ROUND(SUM(CASE
                     WHEN DATE_TRUNC('week', wcm.week_start_date) =
                          DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) THEN wcm.total_hours_worked
                     ELSE 0 END),
             2)          AS worked_hours_w3,
       ROUND(SUM(CASE
                     WHEN DATE_TRUNC('week', wcm.week_start_date) =
                          DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) THEN wcm.total_hours_worked
                     ELSE 0 END),
             2)          AS worked_hours_w4
FROM delta.courier_third_party_logistics_odp.weekly_courier_metrics wcm
         LEFT JOIN delta.courier_attributes_odp.courier_attributes ca ON wcm.courier_id = ca.courier_id
WHERE ca.country_code IN ('PL', 'RO', 'BG', 'HR', 'MD', 'ME', 'BA', 'RS')
  AND DATE_TRUNC('week', wcm.week_start_date) >= DATE_TRUNC('week', (date_add('week', -4, current_timestamp)))
  AND "3pl_fleet_id" NOT IN (409, 448, 449, 453, 454, 2943, 3157)
GROUP BY 1, 2, 3
ORDER BY 1, 2 DESC