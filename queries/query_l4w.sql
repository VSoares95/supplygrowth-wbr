WITH ranked_contracts AS (
         SELECT
             r.rider_id,
             r.country_code,
             r.status,
             CASE WHEN c.company.id IS NULL AND r.country_code = 'KZ' THEN c.id ELSE c.company.id END as company_id,
             CASE WHEN c.company.name IS NULL AND r.country_code = 'KZ' THEN c.name ELSE c.company.name END AS company_name,
             ROW_NUMBER() OVER (PARTITION BY r.rider_id ORDER BY date(c.start_at) DESC) AS rn
         FROM "delta"."logistics__gc_riders__odp"."riders" r
                  LEFT JOIN "sensitive_delta"."sensitive_logistics__dh_curated_riders__odp"."riders" AS sr ON r.rider_id = sr.rider_id
                  CROSS JOIN UNNEST(sr.contracts) AS c),

     leads AS (
               SELECT
                 -- Changed here: Simplified date conversion
                 CAST(DATE_TRUNC('week',a.created_date) AS DATE) AS week_date,
                 rc.company_name,
                 rc.company_id,
                 COUNT(DISTINCT applicant_id) AS total_leads,
                 COUNT(DISTINCT CASE WHEN a.custom_non_pii_fields.utm.source = '3pl' THEN applicant_id ELSE NULL END) AS leads_3pl_referral
               FROM "sensitive_delta"."sensitive_tech__bq_curated_data_shared_applicants__odp"."applicants" AS a
               LEFT JOIN "delta"."logistics__gc_geography__odp"."cities" AS c ON c.city_id = a.city_id AND c.country_code = a.country_code
               LEFT JOIN ranked_contracts rc ON CASE WHEN a.company_name IS NULL AND glovo_country_code = 'KZ' THEN 'Freelancers KZ' ELSE a.company_name END = rc.company_name
               WHERE
        -- Changed here: Simplified date conversion in WHERE clause
                 CAST(DATE_TRUNC('week',a.created_date) AS DATE) > CAST(DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AS DATE)
               GROUP BY 1,2,3 -- Group by the selected columns (week_date, company_name, company_id)
),


    courier_info AS (
         SELECT
             rc.rider_id,
             rc.country_code,
             rc.status,
             rc.company_id,
             rc.company_name
         FROM ranked_contracts rc
         WHERE rn = 1
     ),


cfos AS (
      
      SELECT
               company_name,
               ci.company_id,
                r.country_code,
                COUNT(DISTINCT CASE WHEN first_order_creation_datetime IS NOT NULL THEN r.rider_id ELSE NULL END) AS cfos
         FROM "delta"."logistics__gc_riders__odp"."riders" r
                  LEFT JOIN courier_info ci ON ci.rider_id = r.rider_id AND ci.country_code = r.country_code
         WHERE is_staff IS NOT NULL AND NOT is_staff
         AND CAST(DATE_TRUNC('week', first_order_creation_datetime) AS DATE) = CAST(DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AS DATE)
         GROUP BY 1,2,3),


onb AS (
      
      SELECT
               company_name,
               ci.company_id,
                r.country_code,
                DATE_TRUNC('week', onboarding_date) AS week_date,
                COUNT(DISTINCT r.rider_id) AS onboardings
         FROM "delta"."logistics__gc_riders__odp"."riders" r
                  LEFT JOIN courier_info ci ON ci.rider_id = r.rider_id AND ci.country_code = r.country_code
         WHERE is_staff IS NOT NULL AND NOT is_staff
         AND CAST(DATE_TRUNC('week', onboarding_date) AS DATE) = CAST(DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AS DATE)
         GROUP BY 1,2,3,4),

 metrics_3pl AS (

SELECT
    ca."3pl_fleet_id" AS external_id,
    ca.country_code AS glovo_country,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 THEN wcm.courier_id END)) AS active_fleet_w1,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) AND
                             wcm.number_delivered_orders > 0
                             THEN wcm.courier_id END)) AS active_fleet_w2,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) AND
                             wcm.number_delivered_orders > 0
                             THEN wcm.courier_id END)) AS active_fleet_w3,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) AND
                             wcm.number_delivered_orders > 0
                             THEN wcm.courier_id END)) AS active_fleet_w4,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) THEN wcm.number_delivered_orders
            ELSE 0 END) AS orders_w1,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) THEN wcm.number_delivered_orders
            ELSE 0 END) AS orders_w2,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) THEN wcm.number_delivered_orders
            ELSE 0 END) AS orders_w3,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) THEN wcm.number_delivered_orders
            ELSE 0 END) AS orders_w4,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) THEN wcm.number_delivered_orders
            ELSE 0 END) /
    NULLIF(COUNT(DISTINCT (CASE
                               WHEN DATE_TRUNC('week', wcm.week_start_date) =
                                    DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AND
                                    wcm.number_delivered_orders > 0 THEN wcm.courier_id END)),
           0) AS frequency_w1,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) THEN wcm.number_delivered_orders
            ELSE 0 END) /
    NULLIF(COUNT(DISTINCT (CASE
                               WHEN DATE_TRUNC('week', wcm.week_start_date) =
                                    DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) AND
                                    wcm.number_delivered_orders > 0 THEN wcm.courier_id END)),
           0) AS frequency_w2,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) THEN wcm.number_delivered_orders
            ELSE 0 END) /
    NULLIF(COUNT(DISTINCT (CASE
                               WHEN DATE_TRUNC('week', wcm.week_start_date) =
                                    DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) AND
                                    wcm.number_delivered_orders > 0 THEN wcm.courier_id END)),
           0) AS frequency_w3,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) THEN wcm.number_delivered_orders
            ELSE 0 END) /
    NULLIF(COUNT(DISTINCT (CASE
                               WHEN DATE_TRUNC('week', wcm.week_start_date) =
                                    DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) AND
                                    wcm.number_delivered_orders > 0 THEN wcm.courier_id END)),
           0) AS frequency_w4,
    ROUND(AVG(CASE
                  WHEN DATE_TRUNC('week', wcm.week_start_date) =
                       DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) THEN wcm.collaboration_rate
                  ELSE NULL END),
          2) AS old_attendance_w1,
    ROUND(AVG(CASE
                  WHEN DATE_TRUNC('week', wcm.week_start_date) =
                       DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) THEN wcm.collaboration_rate
                  ELSE NULL END),
          2) AS old_attendance_w2,
    ROUND(AVG(CASE
                  WHEN DATE_TRUNC('week', wcm.week_start_date) =
                       DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) THEN wcm.collaboration_rate
                  ELSE NULL END),
          2) AS old_attendance_w3,
    ROUND(AVG(CASE
                  WHEN DATE_TRUNC('week', wcm.week_start_date) =
                       DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) THEN wcm.collaboration_rate
                  ELSE NULL END),
          2) AS old_attendance_w4,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) THEN wcm.number_assignments
            ELSE 0 END) AS assign_w1,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) THEN wcm.number_assignments
            ELSE 0 END) AS assign_w2,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) THEN wcm.number_assignments
            ELSE 0 END) AS assign_w3,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) THEN wcm.number_assignments
            ELSE 0 END) AS assign_w4,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) THEN wcm.number_reassignments
            ELSE 0 END) AS reassignments_w1,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) THEN wcm.number_reassignments
            ELSE 0 END) AS reassignments_w2,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) THEN wcm.number_reassignments
            ELSE 0 END) AS reassignments_w3,
    SUM(CASE
            WHEN DATE_TRUNC('week', wcm.week_start_date) =
                 DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) THEN wcm.number_reassignments
            ELSE 0 END) AS reassignments_w4,
    ROUND(SUM(CASE
                  WHEN DATE_TRUNC('week', wcm.week_start_date) =
                       DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) THEN wcm.total_hours_worked
                  ELSE 0 END),
          2) AS worked_hours_w1,
    ROUND(SUM(CASE
                  WHEN DATE_TRUNC('week', wcm.week_start_date) =
                       DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) THEN wcm.total_hours_worked
                  ELSE 0 END),
          2) AS worked_hours_w2,
    ROUND(SUM(CASE
                  WHEN DATE_TRUNC('week', wcm.week_start_date) =
                       DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) THEN wcm.total_hours_worked
                  ELSE 0 END),
          2) AS worked_hours_w3,
    ROUND(SUM(CASE
                  WHEN DATE_TRUNC('week', wcm.week_start_date) =
                       DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) THEN wcm.total_hours_worked
                  ELSE 0 END),
          2) AS worked_hours_w4,
    1.00 * SUM(CASE
                   WHEN DATE_TRUNC('week', wcm.week_start_date) =
                        DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) THEN wcm.number_bad_ratings
                   ELSE 0 END) AS bad_ratings_w1,
    1.00 * SUM(CASE
                   WHEN DATE_TRUNC('week', wcm.week_start_date) =
                        DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) THEN wcm.number_bad_ratings
                   ELSE 0 END) AS bad_ratings_w2,
    1.00 * SUM(CASE
                   WHEN DATE_TRUNC('week', wcm.week_start_date) =
                        DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) THEN wcm.number_bad_ratings
                   ELSE 0 END) AS bad_ratings_w3,
    1.00 * SUM(CASE
                   WHEN DATE_TRUNC('week', wcm.week_start_date) =
                        DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) THEN wcm.number_bad_ratings
                   ELSE 0 END) AS bad_ratings_w4,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'CAR'
                             THEN wcm.courier_id END)) AS car_w1,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'CAR'
                             THEN wcm.courier_id END)) AS car_w2,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'CAR'
                             THEN wcm.courier_id END)) AS car_w3,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'CAR'
                             THEN wcm.courier_id END)) AS car_w4,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'MOTORBIKE'
                             THEN wcm.courier_id END)) AS moto_w1,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'MOTORBIKE'
                             THEN wcm.courier_id END)) AS moto_w2,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'MOTORBIKE'
                             THEN wcm.courier_id END)) AS moto_w3,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'MOTORBIKE'
                             THEN wcm.courier_id END)) AS moto_w4,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'BICYCLE'
                             THEN wcm.courier_id END)) AS bike_w1,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'BICYCLE'
                             THEN wcm.courier_id END)) AS bike_w2,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'BICYCLE'
                             THEN wcm.courier_id END)) AS bike_w3,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND ca.vehicle_type = 'BICYCLE'
                             THEN wcm.courier_id END)) AS bike_w4,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Bad'
                             THEN wcm.courier_id END)) AS bad_couriers_w1,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Bad'
                             THEN wcm.courier_id END)) AS bad_couriers_w2,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Bad'
                             THEN wcm.courier_id END)) AS bad_couriers_w3,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Bad'
                             THEN wcm.courier_id END)) AS bad_couriers_w4,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Neutral'
                             THEN wcm.courier_id END)) AS neutral_couriers_w1,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Neutral'
                             THEN wcm.courier_id END)) AS neutral_couriers_w2,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Neutral'
                             THEN wcm.courier_id END)) AS neutral_couriers_w3,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Neutral'
                             THEN wcm.courier_id END)) AS neutral_couriers_w4,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -1, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Good'
                             THEN wcm.courier_id END)) AS good_couriers_w1,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -2, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Good'
                             THEN wcm.courier_id END)) AS good_couriers_w2,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -3, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Good'
                             THEN wcm.courier_id END)) AS good_couriers_w3,
    COUNT(DISTINCT (CASE
                        WHEN DATE_TRUNC('week', wcm.week_start_date) =
                             DATE_TRUNC('week', (date_add('week', -4, current_timestamp))) AND
                             wcm.number_delivered_orders > 0 AND cps.macro_segment = 'Good'
                             THEN wcm.courier_id END)) AS good_couriers_w4



FROM
    delta.courier_third_party_logistics_odp.weekly_courier_metrics wcm
LEFT JOIN
    delta.courier_attributes_odp.courier_attributes ca ON wcm.courier_id = ca.courier_id
LEFT JOIN (
    SELECT
        courier_id,
        MAX(p_scoring_date) AS max_scoring_date
    FROM
        delta.courier_quality_and_compliance_odp.courier_performance_segmentation
    GROUP BY
        courier_id
) cps_max_date ON wcm.courier_id = cps_max_date.courier_id
LEFT JOIN
    delta.courier_quality_and_compliance_odp.courier_performance_segmentation cps
    ON wcm.courier_id = cps.courier_id AND cps.p_scoring_date = cps_max_date.max_scoring_date
WHERE
    ca.country_code IN ('PL', 'RO', 'BG', 'HR', 'MD', 'ME', 'BA', 'RS')
    AND DATE_TRUNC('week', wcm.week_start_date) >= DATE_TRUNC('week', (date_add('week', -4, current_timestamp)))
    AND wcm.number_delivered_orders > 0 -- Ensure this is wcm.number_delivered_orders, not just 'number_delivered_orders'
    AND "3pl_fleet_id" IS NOT NULL
    AND "3pl_fleet_id" NOT IN (409, 448, 449, 453, 454, 2943, 3157)
GROUP BY
    1, 2
ORDER BY
    1, 2 DESC)

    SELECT
    m.external_id,
    m.glovo_country,
    m.active_fleet_w1,
    m.active_fleet_w2,
    m.active_fleet_w3,
    m.active_fleet_w4,
    m.orders_w1,
    m.orders_w2,
    m.orders_w3,
    m.orders_w4,
    m.frequency_w1,
    m.frequency_w2,
    m.frequency_w3,
    m.frequency_w4,
    m.old_attendance_w1,
    m.old_attendance_w2,
    m.old_attendance_w3,
    m.old_attendance_w4,
    m.assign_w1,
    m.assign_w2,
    m.assign_w3,
    m.assign_w4,
    m.reassignments_w1,
    m.reassignments_w2,
    m.reassignments_w3,
    m.reassignments_w4,
    m.worked_hours_w1,
    m.worked_hours_w2,
    m.worked_hours_w3,
    m.worked_hours_w4,
    m.bad_ratings_w1,
    m.bad_ratings_w2,
    m.bad_ratings_w3,
    m.bad_ratings_w4,
    m.car_w1,
    m.car_w2,
    m.car_w3,
    m.car_w4,
    m.moto_w1,
    m.moto_w2,
    m.moto_w3,
    m.moto_w4,
    m.bike_w1,
    m.bike_w2,
    m.bike_w3,
    m.bike_w4,
    m.bad_couriers_w1,
    m.bad_couriers_w2,
    m.bad_couriers_w3,
    m.bad_couriers_w4,
    m.neutral_couriers_w1,
    m.neutral_couriers_w2,
    m.neutral_couriers_w3,
    m.neutral_couriers_w4,
    m.good_couriers_w1,
    m.good_couriers_w2,
    m.good_couriers_w3,
    m.good_couriers_w4,
    l.leads_3pl_referral as leads_w1,
    onb.onboardings as onb_w1,
    cfos.cfos as cfos_w1
    FROM metrics_3pl m
    LEFT JOIN leads l 
    ON l.company_id = m.external_id
    LEFT JOIN cfos 
    ON cfos.company_id = m.external_id
    LEFT JOIN onb
    ON onb.company_id = m.external_id


    







   