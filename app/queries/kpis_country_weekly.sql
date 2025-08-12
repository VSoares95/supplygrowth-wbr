WITH orders_stats AS (
    SELECT rider_id,
           glovo_country_code AS country_code,
           DATE_TRUNC('week', order_created_at) AS week_date,
           SUM(total_rider_notifications) AS total_rider_notifications,
           SUM(total_rider_acceptances) AS total_rider_acceptances,
           SUM(total_deliveries_completed) AS total_deliveries_completed,
           SUM(total_deliveries_cancelled) AS total_deliveries_cancelled,
           COALESCE(CAST(SUM(total_rider_acceptances) AS DOUBLE) / SUM(total_rider_notifications), 0) AS acceptance_rate
    FROM "delta"."logistics__gc_orders__odp"."orders"
    WHERE rider_id IS NOT NULL
    GROUP BY 1,2,3
),
     shift_duration AS (
         select
             rider_id,
             DATE_TRUNC('week',created_date_local) as week_date,

             coalesce(sum(planned_working_time),0) as sum_planned_working_duration,
             coalesce(sum(working_time),0) as sum_actual_working_duration,

             COALESCE(CAST(SUM(working_time) AS DOUBLE) / SUM(planned_working_time), 0) AS working_time
         FROM "sensitive_delta"."sensitive_tech__bq_curated_data_shared_rider_kpi__odp"."rider_kpi"
         group by 1,2
     ),
     ranked_contracts AS (
         SELECT
             r.rider_id,
             r.country_code,
             r.status,
             CASE WHEN c.company.id IS NULL AND r.country_code = 'KZ' THEN c.id ELSE c.company.id END as company_id,
             CASE WHEN c.company.name IS NULL AND r.country_code = 'KZ' THEN c.name ELSE c.company.name END AS company_name,
             ROW_NUMBER() OVER (PARTITION BY r.rider_id ORDER BY date(c.start_at) DESC) AS rn
         FROM "delta"."logistics__gc_riders__odp"."riders" r
                  LEFT JOIN "sensitive_delta"."sensitive_logistics__dh_curated_riders__odp"."riders" AS sr ON r.rider_id = sr.rider_id
                  CROSS JOIN UNNEST(sr.contracts) AS c
     ),
     parsed_data AS (
         SELECT a.*,
                a.workflow.workflow_name,
                a.workflow AS workflow_data,
                a.custom_non_pii_fields.utm.source AS utm_source,
                upper(split_part(location_id, ':', 3)) AS city_code
         FROM "sensitive_delta"."sensitive_tech__bq_curated_data_shared_applicants__odp"."applicants" AS a
         WHERE 1 = 1
     ),
     unnested_vehicle AS (
         SELECT a.*,
                c.type,
                c.name,
                c.value AS vehicle_value
         FROM parsed_data AS a
                  LEFT JOIN UNNEST(a.custom_fields) AS c (type, name, value) ON TRUE
         WHERE c.name = 'vehicle'
     ),
     courier_info AS (
         SELECT
             rc.rider_id,
             rc.country_code,
             rc.status,
             rc.company_id,
             rc.company_name,
             uv.vehicle_value,
             custom_non_pii_fields.utm.source as utm_source
         FROM ranked_contracts rc
                  LEFT JOIN unnested_vehicle uv on rc.rider_id = uv.rider_id
         WHERE rn = 1
     ),
     onb_to_cfo AS (
         SELECT company_name,
                ci.company_id,
                r.country_code,
                DATE_TRUNC('week', onboarding_date) AS week_date,
                COUNT(DISTINCT r.rider_id) AS onboardings,
                COUNT(DISTINCT CASE WHEN first_order_creation_datetime IS NOT NULL THEN r.rider_id ELSE NULL END) AS cfos
         FROM "delta"."logistics__gc_riders__odp"."riders" r
                  LEFT JOIN courier_info ci ON ci.rider_id = r.rider_id AND ci.country_code = r.country_code
         WHERE is_staff IS NOT NULL AND NOT is_staff
         GROUP BY 1,2,3,4
     ),

     total_riders_dh_ranked AS (
         SELECT o.glovo_country_code AS country_code,
                cast(date_trunc('week', order_created_at) as date) as week_date,
                date_add('week', 1, cast(date_trunc('week', order_created_at) as date)) as previous_week,
                company_name,
                company_id,
                o.rider_id,
                o.vehicle_type,
                ROW_NUMBER() OVER (
            PARTITION BY o.rider_id,cast(date_trunc('week', order_created_at) as date)
            ORDER BY o.order_created_at DESC
        ) AS rn
         FROM "delta"."logistics__gc_orders__odp"."orders" o
                  LEFT JOIN courier_info ci ON ci.rider_id = o.rider_id
         WHERE o.order_status = 'completed'
     ),
     total_riders_dh AS (
         SELECT country_code,
                week_date,
                previous_week,
                company_name,
                company_id,
                COUNT(DISTINCT rider_id) AS total_riders,
                COUNT(DISTINCT CASE WHEN vehicle_type LIKE '%Car' THEN rider_id ELSE NULL END) AS rider_car,

                COUNT(DISTINCT CASE WHEN vehicle_type LIKE '%Motorbike' THEN rider_id ELSE NULL END) AS rider_motorbike,

                COUNT(DISTINCT CASE WHEN vehicle_type LIKE '%Bicycle' THEN rider_id ELSE NULL END) AS rider_bike,

                COUNT(DISTINCT CASE WHEN vehicle_type LIKE 'Walker' THEN rider_id ELSE NULL END) AS rider_walker
         FROM total_riders_dh_ranked
         WHERE rn = 1
         GROUP BY 1,2,3,4,5
     ),
     leads AS (
         SELECT
             glovo_country_code AS country_code,
             rc.company_name,
             rc.company_id,
    DATE(DATE_FORMAT(DATE_TRUNC('week',a.created_date),'%Y-%m-%d')) AS week_date,
    COUNT(DISTINCT applicant_id) AS total_leads
FROM
    "sensitive_delta"."sensitive_tech__bq_curated_data_shared_applicants__odp"."applicants" AS a
    LEFT JOIN "delta"."logistics__gc_geography__odp"."cities" AS c ON c.city_id = a.city_id AND c.country_code = a.country_code
    LEFT JOIN ranked_contracts rc ON CASE WHEN a.company_name IS NULL AND glovo_country_code = 'KZ' THEN 'Freelancers KZ' ELSE a.company_name END = rc.company_name
GROUP BY 1,2,3,4
    ),
    threepl_info AS (
SELECT
    os.country_code,
    ci.company_name,
    company_id,
    DATE(os.week_date) as week_date,
    AVG(acceptance_rate) AS acceptance_rate,
    AVG(sum_actual_working_duration) / 3600 AS avg_weekly_hours_worked, -- convert seconds to hours
    SUM(sum_actual_working_duration) / 3600 AS total_weekly_hours_worked,
    AVG(working_time) AS avg_weekly_planned_vs_worked,
    SUM(total_deliveries_completed) AS total_orders_completed,
    SUM(total_rider_notifications) AS total_orders_assigned
FROM orders_stats os
    LEFT JOIN shift_duration sd ON sd.rider_id = os.rider_id AND DATE(sd.week_date) = DATE(os.week_date)
    LEFT JOIN courier_info ci ON ci.rider_id = os.rider_id AND ci.country_code = os.country_code
WHERE ci.company_name IS NOT NULL
  AND ci.company_name NOT LIKE '%test%'
  AND os.week_date >= DATE_TRUNC('week', DATE_ADD('week', -4, current_date))
GROUP BY 1,2,3,4
    )
SELECT pl.*,
       tr.total_riders AS active_fleet,
       tr.rider_car,
       tr.rider_motorbike,
       tr.rider_bike,
       l.total_leads,
       cv.cfos,
       cv.onboardings
FROM threepl_info pl
    LEFT JOIN onb_to_cfo cv
    ON cv.country_code = pl.country_code
    AND DATE(cv.week_date) = DATE(pl.week_date)
    AND pl.company_id = cv.company_id
    LEFT JOIN total_riders_dh tr
ON tr.country_code = pl.country_code
    AND DATE(tr.week_date) = DATE(pl.week_date)
    AND pl.company_name = tr.company_name
    LEFT JOIN leads l
    ON l.country_code = pl.country_code
    AND DATE(l.week_date) = DATE(pl.week_date)
    AND pl.company_name = l.company_name
WHERE pl.company_name NOT LIKE '%Freelancer%'