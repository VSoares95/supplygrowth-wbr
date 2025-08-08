WITH orders_stats AS (
    SELECT rider_id,
        UPPER(SPLIT_PART(country_code, '-', 2)) AS country_code,
        DATE_TRUNC('week', created_date_local) AS week_date,
        coalesce(sum(d.actual_rider_notified),0) AS total_rider_notifications,
        coalesce(sum(d.actual_rider_accepted),0) AS total_rider_acceptances,
        coalesce(sum(d.completed_deliveries),0) AS total_deliveries_completed,
        COALESCE(CAST(SUM(d.actual_rider_accepted) AS DOUBLE) / SUM(d.actual_rider_notified), 0) AS acceptance_rate
    FROM "sensitive_delta"."sensitive_tech__bq_curated_data_shared_rider_kpi__odp"."rider_kpi"
    cross join unnest (deliveries) d
    WHERE rider_id IS NOT NULL
    GROUP BY 1,2,3
),
rider_wallet_row AS (
    SELECT
        w.rider_id,
        rider_wallet_nrt_event_type AS type,
        rider_wallet_nrt_amount_local_currency AS amount,
        rider_wallet_nrt_balance_local_currency AS balance,
        DATE_TRUNC('week', rider_wallet_nrt_creation_local_datetime) AS week_date
    FROM "delta"."logistics__gc_rider_wallet_nrt__odp"."rider_wallet_nrt" w
    LEFT JOIN "delta"."logistics__gc_riders__odp"."riders" r  ON w.rider_id = r.rider_id
    WHERE r.status = 'enabled'
),
rider_wallet AS (
    SELECT
        rider_id,
        week_date,
        MAX(balance) AS weekly_balance -- Taking the highest balance for each week
    FROM rider_wallet_row
    GROUP BY rider_id, week_date
    ORDER BY week_date
),
shift_duration AS (
    select
        rider_id,
        DATE_TRUNC('week',created_date_local) as week_date,
        coalesce(sum(shifts_done),0) as evaluated_shifts,
        coalesce(sum(planned_working_time),0) as sum_planned_working_duration,
        coalesce(sum(working_time),0) as sum_actual_working_duration,
        coalesce(sum(break_time),0) as sum_breaking_duration,
        COALESCE(CAST(SUM(working_time) AS DOUBLE) / SUM(planned_working_time), 0) AS working_time
    FROM "sensitive_delta"."sensitive_tech__bq_curated_data_shared_rider_kpi__odp"."rider_kpi"
    group by 1,2
),
ranked_contracts AS (
    SELECT
        r.rider_id,
        city_code,
        CASE WHEN c.company.id IS NULL AND r.country_code = 'KZ' THEN c.id ELSE c.company.id END as company_id,
        CASE WHEN c.company.name IS NULL AND r.country_code = 'KZ' THEN c.name ELSE c.company.name END AS company_name,
        sr.rider_name,
        sr.email,
        sr.phone_number,
        ROW_NUMBER() OVER (PARTITION BY r.rider_id ORDER BY c.start_at DESC) AS rn
    FROM "delta"."logistics__gc_riders__odp"."riders" r
    LEFT JOIN "sensitive_delta"."sensitive_logistics__dh_curated_riders__odp"."riders" AS sr ON r.rider_id = sr.rider_id
    CROSS JOIN UNNEST(sr.contracts) AS c
),
courier_info AS (
SELECT
    rider_id,
    city_code,
    company_id,
    company_name,
    rider_name,
    email,
    phone_number
FROM ranked_contracts
WHERE rn = 1
),
tenure AS (
SELECT
    rider_id,
    city_name,
    DATE_TRUNC('week', created_date_local) AS week_date,
    MAX(tenure_in_weeks) AS tenure_in_weeks
FROM  "sensitive_delta"."sensitive_tech__bq_curated_data_shared_rider_kpi__odp"."rider_kpi"
GROUP BY 1,2,3
)
SELECT
    os.country_code,
    ci.city_code,
    ci.rider_id,
    ci.rider_name,
    ci.email,
    ci.phone_number,
    ci.company_name,
    company_id,
    os.week_date,
    AVG(acceptance_rate) AS acceptance_rate_individual,
    weekly_balance,
    AVG(tenure_in_weeks) AS avg_weekly_tenure,
    AVG(sum_actual_working_duration) / 3600 AS avg_weekly_hours_worked, -- convert seconds to hours
    working_time AS avg_weekly_planned_vs_worked,
    SUM(total_deliveries_completed) AS total_orders_completed,
    city_name
FROM orders_stats os
LEFT JOIN rider_wallet rw ON rw.rider_id = os.rider_id AND rw.week_date = os.week_date
LEFT JOIN shift_duration sd ON sd.rider_id = os.rider_id AND sd.week_date = os.week_date
LEFT JOIN courier_info ci ON ci.rider_id = os.rider_id
LEFT JOIN tenure t ON t.rider_id = os.rider_id AND t.week_date = os.week_date
WHERE ci.company_name IS NOT NULL
AND (os.country_code IN ('HR', 'AM', 'KZ') OR (os.country_code NOT IN ('HR', 'AM', 'KZ') AND ci.company_name <> 'Freelancer'))
AND ci.company_name NOT LIKE '%test%'
AND os.week_date >= DATE_TRUNC('week', DATE_ADD('week', -9, current_date))
GROUP BY 1,2,3,4,5,6,7,8,9,11,14,16