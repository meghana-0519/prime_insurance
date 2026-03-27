-- 6. fact_claims
-- Build the Gold claims fact for backlog, rejection, and claim exposure analysis.
-- Keep claim_processing_days as NULL because source claim dates are corrupted.
CREATE OR REPLACE MATERIALIZED VIEW prime_insurance.gold.fact_claims AS
SELECT
    c.claim_id,
    dp.policy_sk,
    dc.customer_sk,
    dcar.car_sk,
    dr.region_sk,

    c.policy_id AS policy_number,
    dp.customer_id AS customer_id,
    dp.car_id AS car_id,

    c.state_id,
    c.incident_state,
    c.incident_city,

    -- Derive date keys for reporting joins
    to_date(c.incident_date) AS incident_date_key,
    to_date(c.claim_logged_on) AS claim_logged_date_key,
    to_date(c.claim_processed_on) AS claim_processed_date_key,

    c.incident_type,
    c.collision_type,
    c.incident_severity,
    c.authorities_contacted,
    c.property_damage,
    c.police_report_available,

    -- Convert rejection flag into numeric form for analytics
    CASE
        WHEN upper(c.claim_rejected) = 'Y' THEN 1
        ELSE 0
    END AS is_rejected_flag,

    -- Cast claim amount fields for measure calculations
    cast(c.injury_claim as double) AS injury_amount,
    cast(c.property_claim as double) AS property_amount,
    cast(c.vehicle_claim as double) AS vehicle_amount,

    cast(c.number_of_vehicles_involved as int) AS number_of_vehicles_involved,
    cast(c.bodily_injuries as int) AS bodily_injuries,
    cast(c.witnesses as int) AS witnesses,

    -- Do not calculate processing days because source dates are not reliable
    CAST(NULL AS INT) AS claim_processing_days,
    'DATE_CORRUPT' AS data_quality_flag,

    c.source_file,
    c.ingestion_time,
    current_timestamp() AS updated_at
FROM prime_insurance.silver.standardized_claims c
LEFT JOIN prime_insurance.gold.dim_policy dp
    ON c.policy_id = dp.policy_number
LEFT JOIN prime_insurance.gold.dim_customer dc
    ON dp.customer_id = dc.system_customer_id
LEFT JOIN prime_insurance.gold.dim_car dcar
    ON dp.car_id = dcar.car_id
LEFT JOIN prime_insurance.gold.dim_region dr
    ON c.state_id = dr.state_id
   AND upper(coalesce(c.incident_state, '')) = upper(coalesce(dr.state, ''));


-- 7. fact_sales
-- Build the Gold sales fact for sold vs unsold inventory analysis.
-- Add inventory aging measures needed for revenue leakage reporting.
CREATE OR REPLACE MATERIALIZED VIEW prime_insurance.gold.fact_sales AS
SELECT
    s.sales_id,
    dcar.car_sk,
    dr.region_sk,

    s.car_id,
    s.state_id,
    s.state,
    s.city,
    s.region,

    -- Derive date keys for reporting joins
    to_date(s.ad_placed_on) AS ad_placed_date_key,
    to_date(s.sold_on) AS sold_date_key,

    cast(s.selling_price as double) AS original_selling_price,

    -- Mark unsold cars for inventory monitoring
    CASE
        WHEN s.sold_on IS NULL THEN 1
        ELSE 0
    END AS is_unsold,

    -- Measure days taken to sell for sold cars
    CASE
        WHEN s.sold_on IS NOT NULL
        THEN datediff(to_date(s.sold_on), to_date(s.ad_placed_on))
        ELSE NULL
    END AS days_on_market,

    -- Measure current age of unsold cars
    CASE
        WHEN s.sold_on IS NULL
        THEN datediff(current_date(), to_date(s.ad_placed_on))
        ELSE NULL
    END AS days_since_listed,

    -- Classify inventory into business-friendly aging groups
    CASE
        WHEN s.sold_on IS NOT NULL THEN 'Sold'
        WHEN datediff(current_date(), to_date(s.ad_placed_on)) < 30 THEN 'Fresh'
        WHEN datediff(current_date(), to_date(s.ad_placed_on)) < 60 THEN 'Aging'
        ELSE 'Stale'
    END AS aging_bucket,

    -- Mark sold cars separately for reporting convenience
    CASE
        WHEN s.sold_on IS NOT NULL THEN 1
        ELSE 0
    END AS is_sold_flag,

    s.seller_type,
    s.owner_type,
    s.source_file,
    s.ingestion_time,
    current_timestamp() AS updated_at
FROM prime_insurance.silver.standardized_sales s
LEFT JOIN prime_insurance.gold.dim_car dcar
    ON s.car_id = dcar.car_id
LEFT JOIN prime_insurance.gold.dim_region dr
    ON s.state_id = dr.state_id
   AND upper(coalesce(s.state, '')) = upper(coalesce(dr.state, ''))
   AND upper(coalesce(s.city, '')) = upper(coalesce(dr.city, ''))
   AND upper(coalesce(s.region, '')) = upper(coalesce(dr.region_name, ''));