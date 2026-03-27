-- 1. Customer Compliance Report
-- Create a Gold aggregate for unified customer counts by region and state.
-- Used for regulatory reporting and identity reconciliation tracking.
CREATE OR REPLACE MATERIALIZED VIEW prime_insurance.gold.agg_customer_compliance
COMMENT "Auditable customer counts by region and state for regulatory reporting."
AS
SELECT
    region,
    state,
    COUNT(DISTINCT system_customer_id) AS unique_policyholder_count
FROM prime_insurance.gold.dim_customer
GROUP BY
    region,
    state;


-- 2. Claims Performance Report
-- Create a Gold aggregate for claim rejection rate, claim volume, and financial exposure.
-- avg_processing_days stays NULL because claim date fields are known to be corrupt.
CREATE OR REPLACE MATERIALIZED VIEW prime_insurance.gold.agg_claims_performance
COMMENT "Claims performance by region, policy type, and month. Processing duration unavailable due to corrupt claim dates."
AS
SELECT
    dr.region_name,
    dp.policy_csl AS policy_type,
    dd.year,
    dd.month,
    dd.month_name,

    -- Count total claims in each reporting group
    COUNT(fc.claim_id) AS total_claims_count,

    -- Count rejected claims using the numeric rejection flag
    SUM(COALESCE(fc.is_rejected_flag, 0)) AS rejected_claims_count,

    -- Calculate claim rejection percentage
    ROUND(
        100.0 * SUM(COALESCE(fc.is_rejected_flag, 0)) / NULLIF(COUNT(fc.claim_id), 0),
        2
    ) AS rejection_rate_pct,

    -- Calculate total financial exposure from all claim amount components
    SUM(
        COALESCE(fc.injury_amount, 0) +
        COALESCE(fc.property_amount, 0) +
        COALESCE(fc.vehicle_amount, 0)
    ) AS total_financial_exposure,

    -- Keep processing days unavailable because source claim dates are corrupt
    CAST(NULL AS DOUBLE) AS avg_processing_days,

    -- Carry forward the claim data quality flag for reporting transparency
    MAX(fc.data_quality_flag) AS data_quality_flag
FROM prime_insurance.gold.fact_claims fc
LEFT JOIN prime_insurance.gold.dim_region dr
    ON fc.region_sk = dr.region_sk
LEFT JOIN prime_insurance.gold.dim_policy dp
    ON fc.policy_sk = dp.policy_sk
LEFT JOIN prime_insurance.gold.dim_date dd
    ON fc.incident_date_key = dd.date_key
GROUP BY
    dr.region_name,
    dp.policy_csl,
    dd.year,
    dd.month,
    dd.month_name;


-- 3. Inventory Risk Report
-- Create a Gold aggregate for unsold inventory and aging risk by model and region.
-- Used to identify stale stock and revenue leakage risk.
CREATE OR REPLACE MATERIALIZED VIEW prime_insurance.gold.agg_inventory_risk
COMMENT "Tracks aging unsold inventory to identify revenue leakage risk."
AS
SELECT
    dr.region_name,
    dc.model,
    dc.name AS full_name,

    -- Count unsold units currently in stock
    COUNT(fs.sales_id) AS units_in_stock,

    -- Average number of days unsold cars have been listed
    ROUND(AVG(fs.days_since_listed), 2) AS avg_days_since_listed,

    -- Longest listing age in the group
    MAX(fs.days_since_listed) AS max_days_since_listed,

    -- Count units that crossed the high-risk aging threshold
    SUM(
        CASE
            WHEN fs.days_since_listed > 60 THEN 1
            ELSE 0
        END
    ) AS high_risk_units
FROM prime_insurance.gold.fact_sales fs
LEFT JOIN prime_insurance.gold.dim_car dc
    ON fs.car_sk = dc.car_sk
LEFT JOIN prime_insurance.gold.dim_region dr
    ON fs.region_sk = dr.region_sk
WHERE fs.is_unsold = 1
GROUP BY
    dr.region_name,
    dc.model,
    dc.name;