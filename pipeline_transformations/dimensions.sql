-- 1. dim_customer: Unified Customer Dimension
-- Build a clean Gold customer dimension from Silver standardized customers.
-- Used for regulatory reporting and unified customer analysis.
CREATE OR REPLACE MATERIALIZED VIEW prime_insurance.gold.dim_customer AS
WITH base AS (
    SELECT DISTINCT
        system_customer_id,
        state_id,
        state,
        region,
        city,
        job,
        marital,
        education,
        balance,
        hh_insurance,
        car_loan
    FROM prime_insurance.silver.standardized_customers
)
SELECT
    -- Create surrogate key for Gold dimension use
    row_number() OVER (ORDER BY system_customer_id) AS customer_sk,
    system_customer_id,
    state_id,
    state,
    region,
    city,
    job,
    marital,
    education,
    balance,
    hh_insurance,
    car_loan,
    current_timestamp() AS updated_at
FROM base;


-- 2. dim_car: Vehicle Dimension
-- Build a Gold car dimension using parsed and validated Silver car data.
-- Used for inventory, claims, and car-level business analysis.
CREATE OR REPLACE MATERIALIZED VIEW prime_insurance.gold.dim_car AS
WITH base AS (
    SELECT DISTINCT
        car_id,
        name,
        model,
        fuel,
        transmission,
        km_driven,
        mileage_kmpl,
        engine_cc,
        max_power_bhp,
        torque_nm,
        seats,
        extraction_quality_flag,
        record_status
    FROM prime_insurance.silver.standardized_cars
)
SELECT
    -- Create surrogate key for Gold dimension use
    row_number() OVER (ORDER BY car_id) AS car_sk,
    car_id,
    name,
    model,
    fuel,
    transmission,
    km_driven,
    mileage_kmpl,
    engine_cc,
    max_power_bhp,
    torque_nm,
    seats,
    extraction_quality_flag,
    record_status,
    current_timestamp() AS updated_at
FROM base;


-- 3. dim_policy: Policy Dimension
-- Build a Gold policy dimension from standardized Silver policy records.
-- Used for policy coverage, premium, and rejection-rate analysis.
CREATE OR REPLACE MATERIALIZED VIEW prime_insurance.gold.dim_policy AS
WITH base AS (
    SELECT DISTINCT
        policy_number,
        customer_id,
        car_id,
        state_id,
        policy_state,
        policy_bind_date,
        policy_csl,
        coverage_min,
        coverage_max,
        policy_deductable,
        policy_annual_premium,
        umbrella_limit,
        premium_quality_flag
    FROM prime_insurance.silver.standardized_policy
)
SELECT
    -- Create surrogate key for Gold dimension use
    row_number() OVER (ORDER BY policy_number) AS policy_sk,
    policy_number,
    customer_id,
    car_id,
    state_id,
    policy_state,
    policy_bind_date,
    policy_csl,
    coverage_min,
    coverage_max,
    policy_deductable,
    policy_annual_premium,
    umbrella_limit,
    premium_quality_flag,
    current_timestamp() AS updated_at
FROM base;


-- 4. dim_region: Region / Geography Dimension
-- Build a shared geography dimension using customers and sales.
-- This creates one conformed view of state, city, and region values.
CREATE OR REPLACE MATERIALIZED VIEW prime_insurance.gold.dim_region AS
WITH unioned AS (
    SELECT DISTINCT
        state_id,
        state,
        city,
        region
    FROM prime_insurance.silver.standardized_customers

    UNION

    SELECT DISTINCT
        state_id,
        state,
        city,
        region
    FROM prime_insurance.silver.standardized_sales
)
SELECT
    -- Create surrogate key for Gold geography joins
    row_number() OVER (
        ORDER BY
            coalesce(region, ''),
            coalesce(state, ''),
            coalesce(city, '')
    ) AS region_sk,
    state_id,
    state,
    city,
    region AS region_name,
    current_timestamp() AS updated_at
FROM unioned;


-- 5. dim_date: Shared Date Dimension
-- Create a reusable date spine for policy and sales reporting.
-- This supports time-based reporting without rebuilding date logic each time.
CREATE OR REPLACE MATERIALIZED VIEW prime_insurance.gold.dim_date AS
SELECT
    d AS date_key,
    year(d) AS year,
    quarter(d) AS quarter,
    month(d) AS month,
    date_format(d, 'MMMM') AS month_name,
    dayofmonth(d) AS day,
    date_format(d, 'EEEE') AS day_name,
    CASE
        -- Flag weekends for reporting and business trend analysis
        WHEN dayofweek(d) IN (1, 7) THEN true
        ELSE false
    END AS is_weekend
FROM (
    -- Generate daily dates for the required reporting range
    SELECT explode(
        sequence(to_date('2015-01-01'), to_date('2026-12-31'), interval 1 day)
    ) AS d
);