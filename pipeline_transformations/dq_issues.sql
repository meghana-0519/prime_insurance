-- 1. dq_issues_core: Aggregated Hard-Failure Issue Log
-- Build a Silver materialized view for critical validation failures only.
-- This view summarizes records that were quarantined by hard business rules.
CREATE OR REFRESH MATERIALIZED VIEW prime_insurance.silver.dq_issues_core AS

WITH
-- Total row counts used to calculate affected ratios by entity
totals AS (
    SELECT 'customers' AS entity,
           (SELECT COUNT(*) FROM prime_insurance.silver.standardized_customers)
         + (SELECT COUNT(*) FROM prime_insurance.silver.quarantine_customers) AS total_rows
    UNION ALL
    SELECT 'claims',
           (SELECT COUNT(*) FROM prime_insurance.silver.standardized_claims)
         + (SELECT COUNT(*) FROM prime_insurance.silver.quarantine_claims)
    UNION ALL
    SELECT 'policy',
           (SELECT COUNT(*) FROM prime_insurance.silver.standardized_policy)
         + (SELECT COUNT(*) FROM prime_insurance.silver.quarantine_policy)
    UNION ALL
    SELECT 'cars',
           (SELECT COUNT(*) FROM prime_insurance.silver.standardized_cars)
         + (SELECT COUNT(*) FROM prime_insurance.silver.quarantine_cars)
    UNION ALL
    SELECT 'sales',
           (SELECT COUNT(*) FROM prime_insurance.silver.standardized_sales)
         + (SELECT COUNT(*) FROM prime_insurance.silver.quarantine_sales)
),

-- Customer failures: missing customer_id records from quarantine
customer_failures AS (
    SELECT
        sha2(concat_ws('||', 'customers', coalesce(source_file, 'multiple_sources'), 'MISSING_CUSTOMER_ID'), 256) AS issue_id,
        'standardized_customers' AS table_name,
        'customer_id' AS column_name,
        'Critical' AS severity,
        'MISSING_CUSTOMER_ID' AS rule_name,
        'VALIDATION_FAILURE' AS issue_type,
        'missing customer_id' AS issue_value,
        COUNT(*) AS affected_records,
        ROUND(COUNT(*) * 1.0 / NULLIF(t.total_rows, 0), 4) AS affected_ratio,
        'Populate or reconcile the missing customer identifier before loading to the clean customer registry.' AS suggested_fix,
        coalesce(source_file, 'multiple_sources') AS source_file,
        current_timestamp() AS logged_at
    FROM prime_insurance.silver.quarantine_customers q
    CROSS JOIN (SELECT total_rows FROM totals WHERE entity = 'customers') t
    GROUP BY coalesce(source_file, 'multiple_sources'), t.total_rows
),

-- Claim failures: missing claim_id records from quarantine
claim_failures AS (
    SELECT
        sha2(concat_ws('||', 'claims', coalesce(source_file, 'multiple_sources'), 'MISSING_CLAIM_ID'), 256) AS issue_id,
        'standardized_claims' AS table_name,
        'claim_id' AS column_name,
        'Critical' AS severity,
        'MISSING_CLAIM_ID' AS rule_name,
        'VALIDATION_FAILURE' AS issue_type,
        'missing claim_id' AS issue_value,
        COUNT(*) AS affected_records,
        ROUND(COUNT(*) * 1.0 / NULLIF(t.total_rows, 0), 4) AS affected_ratio,
        'Ensure every claim record has a valid claim identifier before promotion to Silver.' AS suggested_fix,
        coalesce(source_file, 'multiple_sources') AS source_file,
        current_timestamp() AS logged_at
    FROM prime_insurance.silver.quarantine_claims q
    CROSS JOIN (SELECT total_rows FROM totals WHERE entity = 'claims') t
    GROUP BY coalesce(source_file, 'multiple_sources'), t.total_rows
),

-- Policy failures: missing policy number or negative umbrella limit
policy_failures AS (
    SELECT
        sha2(concat_ws('||', 'policy', coalesce(source_file, 'multiple_sources'), failure_reason), 256) AS issue_id,
        'standardized_policy' AS table_name,
        CASE
            WHEN failure_reason = 'MISSING_POLICY_NUMBER' THEN 'policy_number'
            WHEN failure_reason = 'NEGATIVE_UMBRELLA' THEN 'umbrella_limit'
            ELSE NULL
        END AS column_name,
        'Critical' AS severity,
        failure_reason AS rule_name,
        'VALIDATION_FAILURE' AS issue_type,
        CASE
            WHEN failure_reason = 'MISSING_POLICY_NUMBER' THEN 'missing policy_number'
            WHEN failure_reason = 'NEGATIVE_UMBRELLA' THEN 'negative umbrella_limit'
            ELSE failure_reason
        END AS issue_value,
        COUNT(*) AS affected_records,
        ROUND(COUNT(*) * 1.0 / NULLIF(t.total_rows, 0), 4) AS affected_ratio,
        CASE
            WHEN failure_reason = 'MISSING_POLICY_NUMBER' THEN 'Populate the policy primary key before promotion to Silver.'
            WHEN failure_reason = 'NEGATIVE_UMBRELLA' THEN 'Quarantine and correct negative umbrella_limit values before downstream premium analytics.'
            ELSE 'Review flagged policy record.'
        END AS suggested_fix,
        coalesce(source_file, 'multiple_sources') AS source_file,
        current_timestamp() AS logged_at
    FROM prime_insurance.silver.quarantine_policy q
    CROSS JOIN (SELECT total_rows FROM totals WHERE entity = 'policy') t
    GROUP BY coalesce(source_file, 'multiple_sources'), failure_reason, t.total_rows
),

-- Car failures: missing car_id or km_driven outlier
car_failures AS (
    SELECT
        sha2(concat_ws('||', 'cars', coalesce(source_file, 'multiple_sources'), failure_reason), 256) AS issue_id,
        'standardized_cars' AS table_name,
        CASE
            WHEN failure_reason = 'MISSING_CAR_ID' THEN 'car_id'
            WHEN failure_reason = 'KM_OUTLIER' THEN 'km_driven'
            ELSE NULL
        END AS column_name,
        CASE
            WHEN failure_reason = 'MISSING_CAR_ID' THEN 'Critical'
            WHEN failure_reason = 'KM_OUTLIER' THEN 'Warning'
            ELSE 'Warning'
        END AS severity,
        failure_reason AS rule_name,
        'VALIDATION_FAILURE' AS issue_type,
        CASE
            WHEN failure_reason = 'MISSING_CAR_ID' THEN 'missing car_id'
            WHEN failure_reason = 'KM_OUTLIER' THEN 'km_driven > 500000'
            ELSE failure_reason
        END AS issue_value,
        COUNT(*) AS affected_records,
        ROUND(COUNT(*) * 1.0 / NULLIF(t.total_rows, 0), 4) AS affected_ratio,
        CASE
            WHEN failure_reason = 'MISSING_CAR_ID' THEN 'Populate missing car_id before loading the car record.'
            WHEN failure_reason = 'KM_OUTLIER' THEN 'Review km_driven values over 500000 as likely outliers or source-entry errors.'
            ELSE 'Review flagged car record.'
        END AS suggested_fix,
        coalesce(source_file, 'multiple_sources') AS source_file,
        current_timestamp() AS logged_at
    FROM prime_insurance.silver.quarantine_cars q
    CROSS JOIN (SELECT total_rows FROM totals WHERE entity = 'cars') t
    GROUP BY coalesce(source_file, 'multiple_sources'), failure_reason, t.total_rows
),

-- Sales failures: missing sales_id records from quarantine
sales_failures AS (
    SELECT
        sha2(concat_ws('||', 'sales', coalesce(source_file, 'multiple_sources'), 'MISSING_SALES_ID'), 256) AS issue_id,
        'standardized_sales' AS table_name,
        'sales_id' AS column_name,
        'Critical' AS severity,
        'MISSING_SALES_ID' AS rule_name,
        'VALIDATION_FAILURE' AS issue_type,
        'missing sales_id' AS issue_value,
        COUNT(*) AS affected_records,
        ROUND(COUNT(*) * 1.0 / NULLIF(t.total_rows, 0), 4) AS affected_ratio,
        'Provide a valid sales_id before accepting the sales record into Silver.' AS suggested_fix,
        coalesce(source_file, 'multiple_sources') AS source_file,
        current_timestamp() AS logged_at
    FROM prime_insurance.silver.quarantine_sales q
    CROSS JOIN (SELECT total_rows FROM totals WHERE entity = 'sales') t
    GROUP BY coalesce(source_file, 'multiple_sources'), t.total_rows
)

-- Combine all hard-failure issue groups into one GenAI-ready core view
SELECT * FROM customer_failures
UNION ALL
SELECT * FROM claim_failures
UNION ALL
SELECT * FROM policy_failures
UNION ALL
SELECT * FROM car_failures
UNION ALL
SELECT * FROM sales_failures;


-- 2. dq_issues: Final Silver DQ Issue Log
-- Extend the core issue log with warnings and documented findings.
-- This final view supports reporting, audit review, and GenAI explanations.
CREATE OR REFRESH MATERIALIZED VIEW prime_insurance.silver.dq_issues AS

WITH
-- Start with the hard-failure issues already prepared in dq_issues_core
core AS (
    SELECT
        issue_id,
        table_name,
        column_name,
        severity,
        rule_name,
        issue_type,
        issue_value,
        affected_records,
        affected_ratio,
        suggested_fix,
        source_file,
        logged_at
    FROM prime_insurance.silver.dq_issues_core
),

-- Total row counts used again for warning-level affected ratios
totals AS (
    SELECT 'customers' AS entity,
           (SELECT COUNT(*) FROM prime_insurance.silver.standardized_customers)
         + (SELECT COUNT(*) FROM prime_insurance.silver.quarantine_customers) AS total_rows
    UNION ALL
    SELECT 'claims',
           (SELECT COUNT(*) FROM prime_insurance.silver.standardized_claims)
         + (SELECT COUNT(*) FROM prime_insurance.silver.quarantine_claims)
    UNION ALL
    SELECT 'policy',
           (SELECT COUNT(*) FROM prime_insurance.silver.standardized_policy)
         + (SELECT COUNT(*) FROM prime_insurance.silver.quarantine_policy)
    UNION ALL
    SELECT 'cars',
           (SELECT COUNT(*) FROM prime_insurance.silver.standardized_cars)
         + (SELECT COUNT(*) FROM prime_insurance.silver.quarantine_cars)
    UNION ALL
    SELECT 'sales',
           (SELECT COUNT(*) FROM prime_insurance.silver.standardized_sales)
         + (SELECT COUNT(*) FROM prime_insurance.silver.quarantine_sales)
),

-- Customer warning issues from standardized output
customer_warnings AS (
    SELECT
        sha2('customers|UNKNOWN_EDUCATION|multiple_sources', 256) AS issue_id,
        'standardized_customers' AS table_name,
        'education' AS column_name,
        'Warning' AS severity,
        'UNKNOWN_EDUCATION' AS rule_name,
        'STANDARDIZATION_WARNING' AS issue_type,
        'unknown' AS issue_value,
        COUNT(*) AS affected_records,
        ROUND(COUNT(*) * 1.0 / NULLIF(t.total_rows, 0), 4) AS affected_ratio,
        'Review raw customer education values; keep nulls auditable or enrich from canonical customer master where available.' AS suggested_fix,
        'multiple_sources' AS source_file,
        current_timestamp() AS logged_at
    FROM prime_insurance.silver.standardized_customers c
    CROSS JOIN (SELECT total_rows FROM totals WHERE entity = 'customers') t
    WHERE lower(coalesce(education, '')) = 'unknown'
    GROUP BY t.total_rows

    UNION ALL

    SELECT
        sha2('customers|NULL_JOB|multiple_sources', 256),
        'standardized_customers',
        'job',
        'Warning',
        'NULL_JOB',
        'MISSING_VALUE_WARNING',
        'missing job',
        COUNT(*),
        ROUND(COUNT(*) * 1.0 / NULLIF(t.total_rows, 0), 4),
        'Retain null job values but review source completeness and backfill from master customer data when available.',
        'multiple_sources',
        current_timestamp()
    FROM prime_insurance.silver.standardized_customers c
    CROSS JOIN (SELECT total_rows FROM totals WHERE entity = 'customers') t
    WHERE job IS NULL
    GROUP BY t.total_rows

    UNION ALL

    SELECT
        sha2('customers|NULL_MARITAL|multiple_sources', 256),
        'standardized_customers',
        'marital',
        'Warning',
        'NULL_MARITAL',
        'MISSING_VALUE_WARNING',
        'missing marital',
        COUNT(*),
        ROUND(COUNT(*) * 1.0 / NULLIF(t.total_rows, 0), 4),
        'Retain null marital values but review source-system completeness and mapping rules.',
        'multiple_sources',
        current_timestamp()
    FROM prime_insurance.silver.standardized_customers c
    CROSS JOIN (SELECT total_rows FROM totals WHERE entity = 'customers') t
    WHERE marital IS NULL
    GROUP BY t.total_rows
),

-- Customer documented issues found during source analysis
customer_doc_issues AS (
    SELECT
        sha2('customers|TERTO_TYPO|customers_5.csv', 256) AS issue_id,
        'standardized_customers' AS table_name,
        'education' AS column_name,
        'Warning' AS severity,
        'TERTO_TYPO' AS rule_name,
        'DOCUMENTED_DQ_FINDING' AS issue_type,
        'terto' AS issue_value,
        73 AS affected_records,
        0.3700 AS affected_ratio,
        'Map the corrupted value ''terto'' to ''tertiary'' and keep an auditable note that the source value was corrected.' AS suggested_fix,
        'customers_5.csv' AS source_file,
        current_timestamp() AS logged_at

    UNION ALL

    SELECT
        sha2('customers|REGION_ABBREVIATION|customers_5.csv', 256),
        'standardized_customers',
        'region',
        'Critical',
        'REGION_ABBREVIATION',
        'DOCUMENTED_DQ_FINDING',
        'W/C/E/S',
        199,
        1.0000,
        'Normalize abbreviated region values W/C/E/S to West/Central/East/South before downstream joins and reporting.',
        'customers_5.csv',
        current_timestamp()
),

-- Claims documented issues from source profiling
claim_doc_issues AS (
    SELECT
        sha2('claims|CORRUPT_ALL_DATES|claims_combined', 256) AS issue_id,
        'standardized_claims' AS table_name,
        'incident_date,claim_logged_on,claim_processed_on' AS column_name,
        'Critical' AS severity,
        'CORRUPT_CLAIMS_DATES' AS rule_name,
        'DOCUMENTED_DQ_FINDING' AS issue_type,
        'time-like fragments such as 27:00.0 / 34:00.0 / 54:00.0' AS issue_value,
        1000 AS affected_records,
        1.0000 AS affected_ratio,
        'Treat all claim date fields as unusable until source export logic is investigated and repaired; do not compute claim_processing_days.' AS suggested_fix,
        'claims_1.json,claims_2.json' AS source_file,
        current_timestamp() AS logged_at

    UNION ALL

    SELECT
        sha2('claims|CLAIM_PROCESSED_ON_NULL_STRING|claims_combined', 256),
        'standardized_claims',
        'claim_processed_on',
        'Critical',
        'NULL_STRING_IN_PROCESSED_DATE',
        'DOCUMENTED_DQ_FINDING',
        'NULL',
        526,
        0.5260,
        'Replace literal string ''NULL'' with actual NULL and surface the issue in data-quality reporting.',
        'claims_1.json,claims_2.json',
        current_timestamp()

    UNION ALL

    SELECT
        sha2('claims|COLLISION_TYPE_QUESTION_MARK|claims_combined', 256),
        'standardized_claims',
        'collision_type',
        'Warning',
        'QUESTION_MARK_COLLISION_TYPE',
        'DOCUMENTED_DQ_FINDING',
        '?',
        178,
        0.1780,
        'Map ''?'' in collision_type to NULL and track how often the source system emits invalid categorical placeholders.',
        'claims_1.json,claims_2.json',
        current_timestamp()
),

-- Policy warning issues from standardized policy output
policy_warnings AS (
    SELECT
        sha2('policy|ZERO_OR_NULL_PREMIUM|multiple_sources', 256) AS issue_id,
        'standardized_policy' AS table_name,
        'policy_annual_premium' AS column_name,
        'Warning' AS severity,
        'ZERO_OR_NULL_PREMIUM' AS rule_name,
        'QUALITY_FLAG' AS issue_type,
        'null or non-positive premium' AS issue_value,
        COUNT(*) AS affected_records,
        ROUND(COUNT(*) * 1.0 / NULLIF(t.total_rows, 0), 4) AS affected_ratio,
        'Review policies with null or non-positive premium values before pricing and risk analysis.' AS suggested_fix,
        'multiple_sources' AS source_file,
        current_timestamp() AS logged_at
    FROM prime_insurance.silver.standardized_policy p
    CROSS JOIN (SELECT total_rows FROM totals WHERE entity = 'policy') t
    WHERE premium_quality_flag IS NOT NULL
    GROUP BY t.total_rows
),

-- Car warning issues from parsing-quality flags
car_warnings AS (
    SELECT
        sha2('cars|PARSE_FAILED|multiple_sources', 256) AS issue_id,
        'standardized_cars' AS table_name,
        'mileage,engine,max_power' AS column_name,
        'Warning' AS severity,
        'PARSE_FAILED' AS rule_name,
        'QUALITY_FLAG' AS issue_type,
        'numeric extraction failed' AS issue_value,
        COUNT(*) AS affected_records,
        ROUND(COUNT(*) * 1.0 / NULLIF(t.total_rows, 0), 4) AS affected_ratio,
        'Review raw vehicle specification strings and extend parsing regex for unsupported formats.' AS suggested_fix,
        'multiple_sources' AS source_file,
        current_timestamp() AS logged_at
    FROM prime_insurance.silver.standardized_cars c
    CROSS JOIN (SELECT total_rows FROM totals WHERE entity = 'cars') t
    WHERE extraction_quality_flag IS NOT NULL
    GROUP BY t.total_rows
),

-- Sales documented issues from source profiling
sales_doc_issues AS (
    SELECT
        sha2('sales|EMPTY_PADDING_ROWS|sales_1.csv', 256) AS issue_id,
        'standardized_sales' AS table_name,
        'car_id' AS column_name,
        'Critical' AS severity,
        'EMPTY_PADDING_ROWS' AS rule_name,
        'DOCUMENTED_DQ_FINDING' AS issue_type,
        'entirely null padded rows' AS issue_value,
        1877 AS affected_records,
        0.7500 AS affected_ratio,
        'Drop rows where car_id is null before any downstream sales processing.' AS suggested_fix,
        'sales_1.csv' AS source_file,
        current_timestamp() AS logged_at

    UNION ALL

    SELECT
        sha2('sales|EMPTY_PADDING_ROWS|Sales_2.csv', 256),
        'standardized_sales',
        'car_id',
        'Critical',
        'EMPTY_PADDING_ROWS',
        'DOCUMENTED_DQ_FINDING',
        'entirely null padded rows',
        1254,
        0.6700,
        'Drop rows where car_id is null before any downstream sales processing.',
        'Sales_2.csv',
        current_timestamp()
),

-- Combine hard failures, warnings, and documented findings
all_issues AS (
    SELECT * FROM core
    UNION ALL SELECT * FROM customer_warnings
    UNION ALL SELECT * FROM customer_doc_issues
    UNION ALL SELECT * FROM claim_doc_issues
    UNION ALL SELECT * FROM policy_warnings
    UNION ALL SELECT * FROM car_warnings
    UNION ALL SELECT * FROM sales_doc_issues
)

-- Final Silver DQ issue log output
SELECT
    issue_id,
    table_name,
    column_name,
    severity,
    rule_name,
    issue_type,
    issue_value,
    affected_records,
    affected_ratio,
    suggested_fix,
    source_file,
    logged_at
FROM all_issues;