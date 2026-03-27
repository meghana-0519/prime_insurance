import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, DoubleType, LongType, DateType
from pyspark.sql.window import Window

# 1. PREP VIEW: Normalization & Type Casting
# Read Bronze policy data and apply basic Silver preparation.
# This step casts keys, parses dates, standardizes state input, and keeps lineage fields.
@dlt.view
def policy_prep():
    # Reading from the bronze consolidated table
    df = dlt.read("policy_consolidated")

    return (
        df.select(
            # Clean and cast policy, car, and customer keys
            F.trim(F.col("policy_number")).cast(StringType()).alias("policy_number"),
            F.trim(F.col("car_id")).cast(IntegerType()).alias("car_id"),
            F.trim(F.col("customer_id")).cast(IntegerType()).alias("customer_id"),

            # Parse policy bind date into date type
            F.to_date(F.trim(F.col("policy_bind_date")), "yyyy-MM-dd").alias("policy_bind_date"),

            # Standardize raw state value for lookup
            F.upper(F.trim(F.col("policy_state"))).cast(StringType()).alias("raw_policy_state"),

            # Cast policy coverage and premium fields
            F.trim(F.col("policy_csl")).cast(StringType()).alias("policy_csl"),
            F.col("policy_deductable").cast(IntegerType()).alias("policy_deductable"),
            F.col("policy_annual_premium").cast(DoubleType()).alias("policy_annual_premium"),
            F.col("umbrella_limit").cast(LongType()).alias("umbrella_limit"),

            # Keep lineage fields from Bronze
            F.col("_source_file").alias("source_file"),
            F.col("_ingestion_timestamp").alias("ingestion_time")
        )
    )

# 2. VALIDATED VIEW: Join with Static States & Feature Engineering
# Join with the static state table and derive policy coverage fields.
# Also define warning flags and quarantine rules for invalid policy records.
@dlt.view
def policy_validated():
    prep_df = dlt.read("policy_prep")

    # State lookup table used for state_id and standard state name mapping
    df_static = spark.table("prime_insurance.silver.static_us_states").select(
        F.col("state_id").cast(IntegerType()),
        F.upper(F.trim(F.col("state_code"))).alias("ref_code"),
        F.upper(F.trim(F.col("state_name"))).alias("ref_name"),
        F.col("state_name").alias("master_state_name")
    )

    return (
        prep_df.alias("p")
        .join(df_static.alias("s"),
            # Match raw policy state using state code or full state name
            (F.col("p.raw_policy_state") == F.col("s.ref_code")) |
            (F.col("p.raw_policy_state") == F.col("s.ref_name")), 
            "left"
        )
        # Split CSL field into lower and upper coverage values
        .withColumn("coverage_min", F.split(F.col("policy_csl"), "/").getItem(0).cast(IntegerType()))
        .withColumn("coverage_max", F.split(F.col("policy_csl"), "/").getItem(1).cast(IntegerType()))
        # Flag policies where annual premium is missing or non-positive
        .withColumn("premium_quality_flag",
            F.when(F.col("policy_annual_premium").isNull() | (F.col("policy_annual_premium") <= 0),
                   F.lit("ZERO_OR_NULL_PREMIUM")).otherwise(F.lit(None)))
        # Rule: policy_number must exist and umbrella_limit must not be negative
        # Consequence: quarantine if either rule fails
        .withColumn("failure_reason",
            F.when(F.col("p.policy_number").isNull() | (F.trim(F.col("p.policy_number")) == ""), F.lit("MISSING_POLICY_NUMBER"))
             .when(F.col("p.umbrella_limit") < 0, F.lit("NEGATIVE_UMBRELLA"))
             .otherwise(F.lit(None)))
        .select("p.*", "s.state_id", "s.master_state_name", "coverage_min", "coverage_max", "premium_quality_flag", "failure_reason")
    )

# 3. QUARANTINE TABLE: Failed Policy Records
# Store policies that fail core validation rules.
# These records stay available for audit and compliance review.
@dlt.table(
    name="prime_insurance.silver.quarantine_policy",
    comment="Policies missing primary keys or failing core umbrella limits."
)
def quarantine_policy():
    return dlt.read("policy_validated").filter(F.col("failure_reason").isNotNull())

# 4. FINAL STANDARDIZED TABLE: Clean Silver Policy Output
# Keep only valid policy records and deduplicate by policy_number.
# Latest ingested record is kept when duplicates exist.
@dlt.table(
    name="prime_insurance.silver.standardized_policy",
    comment="Final Cleaned Policy Registry. Deduplicated by policy_number."
)
@dlt.expect_or_drop("valid_policy_id", "policy_number IS NOT NULL")
def policy_silver():
    # Only keep records that passed the failure check
    df = dlt.read("policy_validated").filter(F.col("failure_reason").isNull())

    # Deduplicate by policy_number using latest ingestion_time
    window_spec = Window.partitionBy("policy_number").orderBy(F.col("ingestion_time").desc())

    return (
        df.withColumn("rn", F.row_number().over(window_spec))
        .filter("rn = 1")
        .select(
            "policy_number",
            "policy_bind_date",
            F.col("state_id"),
            # Use standard state name if matched, else keep raw state value
            F.coalesce(F.col("master_state_name"), F.col("raw_policy_state")).alias("policy_state"),
            "policy_csl",
            "coverage_min",
            "coverage_max",
            "policy_deductable",
            "policy_annual_premium",
            "umbrella_limit",
            "car_id",
            "customer_id",
            "premium_quality_flag",
            "source_file",
            "ingestion_time"
        )
    )