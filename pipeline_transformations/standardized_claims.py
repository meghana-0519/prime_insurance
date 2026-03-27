import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, FloatType, DateType
from pyspark.sql.window import Window

# 1. PREP VIEW: Type Casting & Date Cleaning
# Read Bronze claims data and apply core Silver cleanup.
# This step casts keys, standardizes text, handles placeholders, and keeps lineage fields.
@dlt.view
def claims_prep():
    # Reading from the consolidated bronze layer
    df = dlt.read("claims_consolidated")

    return (
        df.select(
            # Clean and cast claim and policy keys
            F.trim(F.col("ClaimID")).cast(IntegerType()).alias("claim_id"),
            F.trim(F.col("PolicyID")).cast(IntegerType()).alias("policy_id"),

            # Standardize location and claim text fields
            F.upper(F.trim(F.col("incident_state"))).cast(StringType()).alias("raw_incident_state"),
            F.initcap(F.trim(F.col("incident_city"))).cast(StringType()).alias("incident_city"),
            F.trim(F.col("incident_location")).cast(StringType()).alias("incident_location"),
            F.trim(F.col("incident_type")).cast(StringType()).alias("incident_type"),
            F.trim(F.col("incident_severity")).cast(StringType()).alias("incident_severity"),
            F.trim(F.col("authorities_contacted")).cast(StringType()).alias("authorities_contacted"),

            # Replace placeholder values like ? with null
            F.when(F.trim(F.col("collision_type")) == "?", None)
             .otherwise(F.trim(F.col("collision_type"))).cast(StringType()).alias("collision_type"),

            # Convert string NULL values to real nulls for numeric claim amounts
            F.when(F.upper(F.trim(F.col("injury").cast("string"))) == "NULL", None)
             .otherwise(F.col("injury")).cast(FloatType()).alias("injury_claim"),

            F.when(F.upper(F.trim(F.col("property").cast("string"))) == "NULL", None)
             .otherwise(F.col("property")).cast(FloatType()).alias("property_claim"),

            F.when(F.upper(F.trim(F.col("vehicle").cast("string"))) == "NULL", None)
             .otherwise(F.col("vehicle")).cast(FloatType()).alias("vehicle_claim"),

            # Standardize YES/NO type flags
            F.when(F.upper(F.trim(F.col("property_damage"))).isin("Y", "YES"), F.lit("YES"))
             .when(F.upper(F.trim(F.col("property_damage"))).isin("N", "NO"), F.lit("NO"))
             .otherwise(None).cast(StringType()).alias("property_damage"),

            F.when(F.upper(F.trim(F.col("police_report_available"))).isin("Y", "YES"), F.lit("YES"))
             .when(F.upper(F.trim(F.col("police_report_available"))).isin("N", "NO"), F.lit("NO"))
             .otherwise(None).cast(StringType()).alias("police_report_available"),

            F.when(F.upper(F.trim(F.col("Claim_Rejected"))) == "YES", F.lit("Y"))
             .when(F.upper(F.trim(F.col("Claim_Rejected"))) == "NO", F.lit("N"))
             .otherwise(None).cast(StringType()).alias("claim_rejected"),

            # Parse date fields; invalid source values become null
            F.to_date(F.trim(F.col("incident_date").cast("string"))).alias("incident_date"),
            F.to_date(F.trim(F.col("Claim_Logged_On").cast("string"))).alias("claim_logged_on"),
            F.to_date(F.trim(F.col("Claim_Processed_On").cast("string"))).alias("claim_processed_on"),

            # Cast count-based fields
            F.col("number_of_vehicles_involved").cast(IntegerType()).alias("number_of_vehicles_involved"),
            F.col("bodily_injuries").cast(IntegerType()).alias("bodily_injuries"),
            F.col("witnesses").cast(IntegerType()).alias("witnesses"),

            # Keep lineage fields from Bronze
            F.col("_source_file").alias("source_file"),
            F.col("_ingestion_timestamp").alias("ingestion_time")
        )
    )

# 2. VALIDATED VIEW: State ID Lookup & Field Calculations
# Join with static state reference data and derive processing days.
# Rule: claim_id must not be null. Consequence: quarantine if missing.
@dlt.view
def claims_validated():
    prep_df = dlt.read("claims_prep")

    # State lookup table used for state_id and standard state name mapping
    df_static = spark.table("prime_insurance.silver.static_us_states").select(
        F.col("state_id").cast(IntegerType()),
        F.upper(F.col("state_code")).alias("ref_code"),
        F.upper(F.col("state_name")).alias("ref_name"),
        F.col("state_name").alias("master_state_name")
    )

    return (
        prep_df.alias("c")
        .join(df_static.alias("s"),
            # Match incident state using state code or full state name
            (F.col("c.raw_incident_state") == F.col("s.ref_code")) |
            (F.col("c.raw_incident_state") == F.col("s.ref_name")), "left")
        
        # Calculate claim processing days when both dates are available
        .withColumn("claim_processing_days", 
                    F.datediff(F.col("claim_processed_on"), F.col("claim_logged_on")).cast(IntegerType()))
        
        # Mark records for quarantine when claim_id is missing
        .withColumn("failure_reason",
            F.when(F.col("c.claim_id").isNull(), F.lit("MISSING_CLAIM_ID"))
             .otherwise(F.lit(None)))
        
        .select(
            "c.*", 
            "s.state_id", 
            "s.master_state_name", 
            "claim_processing_days", 
            "failure_reason"
        )
    )

# 3. QUARANTINE TABLE: Failed Claim Records
# Store records that fail the core claim_id rule.
# These records stay available for audit and review.
@dlt.table(
    name="silver.quarantine_claims",
    comment="Claims failing Silver validation (Missing ID)."
)
def quarantine_claims():
    return dlt.read("claims_validated").filter(F.col("failure_reason").isNotNull())

# 4. STANDARDIZED TABLE: Final Clean Silver Claims Output
# Keep only valid claim records and deduplicate by claim_id.
# Latest ingested record is kept when duplicates exist.
@dlt.table(
    name="silver.standardized_claims",
    comment="Cleaned, Typed, and State-mapped Claims Registry."
)
def standardized_claims():
    # Only process records that passed the failure check
    df = dlt.read("claims_validated").filter(F.col("failure_reason").isNull())

    # Deduplicate by claim_id using latest ingestion_time
    window_spec = Window.partitionBy("claim_id").orderBy(F.col("ingestion_time").desc())

    return (
        df.withColumn("rn", F.row_number().over(window_spec))
        .filter("rn = 1")
        .select(
            "claim_id",
            "policy_id",
            "state_id",
            F.col("master_state_name").alias("incident_state"),
            "incident_city",
            "incident_date",
            "incident_type",
            "collision_type",
            "incident_severity",
            "injury_claim",
            "property_claim",
            "vehicle_claim",
            "authorities_contacted",
            "number_of_vehicles_involved",
            "property_damage",
            "bodily_injuries",
            "witnesses",
            "police_report_available",
            "claim_rejected",
            "claim_logged_on",
            "claim_processed_on",
            "claim_processing_days",
            "source_file",
            "ingestion_time"
        )
    )