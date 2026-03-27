import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, FloatType, TimestampType
from pyspark.sql.window import Window

# 1. PREP VIEW: Type Casting, Basic Standardization, and Date Parsing
# Read Bronze sales data and apply basic Silver cleanup.
# This step casts keys, parses dates, standardizes text, and keeps lineage fields.
@dlt.view
def sales_prep():
    df = dlt.read("sales_consolidated")

    return (
        df.select(
            # Clean and cast business keys
            F.trim(F.col("sales_id")).cast(IntegerType()).alias("sales_id"),
            F.trim(F.col("car_id")).cast(IntegerType()).alias("car_id"),

            # Parse source date strings into timestamps
            F.to_timestamp(F.trim(F.col("ad_placed_on")), "dd-MM-yyyy HH:mm").alias("ad_placed_on"),
            F.to_timestamp(F.trim(F.col("sold_on")), "dd-MM-yyyy HH:mm").alias("sold_on"),

            # Cast selling price to numeric type
            F.col("original_selling_price").cast(FloatType()).alias("selling_price"),

            # Standardize text fields
            F.upper(F.trim(F.col("State"))).cast(StringType()).alias("raw_state_input"),
            F.initcap(F.trim(F.col("City"))).cast(StringType()).alias("city"),
            F.initcap(F.trim(F.col("Region"))).cast(StringType()).alias("region"),
            F.trim(F.col("seller_type")).cast(StringType()).alias("seller_type"),
            F.trim(F.col("owner")).cast(StringType()).alias("owner_type"),

            # Keep lineage fields from Bronze
            F.col("_source_file").alias("source_file"),
            F.col("_ingestion_timestamp").alias("ingestion_time")
        )
    )

# 2. VALIDATED VIEW: State Lookup Enrichment and Failure Detection
# Join with static state reference data and identify invalid sales records.
# Rule: sales_id must not be null. Consequence: quarantine if missing.
@dlt.view
def sales_validated():
    prep_df = dlt.read("sales_prep")

    # State lookup table used for standard state_id and state name mapping
    df_static = spark.table("prime_insurance.silver.static_us_states").select(
        F.col("state_id").cast(IntegerType()),
        F.upper(F.trim(F.col("state_code"))).alias("ref_code"),
        F.upper(F.trim(F.col("state_name"))).alias("ref_name"),
        F.col("state_name").alias("master_state_name")
    )

    return (
        prep_df.alias("s")
        .join(
            df_static.alias("ref"),
            # Match on either state code or full state name
            (F.col("s.raw_state_input") == F.col("ref.ref_code")) |
            (F.col("s.raw_state_input") == F.col("ref.ref_name")),
            "left"
        )
        .withColumn(
            "failure_reason",
            F.when(F.col("s.sales_id").isNull(), F.lit("MISSING_SALES_ID"))
             .otherwise(F.lit(None))
        )
        .select(
            "s.*",
            "ref.state_id",
            "ref.master_state_name",
            "failure_reason"
        )
    )

# 3. QUARANTINE TABLE: Failed Sales Records
# Store records that fail validation instead of dropping them silently.
# These records stay available for audit and compliance review.
@dlt.table(
    name="silver.quarantine_sales",
    comment="Sales records missing a valid sales_id."
)
def quarantine_sales():
    return dlt.read("sales_validated").filter(F.col("failure_reason").isNotNull())

# 4. STANDARDIZED TABLE: Final Clean Silver Sales Output
# Keep only valid records and deduplicate by sales_id.
# Latest ingested record is kept when duplicates exist.
@dlt.table(
    name="silver.standardized_sales",
    comment="Final Registry. Deduplicated by sales_id (Latest wins)."
)
@dlt.expect_or_drop("valid_sales_id", "sales_id IS NOT NULL")
def standardized_sales():
    # Keep only records that passed validation
    df = dlt.read("sales_validated").filter(F.col("failure_reason").isNull())

    # Deduplicate by sales_id using latest ingestion_time
    window_spec = Window.partitionBy("sales_id").orderBy(F.col("ingestion_time").desc())

    return (
        df.withColumn("rn", F.row_number().over(window_spec))
        .filter("rn = 1")
        .select(
            "sales_id",
            "car_id",
            "state_id",
            # Use mapped state name if available, else keep raw state value
            F.coalesce(F.col("master_state_name"), F.col("raw_state_input")).alias("state"),
            "city",
            "region",
            "ad_placed_on",
            "sold_on",
            "selling_price",
            "seller_type",
            "owner_type",
            "source_file",
            "ingestion_time"
        )
    )