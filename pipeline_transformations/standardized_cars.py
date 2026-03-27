import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType, LongType
from pyspark.sql.window import Window

KM_DRIVEN_MAX = 500000

# 1. PREP VIEW: Type Casting and Spec Extraction
# Read Bronze cars data and apply core Silver preparation.
# This step casts keys, parses numeric specs, and keeps lineage fields.
@dlt.view
def cars_prep():
    df = dlt.read("cars_consolidated")

    return (
        df.select(
            # Cast core car fields
            F.col("car_id").cast(LongType()).alias("car_id"),
            F.trim(F.col("name")).alias("name"),
            F.initcap(F.trim(F.col("fuel"))).alias("fuel"),
            F.initcap(F.trim(F.col("transmission"))).alias("transmission"),
            F.col("km_driven").cast(IntegerType()).alias("km_driven"),
            F.col("seats").cast(IntegerType()).alias("seats"),
            F.trim(F.col("model")).alias("model"),

            # Extract numeric values from semi-structured spec columns
            F.regexp_extract(F.col("mileage"), r"([0-9.]+)", 1).cast(DoubleType()).alias("mileage_kmpl"),
            F.regexp_extract(F.col("engine"), r"([0-9]+)", 1).cast(IntegerType()).alias("engine_cc"),
            F.regexp_extract(F.col("max_power"), r"([0-9.]+)", 1).cast(DoubleType()).alias("max_power_bhp"),
            F.regexp_extract(F.col("torque"), r"([0-9.]+)", 1).cast(DoubleType()).alias("torque_nm"),

            # Keep raw spec columns for validation checks
            F.col("mileage").alias("raw_mileage"),
            F.col("engine").alias("raw_engine"),
            F.col("max_power").alias("raw_max_power"),

            # Keep lineage fields from Bronze
            F.col("_source_file").alias("source_file"),
            F.col("_file_name").alias("file_name"),
            F.col("_file_modification_time").alias("file_modification_time"),
            F.col("_ingestion_timestamp").alias("ingestion_time"),
            F.col("_batch_id").alias("batch_id")
        )
    )

# 2. VALIDATED VIEW: Parse Quality Checks and Hard Validation Rules
# Check whether numeric extraction failed and define hard failure conditions.
# Rules: car_id must not be null and km_driven must be within allowed limit.
@dlt.view
def cars_validated():
    df = dlt.read("cars_prep")

    # Identify parse failures where raw spec data exists but numeric extraction failed
    parse_failed_cond = (
        (F.col("raw_mileage").isNotNull() & (F.trim(F.col("raw_mileage")) != "") & F.col("mileage_kmpl").isNull()) |
        (F.col("raw_engine").isNotNull() & (F.trim(F.col("raw_engine")) != "") & F.col("engine_cc").isNull()) |
        (F.col("raw_max_power").isNotNull() & (F.trim(F.col("raw_max_power")) != "") & F.col("max_power_bhp").isNull())
    )

    return (
        df
        .withColumn(
            # Flag records where spec extraction did not work fully
            "extraction_quality_flag",
            F.when(parse_failed_cond, F.lit("PARSE_FAILED")).otherwise(F.lit(None))
        )
        .withColumn(
            # Quarantine records with missing car_id or mileage outlier
            "failure_reason",
            F.when(F.col("car_id").isNull(), F.lit("MISSING_CAR_ID"))
             .when(F.col("km_driven") > KM_DRIVEN_MAX, F.lit("KM_OUTLIER"))
             .otherwise(F.lit(None))
        )
    )

# 3. QUARANTINE TABLE: Failed Car Records
# Store records that fail hard validation rules instead of dropping them silently.
# These rows remain available for audit and review.
@dlt.table(
    name="prime_insurance.silver.quarantine_cars",
    comment="Cars failing hard Silver validation rules."
)
def quarantine_cars():
    return dlt.read("cars_validated").filter(F.col("failure_reason").isNotNull())

# 4. FINAL STANDARDIZED TABLE: Clean Silver Cars Output
# Keep only valid car records and deduplicate by car_id.
# Latest modified and latest ingested record is kept when duplicates exist.
@dlt.table(
    name="prime_insurance.silver.standardized_cars",
    comment="Unified, parsed, validated, deduplicated Silver cars table."
)
@dlt.expect("car_id_present", "car_id IS NOT NULL")
@dlt.expect("valid_km_driven", "km_driven <= 500000")
def cars_silver():
    # Keep only records that passed hard validation
    df = dlt.read("cars_validated").filter(F.col("failure_reason").isNull())

    # Deduplicate by car_id using latest file modification and ingestion time
    w = Window.partitionBy("car_id").orderBy(
        F.col("file_modification_time").desc_nulls_last(),
        F.col("ingestion_time").desc_nulls_last()
    )

    return (
        df
        .withColumn("dedup_rank", F.row_number().over(w))
        .filter(F.col("dedup_rank") == 1)
        .withColumn(
            # Mark records with parsing issues as FLAGGED, others as CLEAN
            "record_status",
            F.when(F.col("extraction_quality_flag").isNotNull(), F.lit("FLAGGED"))
             .otherwise(F.lit("CLEAN"))
        )
        .select(
            "car_id", "name", "fuel", "transmission", "km_driven",
            "mileage_kmpl", "engine_cc", "max_power_bhp", "torque_nm", "seats", "model",
            "extraction_quality_flag", "record_status",
            "source_file", "file_name", "file_modification_time", "ingestion_time", "batch_id"
        )
    )