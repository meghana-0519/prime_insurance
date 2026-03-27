import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, FloatType
from pyspark.sql.window import Window

# CONFIGURATION & VALIDATION LISTS
VALID_REGIONS = ["East", "West", "Central", "South", "North"]
VALID_EDU_LIST = ["primary", "secondary", "tertiary"]
VALID_MARITAL_LIST = ["Married", "Single", "Divorced"]

# 1. PREP VIEW: Type Casting & Smart Swaps
@dlt.view
def customers_prep():
    df = dlt.read("customers_consolidated")
    
    df_logic = df.withColumn("tmp_marital", F.initcap(F.trim(F.coalesce(F.col("Marital"), F.col("Marital_status"))))) \
                 .withColumn("tmp_edu", F.lower(F.trim(F.coalesce(F.col("Education"), F.col("Edu")))))

    return (
        df_logic.select(
            F.trim(F.coalesce(F.col("CustomerID"), F.col("Customer_ID"), F.col("cust_id"))).cast(IntegerType()).alias("customer_id"),
            F.trim(F.coalesce(F.col("Region"), F.col("Reg"))).cast(StringType()).alias("raw_region"),
            F.upper(F.trim(F.col("State"))).cast(StringType()).alias("raw_state_input"),
            F.initcap(F.trim(F.coalesce(F.col("City"), F.col("City_in_state")))).cast(StringType()).alias("city"),
            F.initcap(F.trim(F.col("Job"))).cast(StringType()).alias("job"),
            F.when(F.col("tmp_edu").isin([m.lower() for m in VALID_MARITAL_LIST]), F.initcap(F.col("tmp_edu")))
             .otherwise(F.col("tmp_marital")).cast(StringType()).alias("marital"),
            F.when(F.lower(F.col("tmp_marital")).isin(*(VALID_EDU_LIST + ["terto"])), 
                   F.when(F.lower(F.col("tmp_marital")) == "terto", F.lit("tertiary"))
                    .otherwise(F.lower(F.col("tmp_marital"))))
             .when(F.col("tmp_edu") == "terto", F.lit("tertiary"))
             .otherwise(F.col("tmp_edu")).cast(StringType()).alias("edu_recovered"),
            F.col("Balance").cast(FloatType()).alias("balance"),
            F.col("Default").cast(IntegerType()).alias("default_flag"),
            F.col("HHInsurance").cast(IntegerType()).alias("hh_insurance"),
            F.col("CarLoan").cast(IntegerType()).alias("car_loan"),
            F.col("_source_file").cast(StringType()).alias("source_file"),
            F.col("_ingestion_timestamp").alias("ingestion_time")
        )
        .withColumn(
            "education", 
            F.when(F.col("edu_recovered").isin(*VALID_EDU_LIST), F.col("edu_recovered"))
             .otherwise(F.lit("unknown")) 
        )
    )

# 2. VALIDATED VIEW: State Join & Region Standardization
@dlt.view
def customers_validated():
    prep_df = dlt.read("customers_prep")
    df_static = spark.table("prime_insurance.silver.static_us_states").select(
        F.col("state_id").cast(IntegerType()),
        F.upper(F.trim(F.col("state_code"))).alias("ref_code"),
        F.upper(F.trim(F.col("state_name"))).alias("ref_name"),
        F.col("state_name").cast(StringType()).alias("master_state_name")
    )

    return (
        prep_df.alias("c")
        .join(
            df_static.alias("s"),
            (F.col("c.raw_state_input") == F.col("s.ref_code")) | 
            (F.col("c.raw_state_input") == F.col("s.ref_name")),
            "left"
        )
        .withColumn("final_state_name", F.coalesce(F.col("s.master_state_name"), F.col("c.raw_state_input")))
        .withColumn(
            "standardized_region",
            F.when(F.upper(F.col("c.raw_region")).isin("W", "WEST"), F.lit("West"))
             .when(F.upper(F.col("c.raw_region")).isin("C", "CENTRAL"), F.lit("Central"))
             .when(F.upper(F.col("c.raw_region")).isin("E", "EAST"), F.lit("East"))
             .when(F.upper(F.col("c.raw_region")).isin("S", "SOUTH"), F.lit("South"))
             .when(F.upper(F.col("c.raw_region")).isin("N", "NORTH"), F.lit("North"))
             .otherwise(F.initcap(F.col("c.raw_region"))).cast(StringType())
        )
        .select("c.*", "s.state_id", "final_state_name", "standardized_region")
    )

# 3. QUARANTINE TABLE: Null IDs & Cross-Regional Duplicates
@dlt.table(
    name="silver.quarantine_customers",
    comment="Records with null IDs or identified as secondary IDs for the same physical customer."
)
def quarantine_customers():
    validated_df = dlt.read("customers_validated")
    
    # Condition 1: Missing Customer ID
    null_id_df = validated_df.filter(F.col("customer_id").isNull())
    
    # Condition 2: Cross-Regional Duplicates (Same person, different ID)
    # We define a "Natural Key" window to find the ~12% inflation
    window_natural = Window.partitionBy("city", "job", "marital", "education") \
                           .orderBy(F.col("ingestion_time").desc(), F.col("customer_id").desc())
    
    cross_id_dupes = validated_df.filter(F.col("customer_id").isNotNull()) \
        .withColumn("rn_natural", F.row_number().over(window_natural)) \
        .filter("rn_natural > 1") \
        .drop("rn_natural")

    return null_id_df.unionByName(cross_id_dupes, allowMissingColumns=True)

# 4. FINAL STANDARDIZED TABLE
@dlt.table(
    name="silver.standardized_customers",
    comment="Final Registry. Deduplicated by System ID and Natural PII Attributes."
)
def standardized_customers():
    # Only process records with valid IDs
    df = dlt.read("customers_validated").filter(F.col("customer_id").isNotNull())

    # STEP 1: Deduplicate by Customer ID (Intra-region deduplication)
    window_id = Window.partitionBy("customer_id").orderBy(F.col("ingestion_time").desc())
    df_id_clean = df.withColumn("rn_id", F.row_number().over(window_id)).filter("rn_id = 1")
    
    # STEP 2: Cross-Regional Deduplication (Inter-region deduplication)
    # Identify unique human entities using PII proxies to fix 12% inflation
    window_natural = Window.partitionBy("city", "job", "marital", "education") \
                           .orderBy(F.col("ingestion_time").desc(), F.col("customer_id").desc())
    
    return (
        df_id_clean
        .withColumn("rn_global", F.row_number().over(window_natural))
        .filter("rn_global = 1")
        .select(
            F.col("customer_id").alias("system_customer_id"),
            F.col("state_id"), 
            F.col("final_state_name").alias("state"),
            F.col("standardized_region").alias("region"),
            "city", "job", "marital", "education", 
            "balance", "hh_insurance", "car_loan", 
            "source_file", "ingestion_time"
        )
    )