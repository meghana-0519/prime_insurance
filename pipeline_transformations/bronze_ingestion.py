import dlt
from pyspark.sql.functions import current_timestamp, col, lit
import uuid

# Global path for the Unity Catalog Volume where source files are landing
BASE_PATH = "/Volumes/prime_insurance/bronze/raw_landing"

# ─── Metadata Decision: Traceability ───
# We add file paths and ingestion timestamps to every record. 
# This ensures that if a data quality issue is found later, 
# we can trace it back to the exact source file and arrival time.
def add_metadata(df):
    return (
        df
        .withColumn("_source_file",         col("_metadata.file_path"))
        .withColumn("_file_name",            col("_metadata.file_name"))
        .withColumn("_file_modification_time", col("_metadata.file_modification_time"))
        .withColumn("_ingestion_timestamp",  current_timestamp())
        .withColumn("_batch_id",             col("_metadata.file_path"))  
    )


# ===== CUSTOMERS: Consolidation Logic =====
# Purpose: Unify 7 regional files into a single raw history table.
# Key Decision: We set inferColumnTypes=false. Because headers like 'cust_id' 
# and 'CustomerID' vary across files, we read everything as strings to prevent 
# the pipeline from crashing during the initial load.
@dlt.table(
    name="customers_consolidated",
    comment="Bronze: raw customer records from all 7 regional CSV files. No transformations applied."
)
def customers_bronze():
    return add_metadata(
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns") # Handles varying headers
        .option("cloudFiles.inferColumnTypes", "false")   
        .option("header", "true")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("pathGlobFilter", "*[Cc]ustomers*.csv") # Captures all 7 customer files
        .load(BASE_PATH)
    )


# ===== SALES: Sparse Data Handling =====
# Purpose: Capture all vehicle transaction records.
# Key Decision: We use Auto Loader (cloudFiles) to handle the heavy padding 
# and empty rows found in sales_1 and sales_2 without losing the raw data integrity.
@dlt.table(
    name="sales_consolidated",
    comment="Bronze: raw sales records from multiple CSVs."
)
def sales_bronze():
    return add_metadata(
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("header", "true")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("pathGlobFilter", "*[Ss]ales*.csv")
        .load(BASE_PATH)
    )


# ===== CARS: Technical Specs Ingestion =====
# Purpose: Maintain a technical catalog of all vehicles (mileage, engine, etc.).
# Key Decision: Units like 'kmpl' or 'CC' are kept as-is in this layer. 
# We ignore type inference here to ensure the string-based specs don't cause errors.
@dlt.table(
    name="cars_consolidated",
    comment="Bronze: raw vehicle technical specifications."
)
def cars_bronze():
    return add_metadata(
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("header", "true")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("pathGlobFilter", "*[Cc]ars*.csv")
        .load(BASE_PATH)
    )


# ===== POLICY: Central Hub Ingestion =====
# Purpose: The primary connector between Customers and Cars.
# Key Decision: While this is the cleanest file, we still treat it as raw text 
# to ensure the 'umbrella_limit' (including outliers) is captured for analysis in Silver.
@dlt.table(
    name="policy_consolidated",
    comment="Bronze: raw policy records from policy.csv."
)
def policy_bronze():
    return add_metadata(
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("header", "true")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("pathGlobFilter", "*[Pp]olicy*.csv")
        .load(BASE_PATH)
    )


# ===== CLAIMS: Semi-Structured JSON Handling =====
# Purpose: Record incident reports and injury/property loss data.
# Key Decision: Using multiLine=true is critical here because the claims data 
# is stored in JSON arrays. We ingest the corrupted date fragments and 'NULL' 
# strings exactly as they are to fix them later in the Silver layer.
@dlt.table(
    name="claims_consolidated",
    comment="Bronze: raw claims records from claims_1.json and claims_2.json."
)
def claims_bronze():
    return add_metadata(
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("multiLine", "true") # Essential for the array-based JSON source
        .option("cloudFiles.includeExistingFiles", "true")
        .option("pathGlobFilter", "*[Cc]laims*.json")
        .load(BASE_PATH)
    )
