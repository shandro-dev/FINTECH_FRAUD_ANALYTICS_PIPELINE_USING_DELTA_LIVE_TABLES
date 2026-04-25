from pyspark import pipelines as dp
from pyspark.sql.functions import to_date, col

# USERS TABLE
@dp.table(
    name="fintech_fraud_analytics_catalog.bronze.users",
    comment="incremental ingst from raw_source to bronze layer for dim table- users",
    partition_cols=["load_date"]
)
def bronze_csv_data():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .option("cloudFiles.schemaLocation", "/Volumes/fintech_fraud_analytics_catalog/raw/users/_schema/")
            .load("/Volumes/fintech_fraud_analytics_catalog/raw/users")
            .withColumn("load_date", to_date(col("load_timestamp")))
    )


# MERCHANTS TABLE
@dp.table(
    name="fintech_fraud_analytics_catalog.bronze.merchants",
    comment="incremental ingst from raw_source to bronze layer for dim table- merchants",
    partition_cols=["load_date"]
)
def bronze_csv_data():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .option("cloudFiles.schemaLocation", "/Volumes/fintech_fraud_analytics_catalog/raw/merchants/_schema/")
            .load("/Volumes/fintech_fraud_analytics_catalog/raw/merchants")
            .withColumn("load_date", to_date(col("load_timestamp")))
    )


# DEVICES TABLE
@dp.table(
    name="fintech_fraud_analytics_catalog.bronze.devices",
    comment="incremental ingst from raw_source to bronze layer for dim table- devices",
    partition_cols=["load_date"]
)
def bronze_csv_data():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .option("cloudFiles.schemaLocation", "/Volumes/fintech_fraud_analytics_catalog/raw/devices/_schema/")
            .load("/Volumes/fintech_fraud_analytics_catalog/raw/devices")
            .withColumn("load_date", to_date(col("load_timestamp")))
    )



# TRANSACTIONS TABLE (FACT)
@dp.table(
    name="fintech_fraud_analytics_catalog.bronze.transactions",
    comment="incremental ingst from raw_source to bronze layer for dim table- transactions",
    partition_cols=["load_date"]
)
def bronze_csv_data():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .option("cloudFiles.schemaLocation", "/Volumes/fintech_fraud_analytics_catalog/raw/transactions/_schema/")
            .load("/Volumes/fintech_fraud_analytics_catalog/raw/transactions")
            .withColumn("load_date", to_date(col("load_timestamp")))
    )



# LOGINS TABLE (FACT)
@dp.table(
    name="fintech_fraud_analytics_catalog.bronze.logins",
    comment="incremental ingst from raw_source to bronze layer for dim table- devices",
    partition_cols=["load_date"]
)
def bronze_csv_data():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .option("cloudFiles.schemaLocation", "/Volumes/fintech_fraud_analytics_catalog/raw/logins/_schema/")
            .load("/Volumes/fintech_fraud_analytics_catalog/raw/logins")
            .withColumn("load_date", to_date(col("load_timestamp")))
    )
    


