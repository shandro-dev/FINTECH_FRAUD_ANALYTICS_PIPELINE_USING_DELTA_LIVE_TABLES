from pyspark import pipelines as dp
from pyspark.sql.functions import *


def users_quarantine_condition(df):
    return (
        ((col("kyc_status") == "rejected") & col("id_document_type").isNotNull()) |
        ((col("kyc_status") == "verified") & col("id_document_type").isNull()) |
        ((col("user_status") == "active") & (col("kyc_status") == "rejected")) |
        ((col("user_risk_segment") == "high") & (col("is_mfa_enabled") == False)) |
        col("user_id").isNull() |
        col("email").isNull() |
        col("country").isNull() |
        (~col("email").rlike("^[A-Za-z0-9+_.-]+@[A-Za-z0-9.-]+$")) |
        (col("signup_date") > current_date())
    )

@dp.table(
    name="fintech_fraud_analytics_catalog.quarantine.users",
)
def quarantine_users():
    df = dp.read_stream("fintech_fraud_analytics_catalog.bronze.users")
    return df.filter(users_quarantine_condition(df))


@dp.table(
    name="fintech_fraud_analytics_catalog.silver.t_users",
    temporary=True
)
def silver_users():
    df = dp.read_stream("fintech_fraud_analytics_catalog.bronze.users")
    df =  df.filter(~users_quarantine_condition(df))
    df = df.withColumn("name", initcap(trim(col("name")))) \
       .withColumn("email", lower(trim(col("email")))) \
       .withColumn("country", initcap(trim(col("country")))) \
       .withColumn("occupation", initcap(trim(col("occupation"))))
    df = df.withColumn("kyc_status", lower(col("kyc_status"))) \
       .withColumn("user_status", lower(col("user_status"))) \
       .withColumn("acquisition_channel", lower(col("acquisition_channel")))
    df = df.withColumn("signup_date", to_date(col("signup_date"))) \
       .withColumn("load_timestamp", to_timestamp(col("load_timestamp"))) \
       .withColumn("is_mfa_enabled", col("is_mfa_enabled").cast("boolean"))
    df = df.withColumn("user_tenure_days", datediff(current_date(), col("signup_date")))
    df = df.withColumn(
    "is_kyc_verified",
    when(col("kyc_status") == "verified", True).otherwise(False)
    )

    df = df.withColumn(
    "is_high_risk",
    when(col("user_risk_segment") == "high", True).otherwise(False)
    )

    df = df.withColumn(
    "user_tenure_bucket",
    when(col("user_tenure_days") < 30, "new")
    .when(col("user_tenure_days") < 180, "growing")
    .otherwise("mature")
    )

    return df


dp.create_target_table(
    name="fintech_fraud_analytics_catalog.silver.users",
    partition_cols=["load_date"]
)
dlt.apply_changes(
    target="fintech_fraud_analytics_catalog.silver.users",
    source="fintech_fraud_analytics_catalog.silver.t_users", 
    keys=["user_id"],
    sequence_by=col("load_timestamp"),
    stored_as_scd_type="2"
)
