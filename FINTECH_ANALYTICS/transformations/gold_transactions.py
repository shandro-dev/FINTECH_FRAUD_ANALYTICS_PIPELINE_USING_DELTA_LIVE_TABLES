from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.table(
    name="fintech_fraud_analytics_catalog.gold.transaction_details",
    partition_cols=["load_date"]
)
def transaction_details():
    transaction_df = dp.read_stream("fintech_fraud_analytics_catalog.silver.transactions")
    user_df = dp.read("fintech_fraud_analytics_catalog.silver.users")
    device_df = dp.read("fintech_fraud_analytics_catalog.silver.devices")
    merchant_df = dp.read("fintech_fraud_analytics_catalog.silver.merchants")

    transaction_df = transaction_df.withColumn(
        "transaction_timestamp",
        to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX")
    )
    user_df = user_df.filter(col("__END_AT").isNull())
    device_df = device_df.filter(col("__END_AT").isNull())
    merchant_df = merchant_df.filter(col("__END_AT").isNull())

    df = transaction_df.alias("t") \
        .join(
            user_df.alias("u"),
            col("t.user_id") == col("u.user_id"),
            "left"
        ) \
        .join(
            device_df.alias("d"),
            col("t.device_id") == col("d.device_id"),
            "left"
        ) \
        .join(
            merchant_df.alias("m"),
            col("t.merchant_id") == col("m.merchant_id"),
            "left"
        )

    df=df.select(
        col("t.*"),
        col("u.name").alias("user_name"),
        col("u.email").alias("user_email"),
        col("u.country").alias("user_country"),
        col("u.kyc_status"),
        col("u.user_status"),
        col("m.merchant_name"),
        col("m.category").alias("merchant_category"),
        col("m.country").alias("merchant_country"),
        col("m.settlement_currency"),
        col("d.device_type"),
        col("d.is_rooted_jailbroken"),
        col("d.is_vpn_detected"),
        col("d.biometric_enabled")
    )



    return df