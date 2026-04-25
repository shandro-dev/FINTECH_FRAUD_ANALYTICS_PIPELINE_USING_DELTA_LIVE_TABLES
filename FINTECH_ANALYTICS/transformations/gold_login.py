from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.table(
    name="fintech_fraud_analytics_catalog.gold.login_details",
    partition_cols=["load_date"]
)
def login_details():

    login_df  = dp.read_stream("fintech_fraud_analytics_catalog.silver.logins")
    user_df   = dp.read("fintech_fraud_analytics_catalog.silver.users")
    device_df = dp.read("fintech_fraud_analytics_catalog.silver.devices")


    login_df = login_df.withColumn(
        "event_ts",
        to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX")
    )

    login_df = login_df.withColumn(
        "login_date",
        to_date(col("event_ts"))
    )

    user_df = user_df.filter(col("__END_AT").isNull())
    device_df = device_df.filter(col("__END_AT").isNull())

    df = login_df.alias("l") \
        .join(
            user_df.alias("u"),
            col("l.user_id") == col("u.user_id"),
            "left"
        ) \
        .join(
            device_df.alias("d"),
            col("l.device_id") == col("d.device_id"),
            "left"
        )


    final_df = df.select(
        col("l.login_id"),
        col("l.session_id"),
        col("l.user_id"),
        col("l.device_id"),
        col("l.timestamp"),
        col("l.login_status"),
        col("l.failure_reason"),
        col("l.auth_method"),
        col("l.mfa_used"),
        col("l.mfa_type"),
        col("l.ip_address"),
        col("l.isp"),
        col("l.network_type"),
        col("l.geo_location"),
        col("l.city"),
        col("l.is_new_device"),
        col("l.app_version"),
        col("l.load_timestamp"),
        col("l.event_ts"),
        col("l.login_date"),
        col("l.load_date"),
        # user columns
        col("u.user_risk_segment"),
        col("u.kyc_status"),
        col("u.user_status"),
        # device columns
        col("d.device_type"),
        col("d.is_emulator"),
        col("d.is_vpn_detected")
    )

    return final_df