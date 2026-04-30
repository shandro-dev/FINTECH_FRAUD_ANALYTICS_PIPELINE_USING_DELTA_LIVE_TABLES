from pyspark import pipelines as dlt
from pyspark.sql.functions import *

WINDOW_DAYS = 30
@dlt.table(
    name="fintech_fraud_analytics_catalog.gold.suspicious_activity_flag"
)
def suspicious_activity_flag():


    transactions = (
        dlt.read("fintech_fraud_analytics_catalog.silver.transactions")
        .filter(col("timestamp") >= current_timestamp() - expr(f"INTERVAL {WINDOW_DAYS} DAYS"))
    )

    logins = (
        dlt.read("fintech_fraud_analytics_catalog.silver.logins")
        .filter(col("timestamp") >= current_timestamp() - expr(f"INTERVAL {WINDOW_DAYS} DAYS"))
    )

    devices = dlt.read("fintech_fraud_analytics_catalog.silver.devices")

    txn_features = (
        transactions.groupBy("user_id")
        .agg(
            count("*").alias("txn_last_30_days"),
            sum("amount").alias("spend_last_30_days"),
            sum(when(col("timestamp") >= current_timestamp() - expr("INTERVAL 7 DAYS"), 1).otherwise(0)).alias("txn_last_7_days"),
            sum(when(col("timestamp") >= current_timestamp() - expr("INTERVAL 7 DAYS"), col("amount")).otherwise(0)).alias("spend_last_7_days")
        )
    )


    login_features = (
        logins.groupBy("user_id")
        .agg(
            count("*").alias("total_logins"),
            sum(when(col("login_status") == "FAILED", 1).otherwise(0)).alias("failed_login_count")
        )
        .withColumn(
            "failed_login_ratio",
            when(col("total_logins") > 0,
                 col("failed_login_count") / col("total_logins")
            ).otherwise(0)
        )
    )


    device_features = (
        devices.groupBy("user_id")
        .agg(
            countDistinct("device_id").alias("device_count")
        )
    )


    df = (
        txn_features
        .join(login_features, "user_id", "left")
        .join(device_features, "user_id", "left")
        .fillna(0)
    )

#rules
    df = df.withColumn(
        "high_txn_flag",
        when(col("txn_last_7_days") > 10, 1).otherwise(0)
    ).withColumn(
        "high_spend_flag",
        when(col("spend_last_7_days") > 20000, 1).otherwise(0)
    ).withColumn(
        "failed_login_flag",
        when(col("failed_login_ratio") > 0.4, 1).otherwise(0)
    ).withColumn(
        "multi_device_flag",
        when(col("device_count") > 3, 1).otherwise(0)
    )

#final df
    df = df.withColumn(
        "is_suspicious",
        when(
            (col("high_txn_flag") +
             col("high_spend_flag") +
             col("failed_login_flag") +
             col("multi_device_flag")) >= 2,
            1
        ).otherwise(0)
    )


    df = df.withColumn(
        "reason",
        concat_ws(", ",
            when(col("high_txn_flag") == 1, lit("High txn volume")),
            when(col("high_spend_flag") == 1, lit("High spend")),
            when(col("failed_login_flag") == 1, lit("High failed login ratio")),
            when(col("multi_device_flag") == 1, lit("Multiple devices"))
        )
    )

    return df.select(
        "user_id",
        "is_suspicious",
        "reason"
    ).withColumn("updated_at", current_timestamp())