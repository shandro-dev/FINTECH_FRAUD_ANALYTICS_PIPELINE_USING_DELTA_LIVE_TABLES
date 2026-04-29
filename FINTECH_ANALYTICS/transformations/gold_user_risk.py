from pyspark import pipelines as dlt
from pyspark.sql.functions import *

WINDOW_DAYS = 100

@dlt.table(
    name="fintech_fraud_analytics_catalog.gold.user_risk"
)
def user_risk_feature():

    # -------------------------
    # Load & filter last N days
    # -------------------------
    transactions = (
        dlt.read("fintech_fraud_analytics_catalog.silver.transactions")
        .filter(col("timestamp") >= current_timestamp() - expr(f"INTERVAL {WINDOW_DAYS} DAYS"))
    )

    logins = (
        dlt.read("fintech_fraud_analytics_catalog.silver.logins")
        .filter(col("timestamp") >= current_timestamp() - expr(f"INTERVAL {WINDOW_DAYS} DAYS"))
    )

    devices = dlt.read("fintech_fraud_analytics_catalog.silver.devices")

    # -------------------------
    # Transaction Features
    # -------------------------
    txn_features = (
        transactions.groupBy("user_id")
        .agg(
            count("*").alias("txn_last_30_days"),
            sum("amount").alias("spend_last_30_days"),
            avg("amount").alias("avg_txn_amount"),
            sum(when(col("timestamp") >= current_timestamp() - expr("INTERVAL 7 DAYS"), 1).otherwise(0)).alias("txn_last_7_days"),
            sum(when(col("timestamp") >= current_timestamp() - expr("INTERVAL 7 DAYS"), col("amount")).otherwise(0)).alias("spend_last_7_days")
        )
    )

    # -------------------------
    # Login Features
    # -------------------------
    login_features = (
        logins.groupBy("user_id")
        .agg(
            count("*").alias("total_logins_30d"),
            sum(when(col("login_status") == "FAILED", 1).otherwise(0)).alias("failed_login_count")
        )
        .withColumn(
            "failed_login_ratio",
            when(col("total_logins_30d") > 0,
                 col("failed_login_count") / col("total_logins_30d")
            ).otherwise(0)
        )
    )

    # -------------------------
    # Device Features
    # -------------------------
    device_features = (
        devices.groupBy("user_id")
        .agg(
            countDistinct("device_id").alias("device_count")
        )
        .withColumn(
            "multi_device_flag",
            when(col("device_count") > 2, 1).otherwise(0)
        )
    )

    # -------------------------
    # Combine
    # -------------------------
    df = (
        txn_features
        .join(login_features, "user_id", "left")
        .join(device_features, "user_id", "left")
        .fillna(0)
    )

    # -------------------------
    # Risk Score
    # -------------------------
    df = df.withColumn(
        "risk_score",
        col("txn_last_7_days") * 0.3 +
        col("failed_login_ratio") * 0.3 +
        col("multi_device_flag") * 0.2 +
        (col("spend_last_7_days") / 10000) * 0.2
    )

    return df.withColumn("updated_at", current_timestamp())


