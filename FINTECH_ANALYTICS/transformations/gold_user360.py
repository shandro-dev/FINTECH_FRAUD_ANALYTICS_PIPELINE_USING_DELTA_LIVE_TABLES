from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.functions import broadcast

@dp.table(
    name="fintech_fraud_analytics_catalog.gold.user_360"
)
def user_360():

    # -------------------------
    # 1. Load Silver Tables with Column Pruning
    # Selecting only necessary columns reduces memory usage during shuffle/aggregation.
    # -------------------------
    transactions = (
        dp.read("fintech_fraud_analytics_catalog.silver.transactions")
        .select("user_id", "amount", "timestamp")
    )
    
    users = dp.read("fintech_fraud_analytics_catalog.silver.users")
    
    devices = (
        dp.read("fintech_fraud_analytics_catalog.silver.devices")
        .select("user_id", "device_id", "device_type")
    )
    
    logins = (
        dp.read("fintech_fraud_analytics_catalog.silver.logins")
        .select("user_id", "timestamp")
    )

    # -------------------------
    # 2. Pre-Aggregation (Fact Tables)
    # Aggregating BEFORE the join reduces the "Right Side" of the join to one row per user.
    # -------------------------
    
    # Transaction Metrics
    txn_metrics = (
        transactions
        .groupBy("user_id")
        .agg(
            count("*").alias("lifetime_transactions"),
            sum("amount").alias("lifetime_revenue"),
            avg("amount").alias("avg_transaction_value"),
            max("timestamp").alias("last_transaction_date"),
            min("timestamp").alias("first_transaction_date")
        )
    )

    # Login Metrics
    login_metrics = (
        logins
        .groupBy("user_id")
        .agg(
            count("*").alias("total_logins"),
            max("timestamp").alias("last_login_date")
        )
    )

    # Device Metrics
    # Using approx_count_distinct for speed if absolute precision isn't required
    device_metrics = (
        devices
        .groupBy("user_id")
        .agg(
            approx_count_distinct("device_id").alias("device_count_per_user"),
            max("device_type").alias("last_device_type")
        )
    )

    # -------------------------
    # 3. Optimized Joins
    # We use Broadcast Hash Joins (BHJ) for the aggregated metrics.
    # This prevents shuffling the massive 'users' table across the network.
    # -------------------------
    final_df = (
        users
        .join(broadcast(txn_metrics), "user_id", "left")
        .join(broadcast(login_metrics), "user_id", "left")
        .join(broadcast(device_metrics), "user_id", "left")
        # Handle nulls for users with no transactions/logins
        .fillna(0, subset=["lifetime_transactions", "lifetime_revenue", "total_logins", "device_count_per_user"])
        .withColumn("updated_at", current_timestamp())
    )

    return final_df