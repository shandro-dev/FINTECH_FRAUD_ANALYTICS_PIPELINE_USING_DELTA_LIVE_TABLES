from pyspark import pipelines as dp
from pyspark.sql.functions import *




@dp.table(
    name="fintech_fraud_analytics_catalog.gold.daily_kpi"
)
def daily_kpi():
    WINDOW_DAYS = 90


    # Load Silver Tables
    transactions = (
        dp.read("fintech_fraud_analytics_catalog.silver.transactions")
        .filter(col("timestamp") >= expr(f"current_date() - INTERVAL {WINDOW_DAYS} DAYS"))
        .withColumn("date", to_date("timestamp"))
    )

    users = (
        dp.read("fintech_fraud_analytics_catalog.silver.users")
        .filter(col("__START_AT") >= expr(f"current_date() - INTERVAL {WINDOW_DAYS} DAYS"))
        .withColumn("date", to_date("__START_AT"))
    )

    # KPI 1: Transactions
    txn_kpi = (
        transactions.groupBy("date")
        .agg(
            count("*").alias("total_transactions"),
            countDistinct("user_id").alias("total_active_users")
        )
    )


    # KPI 2: New Users
    user_kpi = (
        users.groupBy("date")
        .agg(
            countDistinct("user_id").alias("new_user_acquisition")
        )
    )

    final_df = (
        txn_kpi.join(user_kpi, "date", "full_outer")
        .select(
            col("date"),
            coalesce(col("total_transactions"), lit(0)).alias("total_transactions"),
            coalesce(col("total_active_users"), lit(0)).alias("total_active_users"),
            coalesce(col("new_user_acquisition"), lit(0)).alias("new_user_acquisition"),
            current_timestamp().alias("updated_at")
        )
    )

    return final_df
