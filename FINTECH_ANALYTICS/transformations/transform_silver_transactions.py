from pyspark import pipelines as dp
from pyspark.sql.functions import *


def quarantine_condition(df):
    return (
        col("transaction_id").isNull() |
        col("user_id").isNull() |
        col("merchant_id").isNull() |
        col("device_id").isNull() |

        # Money validation
        (col("amount") <= 0) |
        (col("fee_amount") < 0) |
        (col("net_amount") != (col("amount") - col("fee_amount"))) |

        # Status mismatch
        ((col("status") == "completed") & col("failure_reason").isNotNull()) |
        ((col("status") == "failed") & col("failure_reason").isNull()) |

        # Fraud inconsistency
        ((col("is_fraud") == 1) & (col("risk_score") < 50)) |

        # Timestamp issues
        (col("timestamp") > current_timestamp())
    )

@dp.table(
    name="fintech_fraud_analytics_catalog.quarantine.transactions",
)
def quarantine_users():
    df = dp.read_stream("fintech_fraud_analytics_catalog.bronze.transactions")
    return df.filter(quarantine_condition(df))


@dp.table(
    name="fintech_fraud_analytics_catalog.silver.transactions",
    partition_cols=["load_date"]
)
def silver_users():
    df = dp.read_stream("fintech_fraud_analytics_catalog.bronze.transactions")
    df =  df.filter(~quarantine_condition(df))
    df = df.withColumn("transaction_type", lower(trim(col("transaction_type")))) \
           .withColumn("status", lower(trim(col("status")))) \
           .withColumn("payment_method", lower(trim(col("payment_method")))) \
           .withColumn("failure_reason", lower(trim(col("failure_reason")))) \
           .withColumn("currency", upper(trim(col("currency"))))

    df = df.withColumn("timestamp", to_timestamp(col("timestamp"))) \
           .withColumn("load_timestamp", to_timestamp(col("load_timestamp"))) \
           .withColumn("amount", col("amount").cast("double")) \
           .withColumn("fee_amount", col("fee_amount").cast("double")) \
           .withColumn("net_amount", col("net_amount").cast("double")) \
           .withColumn("is_international", col("is_international").cast("boolean")) \
           .withColumn("is_fraud", col("is_fraud").cast("integer")) \
           .withColumn("risk_score", col("risk_score").cast("integer"))

    df = df.withColumn(
        "is_high_value",
        when(col("amount") > 500, True).otherwise(False)
    )

    df = df.withColumn(
        "is_high_risk_txn",
        when(col("risk_score") > 70, True).otherwise(False)
    )

    df = df.withColumn(
        "is_failed_transaction",
        when(col("status") == "failed", True).otherwise(False)
    )

    df = df.withColumn(
        "fee_ratio",
        col("fee_amount") / col("amount")
    )

    df = df.withColumn("txn_hour", hour(col("timestamp")))

    df = df.withColumn(
        "is_night_transaction",
        when((col("txn_hour") < 6) | (col("txn_hour") > 22), True).otherwise(False)
    )

    df = df.withColumn(
        "is_weekend",
        when(dayofweek(col("timestamp")).isin(1, 7), True).otherwise(False)
    )

    df = df.withColumn(
        "risk_band",
        when(col("risk_score") < 30, "low")
        .when(col("risk_score") < 70, "medium")
        .otherwise("high")
    )

    return df