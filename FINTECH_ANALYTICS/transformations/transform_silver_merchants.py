from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.window import Window

def quarantine_condition(df):
    return (
        ((col("verification_status") == "verified") & col("settlement_currency").isNull()) |
        ((col("verification_status") == "pending") & (col("is_active") == True)) |

        # Commission anomalies
        (col("commission_rate") < 0) |
        (col("commission_rate") > 0.1) |

        # Date issues
        (col("onboarding_date") > current_date()) |

        # Risk vs verification mismatch
        ((col("risk_level") == "high") & (col("verification_status") != "verified")) |

        # Null checks
        col("merchant_id").isNull() |
        col("merchant_name").isNull() |
        col("country").isNull() |
        col("category").isNull()
    )

@dp.table(
    name="fintech_fraud_analytics_catalog.quarantine.merchants",
)
def quarantine_users():
    df = dp.read_stream("fintech_fraud_analytics_catalog.bronze.merchants")
    return df.filter(quarantine_condition(df))


@dp.table(
    name="fintech_fraud_analytics_catalog.silver.t_merchants",
    temporary=True
)
def silver_users():
    df = dp.read_stream("fintech_fraud_analytics_catalog.bronze.merchants")
    df =  df.filter(~quarantine_condition(df))
    df = df.withColumn("merchant_name", initcap(trim(col("merchant_name")))) \
           .withColumn("category", lower(trim(col("category")))) \
           .withColumn("country", initcap(trim(col("country")))) \
           .withColumn("verification_status", lower(col("verification_status"))) \
           .withColumn("risk_level", lower(col("risk_level"))) \
           .withColumn("settlement_currency", upper(col("settlement_currency")))

    df = df.withColumn("onboarding_date", to_date(col("onboarding_date"))) \
           .withColumn("load_timestamp", to_timestamp(col("load_timestamp"))) \
           .withColumn("commission_rate", col("commission_rate").cast("double")) \
           .withColumn("is_active", col("is_active").cast("boolean"))

    df = df.withColumn(
        "merchant_tenure_days",
        datediff(current_date(), col("onboarding_date"))
    )

    df = df.withColumn(
        "is_verified",
        when(col("verification_status") == "verified", True).otherwise(False)
    )

    df = df.withColumn(
        "is_high_risk",
        when(col("risk_level") == "high", True).otherwise(False)
    )

    df = df.withColumn(
        "commission_bucket",
        when(col("commission_rate") < 0.02, "low")
        .when(col("commission_rate") < 0.05, "medium")
        .otherwise("high")
    )

    return df

dp.create_target_table(
    name="fintech_fraud_analytics_catalog.silver.merchants",
    partition_cols=["load_date"]
)
dlt.apply_changes(
    target="fintech_fraud_analytics_catalog.silver.merchants",
    source="fintech_fraud_analytics_catalog.silver.t_merchants", 
    keys=["merchant_id"],
    sequence_by=col("load_timestamp"),
    stored_as_scd_type="2"
)

