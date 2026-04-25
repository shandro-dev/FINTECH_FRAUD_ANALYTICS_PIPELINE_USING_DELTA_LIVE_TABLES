from pyspark import pipelines as dp
from pyspark.sql.functions import *


def quarantine_condition(df):
    return (
        ((col("login_status") == "success") & col("failure_reason").isNotNull()) |
        ((col("login_status") == "failure") & col("failure_reason").isNull()) |

        ((col("mfa_used") == True) & col("mfa_type").isNull()) |
        ((col("mfa_used") == False) & col("mfa_type").isNotNull()) |

        ((col("auth_method") == "biometric") & col("device_id").isNull()) |

        (col("timestamp") > current_timestamp()) |

        col("login_id").isNull() |
        col("user_id").isNull() |
        col("timestamp").isNull()
    )

@dp.table(
    name="fintech_fraud_analytics_catalog.quarantine.logins",
)
def quarantine_users():
    df = dp.read_stream("fintech_fraud_analytics_catalog.bronze.logins")
    return df.filter(quarantine_condition(df))


@dp.table(
    name="fintech_fraud_analytics_catalog.silver.logins",
    partition_cols=["load_date"]
)
def silver_users():
    df = dp.read_stream("fintech_fraud_analytics_catalog.bronze.logins")
    df =  df.filter(~quarantine_condition(df))
    df = df.withColumn("login_status", lower(trim(col("login_status")))) \
           .withColumn("failure_reason", lower(trim(col("failure_reason")))) \
           .withColumn("auth_method", lower(trim(col("auth_method")))) \
           .withColumn("mfa_type", upper(trim(col("mfa_type")))) \
           .withColumn("network_type", lower(trim(col("network_type")))) \
           .withColumn("isp", initcap(trim(col("isp")))) \
           .withColumn("geo_location", initcap(trim(col("geo_location")))) \
           .withColumn("city", initcap(trim(col("city"))))


    df = df.withColumn("timestamp", to_timestamp(col("timestamp"))) \
           .withColumn("load_timestamp", to_timestamp(col("load_timestamp"))) \
           .withColumn("mfa_used", col("mfa_used").cast("boolean")) \
           .withColumn("is_new_device", col("is_new_device").cast("boolean"))

    df = df.withColumn(
        "is_failed_login",
        when(col("login_status") == "failure", True).otherwise(False)
    )

    df = df.withColumn(
        "is_high_risk_login",
        when(
            (col("is_new_device") == True) |
            (col("network_type") == "cellular") |
            (col("failure_reason").isin("blocked_ip", "invalid_password", "mfa_timeout")),
            True
        ).otherwise(False)
    )

    df = df.withColumn(
        "auth_strength",
        when(col("auth_method") == "biometric", "strong")
        .when(col("mfa_used") == True, "medium")
        .otherwise("weak")
    )

    df = df.withColumn(
        "login_hour",
        hour(col("timestamp"))
    )

    df = df.withColumn(
        "is_off_hours_login",
        when((col("login_hour") < 6) | (col("login_hour") > 22), True).otherwise(False)
    )
    return df