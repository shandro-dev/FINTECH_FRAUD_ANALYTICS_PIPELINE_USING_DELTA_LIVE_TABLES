from pyspark import pipelines as dp
from pyspark.sql.functions import *


def quarantine_condition(df):
    return (
        
        ((col("is_trusted") == True) & (col("is_rooted_jailbroken") == True)) |
        ((col("is_trusted") == True) & (col("is_emulator") == True)) |
        ((col("is_trusted_device") == True) & (col("is_trusted") == False)) |

        ((col("biometric_enabled") == True) & (col("device_type") == "desktop")) |
        ((col("is_vpn_detected") == True) & (col("is_trusted") == True)) |

        col("device_id").isNull() |
        col("user_id").isNull() |
        col("device_type").isNull() |
        col("os").isNull()
    )

@dp.table(
    name="fintech_fraud_analytics_catalog.quarantine.devices",
)
def quarantine_users():
    df = dp.read_stream("fintech_fraud_analytics_catalog.bronze.devices")
    return df.filter(quarantine_condition(df))


@dp.table(
    name="fintech_fraud_analytics_catalog.silver.t_devices",
    temporary=True
)
def silver_users():
    df = dp.read_stream("fintech_fraud_analytics_catalog.bronze.devices")
    df = df.filter(~quarantine_condition(df))
    df = df.withColumn("device_type", lower(trim(col("device_type")))) \
           .withColumn("os", initcap(trim(col("os")))) \
           .withColumn("browser", initcap(trim(col("browser"))))

    df = df.withColumn("is_rooted_jailbroken", col("is_rooted_jailbroken").cast("boolean")) \
           .withColumn("is_emulator", col("is_emulator").cast("boolean")) \
           .withColumn("is_trusted", col("is_trusted").cast("boolean")) \
           .withColumn("biometric_enabled", col("biometric_enabled").cast("boolean")) \
           .withColumn("is_vpn_detected", col("is_vpn_detected").cast("boolean")) \
           .withColumn("is_trusted_device", col("is_trusted_device").cast("boolean")) \
           .withColumn("load_timestamp", to_timestamp(col("load_timestamp")))


    df = df.withColumn(
        "is_suspicious_device",
        when(
            (col("is_rooted_jailbroken") == True) |
            (col("is_emulator") == True) |
            (col("is_vpn_detected") == True),
            True
        ).otherwise(False)
    )

    df = df.withColumn(
        "device_risk_level",
        when(col("is_suspicious_device") == True, "high")
        .when(col("is_trusted") == True, "low")
        .otherwise("medium")
    )

    df = df.withColumn(
        "device_category",
        when(col("device_type").isin("mobile", "tablet"), "handheld")
        .when(col("device_type") == "desktop", "desktop")
        .otherwise("other")
    )
    return df

dp.create_target_table(
    name="fintech_fraud_analytics_catalog.silver.devices",
    partition_cols=["load_date"]
)
dlt.apply_changes(
    target="fintech_fraud_analytics_catalog.silver.devices",
    source="fintech_fraud_analytics_catalog.silver.t_devices", 
    keys=["device_id"],
    sequence_by=col("load_timestamp"),
    stored_as_scd_type="2"
)
