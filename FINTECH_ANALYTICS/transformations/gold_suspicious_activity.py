from pyspark import pipelines as dlt
from pyspark.sql.functions import *

@dlt.table(
    name="fintech_fraud_analytics_catalog.gold.suspicious_activity_flag"
)
def suspicious_activity_flag():

    pass