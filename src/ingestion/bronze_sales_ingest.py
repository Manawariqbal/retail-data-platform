from pyspark.sql.functions import current_timestamp
from src.config.schemas import retail_sales_schema
from src.config.paths import RAW_SALES_PATH, BRONZE_PATH

def ingest_bronze_sales(spark):
    df = (
        spark.read
        .option("header", "true")
        .schema(retail_sales_schema)
        .csv(RAW_SALES_PATH)
    )

    bronze_df = (
        df.withColumn("ingestion_ts", current_timestamp())
    )

    (
        bronze_df.write
        .format("delta")
        .mode("append")
        .save(BRONZE_PATH)
    )

    return bronze_df
