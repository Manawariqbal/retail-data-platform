from src.utils.spark_session import get_spark
from src.ingestion.bronze_sales_ingest import ingest_bronze_sales

spark = get_spark()

df = ingest_bronze_sales(spark)
df.show(5)
