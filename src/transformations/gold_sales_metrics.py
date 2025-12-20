"""
Gold Layer - Business Metrics for Retail Sales

Purpose:
- Aggregate Silver sales data into business KPIs
- Apply window functions for trend analysis
- Produce BI-ready Gold tables
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    sum,
    col,
    row_number,
    desc,
    avg
)
from pyspark.sql.window import Window

from src.config.paths import SILVER_PATH, GOLD_PATH
def read_silver_sales(spark) -> DataFrame:
    """
    Reads the Silver sales Delta table.

    Why:
    - Silver layer contains clean, standardized transactions
    - Gold should never touch raw or Bronze data
    """
    return spark.read.format("delta").load(SILVER_PATH)
def daily_store_sales(df: DataFrame) -> DataFrame:
    """
    Computes daily total sales per store.

    KPI:
    - total_sales_amount per store per day
    """
    return (
        df.groupBy("store_id", "order_date")
          .agg(
              sum("total_amount").alias("daily_sales_amount")
          )
    )
def add_7_day_rolling_avg(df: DataFrame) -> DataFrame:
    """
    Adds a 7-day rolling average of daily sales.

    Why:
    - Smooths day-to-day volatility
    - Captures short-term trends
    """
    window_spec = (
        Window
        .partitionBy("store_id")
        .orderBy("order_date")
        .rowsBetween(-6, 0)
    )

    return df.withColumn(
        "rolling_7_day_avg_sales",
        avg("daily_sales_amount").over(window_spec)
    )
def top_products_per_store(df: DataFrame, top_n: int = 5) -> DataFrame:
    """
    Identifies top N products by revenue for each store.
    """
    product_sales = (
        df.groupBy("store_id", "product_id")
          .agg(
              sum("total_amount").alias("product_sales_amount")
          )
    )

    rank_window = (
        Window
        .partitionBy("store_id")
        .orderBy(desc("product_sales_amount"))
    )

    return (
        product_sales
        .withColumn("rank", row_number().over(rank_window))
        .filter(col("rank") <= top_n)
    )
def write_gold_table(df: DataFrame, table_name: str) -> None:
    """
    Writes a Gold Delta table.

    Why:
    - Gold tables are consumed by BI tools
    - Schema stability is critical
    """
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(f"{GOLD_PATH}/{table_name}")
    )
def build_gold_sales_metrics(spark) -> None:
    """
    End-to-end Gold pipeline for sales analytics.
    """
    silver_df = read_silver_sales(spark)

    daily_sales = daily_store_sales(silver_df)
    daily_sales_with_trend = add_7_day_rolling_avg(daily_sales)
    top_products = top_products_per_store(silver_df)

    write_gold_table(daily_sales_with_trend, "daily_store_sales")
    write_gold_table(top_products, "top_products_per_store")
