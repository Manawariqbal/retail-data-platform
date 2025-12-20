"""
Silver Layer Transformation for Retail Sales Data

Purpose:
- Read data from Bronze (raw Delta table)
- Clean and standardize the schema
- Apply business rules
- Produce analytics-ready Silver table

Author: Manawar iqbal
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    to_timestamp,
    to_date,
    when,
    lit,
    coalesce
)

from src.config.paths import BRONZE_PATH, SILVER_PATH


# ---------------------------------------------------------
# 1. Read Bronze Layer
# ---------------------------------------------------------
def read_bronze_sales(spark) -> DataFrame:
    """
    Reads the Bronze Delta table.

    Why:
    - Bronze is the single source of truth for downstream layers
    - Silver should never read raw CSVs directly
    """
    return spark.read.format("delta").load(BRONZE_PATH)


# ---------------------------------------------------------
# 2. Parse and standardize timestamps
# ---------------------------------------------------------
def parse_invoice_timestamp(df: DataFrame) -> DataFrame:
    """
    Converts InvoiceDate from STRING to TIMESTAMP
    and derives order_date.

    Why:
    - String dates break window functions
    - Time-based analytics require proper timestamp types
    """
    df = df.withColumn(
        "order_ts",
        to_timestamp("InvoiceDate", "yyyy-MM-dd HH:mm:ss")
    )

    df = df.withColumn(
        "order_date",
        to_date("order_ts")
    )

    return df


# ---------------------------------------------------------
# 3. Rename raw columns to business-friendly names
# ---------------------------------------------------------
def rename_columns(df: DataFrame) -> DataFrame:
    """
    Renames cryptic/raw column names into
    analytics- and business-friendly names.

    Why:
    - Improves readability
    - Makes SQL & BI queries intuitive
    """
    return (
        df
        .withColumnRenamed("InvoiceNo", "order_id")
        .withColumnRenamed("StockCode", "product_id")
        .withColumnRenamed("Description", "product_name")
        .withColumnRenamed("UnitPrice", "unit_price")
        .withColumnRenamed("CustomerID", "customer_id")
        .withColumnRenamed("Country", "store_id")
    )


# ---------------------------------------------------------
# 4. Deduplicate records using business keys
# ---------------------------------------------------------
def deduplicate_sales(df: DataFrame) -> DataFrame:
    """
    Removes duplicate sales records.

    Business Rule:
    - A combination of (order_id, product_id) must be unique

    Why:
    - Raw retail feeds often contain duplicates
    - Deduplication must be done on business keys
    """
    return df.dropDuplicates(["order_id", "product_id"])


# ---------------------------------------------------------
# 5. Handle returns and invalid values
# ---------------------------------------------------------
def handle_returns_and_amounts(df: DataFrame) -> DataFrame:
    """
    Flags return transactions and calculates total_amount.

    Business Logic:
    - Negative quantity indicates a return
    - Returns are kept, not dropped
    """
    df = df.withColumn(
        "is_return",
        when(col("Quantity") < 0, lit(True)).otherwise(lit(False))
    )

    df = df.withColumn(
        "total_amount",
        col("Quantity") * col("unit_price")
    )

    return df


# ---------------------------------------------------------
# 6. Handle missing customer identifiers
# ---------------------------------------------------------
def handle_missing_customers(df: DataFrame) -> DataFrame:
    """
    Replaces NULL customer IDs with 'UNKNOWN'.

    Why:
    - Anonymous customers are valid in retail
    - Prevents NULL issues in aggregations
    """
    return df.withColumn(
        "customer_id",
        coalesce(col("customer_id"), lit("UNKNOWN"))
    )


# ---------------------------------------------------------
# 7. Select final Silver schema
# ---------------------------------------------------------
def select_silver_columns(df: DataFrame) -> DataFrame:
    """
    Selects and orders final columns for the Silver table.

    Why:
    - Controls schema contract
    - Prevents accidental column leakage
    """
    return df.select(
        "order_id",
        "order_ts",
        "order_date",
        "product_id",
        "product_name",
        "customer_id",
        "store_id",
        "Quantity",
        "unit_price",
        "total_amount",
        "is_return"
    )


# ---------------------------------------------------------
# 8. Write Silver Delta table
# ---------------------------------------------------------
def write_silver_sales(df: DataFrame) -> None:
    """
    Writes the transformed DataFrame to Silver layer as Delta.

    Why:
    - Silver can be rebuilt deterministically
    - Overwrite is acceptable for curated layers
    """
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(SILVER_PATH)
    )


# ---------------------------------------------------------
# 9. Orchestrator function (Silver pipeline)
# ---------------------------------------------------------
def build_silver_sales(spark) -> DataFrame:
    """
    End-to-end Silver pipeline.

    This function:
    - Reads Bronze
    - Applies all transformations in order
    - Writes Silver Delta table

    This is the function called from main.py
    """
    df = read_bronze_sales(spark)
    df = parse_invoice_timestamp(df)
    df = rename_columns(df)
    df = deduplicate_sales(df)
    df = handle_returns_and_amounts(df)
    df = handle_missing_customers(df)
    df = select_silver_columns(df)

    write_silver_sales(df)
    return df
