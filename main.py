"""
Entry point for the Retail Data Platform.

Responsibilities:
- Initialize Spark session
- Orchestrate Bronze and Silver pipelines
- Keep execution flow simple and readable
"""

from src.utils.spark_session import get_spark
from src.ingestion.bronze_sales_ingest import ingest_bronze_sales
from src.transformations.silver_sales_transform import build_silver_sales


def main():
    """
    Main pipeline execution function.

    This function intentionally contains NO business logic.
    It only orchestrates different pipeline layers.
    """
    spark = get_spark()

    # -------------------------------
    # Bronze Layer
    # -------------------------------
    print("Starting Bronze layer ingestion...")
    bronze_df = ingest_bronze_sales(spark)
    print("Bronze layer completed.")

    # -------------------------------
    # Silver Layer
    # -------------------------------
    print("Starting Silver layer transformation...")
    silver_df = build_silver_sales(spark)
    print("Silver layer completed.")

    # Show sample output for validation
    silver_df.show(5)


if __name__ == "__main__":
    main()
