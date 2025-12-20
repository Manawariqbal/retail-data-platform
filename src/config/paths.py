import os

BASE_PATH = os.getenv("DATA_BASE_PATH", "data")

RAW_SALES_PATH = f"{BASE_PATH}/raw/sales"
BRONZE_PATH = f"{BASE_PATH}/bronze/sales"
SILVER_PATH = f"{BASE_PATH}/silver/sales"
GOLD_PATH = f"{BASE_PATH}/gold"
