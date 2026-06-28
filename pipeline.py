"""
RetailMart Data Engineering Pipeline
=====================================
Author : Junior Data Engineer (Assignment Submission)
Purpose: Clean, transform, and load raw retail sales data so the
         business team can use it for reporting.

Covers all assignment tasks:
    Task 1 - Data Ingestion
    Task 2 - Data Cleaning
    Task 2+ - Data Quality Validation (extra: referential integrity checks)
    Task 3 - Data Transformation
    Task 4 - Data Loading (SQL)
    Task 5 - Reporting & Insights
    Task 6 - Pipeline & Error Handling
"""

import logging
import os
import sqlite3

import numpy as np
import pandas as pd

# ----------------------------------------------------------------------
# LOGGING SETUP
# ----------------------------------------------------------------------
# Using logging instead of plain print() gives timestamps and severity
# levels (INFO/WARNING/ERROR), which is closer to how a real production
# pipeline would surface issues for monitoring.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("retailmart_pipeline")

# ----------------------------------------------------------------------
# CONFIG / CONSTANTS
# ----------------------------------------------------------------------
# Build all file paths relative to this script's location so the
# pipeline works no matter where it's run from.
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

SALES_FILE_PATH = os.path.join(BASE_DIR, "sales_data.csv")
PRODUCTS_FILE_PATH = os.path.join(BASE_DIR, "products.csv")
STORES_FILE_PATH = os.path.join(BASE_DIR, "stores.csv")
DATABASE_PATH = os.path.join(BASE_DIR, "retailmart.db")

SQL_TABLE_NAME = "retail_sales"


# ----------------------------------------------------------------------
# TASK 1: DATA INGESTION
# ----------------------------------------------------------------------
def load_data():
    """
    Load the three raw CSV files into pandas DataFrames and print
    basic ingestion diagnostics (shape, sample rows, missing values).

    Returns:
        tuple: (sales_df, products_df, stores_df)
    """
    print("\n" + "=" * 70)
    print("TASK 1: DATA INGESTION")
    print("=" * 70)

    # Fail fast with a clear message if any source file is missing.
    for file_path in (SALES_FILE_PATH, PRODUCTS_FILE_PATH, STORES_FILE_PATH):
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Required source file not found: {file_path}")

    sales_df = pd.read_csv(SALES_FILE_PATH)
    products_df = pd.read_csv(PRODUCTS_FILE_PATH)
    stores_df = pd.read_csv(STORES_FILE_PATH)

    raw_dataframes = {
        "sales_data": sales_df,
        "products": products_df,
        "stores": stores_df,
    }

    # Print shape + preview for each raw DataFrame.
    for name, df in raw_dataframes.items():
        print(f"\n--- {name} ---")
        print("Shape:", df.shape)
        print(df.head())

    # Print a missing-value summary for each raw DataFrame.
    print("\n--- Missing Value Summary ---")
    for name, df in raw_dataframes.items():
        missing_counts = df.isnull().sum()
        missing_counts = missing_counts[missing_counts > 0]
        print(f"\n{name}:")
        print(missing_counts if not missing_counts.empty else "No missing values")

    return sales_df, products_df, stores_df


# ----------------------------------------------------------------------
# TASK 2: DATA CLEANING
# ----------------------------------------------------------------------
def clean_sales_data(sales_df):
    """
    Clean the raw sales DataFrame:
        - Remove duplicate rows
        - Fill missing 'quantity' with 0
        - Drop rows with missing 'amount' (can't be reliably estimated)
        - Fix data types for 'sale_date' and 'amount'

    Args:
        sales_df (pd.DataFrame): Raw sales transactions.

    Returns:
        pd.DataFrame: Cleaned sales transactions.
    """
    print("\n" + "=" * 70)
    print("TASK 2: DATA CLEANING")
    print("=" * 70)

    # --- Remove duplicate transaction rows ---
    rows_before_dedup = sales_df.shape[0]
    sales_df = sales_df.drop_duplicates()
    duplicates_removed = rows_before_dedup - sales_df.shape[0]
    print(f"\nDuplicate rows found and removed: {duplicates_removed}")

    # --- Handle missing values ---
    # Missing quantity is treated as "no units recorded" -> 0.
    sales_df["quantity"] = sales_df["quantity"].fillna(0)

    # Missing amount can't be safely guessed, so those rows are dropped.
    rows_before_amount_dropna = sales_df.shape[0]
    sales_df = sales_df.dropna(subset=["amount"])
    rows_dropped_for_missing_amount = rows_before_amount_dropna - sales_df.shape[0]
    print(f"Rows dropped due to missing 'amount': {rows_dropped_for_missing_amount}")
    print("Cleaned DataFrame shape:", sales_df.shape)

    # --- Fix data types ---
    sales_df["sale_date"] = pd.to_datetime(sales_df["sale_date"])
    sales_df["amount"] = sales_df["amount"].astype(float)
    sales_df["quantity"] = sales_df["quantity"].astype(int)

    logger.info("Data types after cleaning:\n%s", sales_df.dtypes)

    return sales_df


# ----------------------------------------------------------------------
# TASK 2 (EXTRA): DATA QUALITY VALIDATION
# ----------------------------------------------------------------------
# The brief asks the business team to identify "stores or products with
# missing or incorrect data". Cleaning handles missing values, but it
# does not catch rows that look complete yet point to data that simply
# doesn't exist (e.g. a sale recorded against a store_id that was never
# set up) or values that are logically invalid (e.g. negative quantity).
# This function exists specifically to surface that category of issue.
def validate_referential_integrity(sales_df, products_df, stores_df):
    """
    Flag sales rows that reference a store_id or product_id not present
    in the reference tables, and rows with logically invalid values
    (e.g. negative quantity). These rows are reported, not silently
    dropped, since the business team should decide how to handle them.

    Args:
        sales_df (pd.DataFrame): Cleaned sales transactions.
        products_df (pd.DataFrame): Product reference data.
        stores_df (pd.DataFrame): Store reference data.

    Returns:
        pd.DataFrame: The input sales_df, unchanged (validation only).
    """
    print("\n" + "=" * 70)
    print("TASK 2 (EXTRA): DATA QUALITY VALIDATION")
    print("=" * 70)

    known_store_ids = set(stores_df["store_id"])
    known_product_ids = set(products_df["product_id"])

    orphaned_store_rows = sales_df[~sales_df["store_id"].isin(known_store_ids)]
    orphaned_product_rows = sales_df[~sales_df["product_id"].isin(known_product_ids)]
    negative_quantity_rows = sales_df[sales_df["quantity"] < 0]

    if not orphaned_store_rows.empty:
        logger.warning(
            "%d sale(s) reference a store_id that does not exist in stores.csv:\n%s",
            len(orphaned_store_rows),
            orphaned_store_rows[["sale_id", "store_id"]].to_string(index=False),
        )
    else:
        logger.info("No orphaned store_id references found.")

    if not orphaned_product_rows.empty:
        logger.warning(
            "%d sale(s) reference a product_id that does not exist in products.csv:\n%s",
            len(orphaned_product_rows),
            orphaned_product_rows[["sale_id", "product_id"]].to_string(index=False),
        )
    else:
        logger.info("No orphaned product_id references found.")

    if not negative_quantity_rows.empty:
        logger.warning(
            "%d sale(s) have a negative quantity, which is not physically valid:\n%s",
            len(negative_quantity_rows),
            negative_quantity_rows[["sale_id", "quantity"]].to_string(index=False),
        )
    else:
        logger.info("No negative quantity values found.")

    total_flagged = len(
        pd.concat([orphaned_store_rows, orphaned_product_rows, negative_quantity_rows]).drop_duplicates()
    )
    print(f"\nTotal distinct rows flagged for data quality review: {total_flagged}")

    # These rows are reported above for visibility (the business team
    # needs to know they exist), but they are excluded from the dataset
    # that flows into transformation/loading, since a sale referencing
    # a non-existent store/product or a negative quantity cannot be
    # turned into a meaningful revenue figure.
    flagged_sale_ids = pd.concat(
        [orphaned_store_rows, orphaned_product_rows, negative_quantity_rows]
    )["sale_id"].unique()
    valid_sales_df = sales_df[~sales_df["sale_id"].isin(flagged_sale_ids)].copy()

    return valid_sales_df


# ----------------------------------------------------------------------
# TASK 3: DATA TRANSFORMATION
# ----------------------------------------------------------------------
def transform_data(sales_df, products_df, stores_df):
    """
    Merge sales with product and store reference data, then derive
    business metrics (total_revenue, revenue by city).

    Args:
        sales_df (pd.DataFrame): Cleaned sales transactions.
        products_df (pd.DataFrame): Product reference data.
        stores_df (pd.DataFrame): Store reference data.

    Returns:
        pd.DataFrame: Final merged & enriched DataFrame.
    """
    print("\n" + "=" * 70)
    print("TASK 3: DATA TRANSFORMATION")
    print("=" * 70)

    # Left joins keep every sales row even if a reference lookup is
    # missing, so we don't silently lose transactions.
    merged_df = sales_df.merge(products_df, on="product_id", how="left")
    merged_df = merged_df.merge(stores_df, on="store_id", how="left")

    print("\n--- Final Merged DataFrame ---")
    print("Shape:", merged_df.shape)
    print(merged_df.head(10))

    # Revenue per transaction = units sold x catalog price.
    merged_df["total_revenue"] = merged_df["quantity"] * merged_df["price"]

    # NumPy is used here for the core descriptive statistics.
    average_revenue = np.mean(merged_df["total_revenue"])
    highest_revenue = np.max(merged_df["total_revenue"])
    lowest_revenue = np.min(merged_df["total_revenue"])

    print(
        f"\nTotal Revenue Stats -> "
        f"Mean: {average_revenue:.2f}, Max: {highest_revenue:.2f}, Min: {lowest_revenue:.2f}"
    )

    # Total revenue generated by each city, highest first.
    revenue_by_city = (
        merged_df.groupby("city")["total_revenue"]
        .sum()
        .sort_values(ascending=False)
        .reset_index()
    )
    print("\n--- Revenue by City (Descending) ---")
    print(revenue_by_city)

    return merged_df


# ----------------------------------------------------------------------
# TASK 4: DATA LOADING (SQL)
# ----------------------------------------------------------------------
def load_to_database(merged_df):
    """
    Load the final merged DataFrame into a SQLite table and run a
    sample analytical query (top 3 best-selling products).

    Args:
        merged_df (pd.DataFrame): Final cleaned & merged dataset.
    """
    print("\n" + "=" * 70)
    print("TASK 4: DATA LOADING (SQL)")
    print("=" * 70)

    db_connection = sqlite3.connect(DATABASE_PATH)

    # if_exists="replace" keeps the pipeline idempotent: re-running it
    # rebuilds the table instead of appending duplicate data.
    merged_df.to_sql(SQL_TABLE_NAME, db_connection, if_exists="replace", index=False)
    print(f"\nLoaded {len(merged_df)} rows into '{SQL_TABLE_NAME}' table at {DATABASE_PATH}")

    top_3_products_query = f"""
        SELECT product_name, SUM(quantity) AS total_quantity_sold
        FROM {SQL_TABLE_NAME}
        GROUP BY product_name
        ORDER BY total_quantity_sold DESC
        LIMIT 3;
    """
    top_3_products_df = pd.read_sql(top_3_products_query, db_connection)
    print("\n--- Top 3 Best-Selling Products (by quantity) ---")
    print(top_3_products_df)

    db_connection.close()


# ----------------------------------------------------------------------
# TASK 5: REPORTING & INSIGHTS
# ----------------------------------------------------------------------
def generate_report(merged_df):
    """
    Run reporting queries and print a plain-language summary for the
    business team.

    Args:
        merged_df (pd.DataFrame): Final cleaned & merged dataset.
    """
    print("\n" + "=" * 70)
    print("TASK 5: REPORTING & INSIGHTS")
    print("=" * 70)

    db_connection = sqlite3.connect(DATABASE_PATH)

    revenue_per_store_per_day_query = f"""
        SELECT store_name, sale_date, SUM(total_revenue) AS total_revenue
        FROM {SQL_TABLE_NAME}
        GROUP BY store_name, sale_date
        ORDER BY sale_date, store_name;
    """
    revenue_per_store_per_day_df = pd.read_sql(revenue_per_store_per_day_query, db_connection)
    print("\n--- Total Revenue per Store per Day ---")
    print(revenue_per_store_per_day_df)

    db_connection.close()

    # Plain-language summary metrics for quick business consumption.
    total_transactions = len(merged_df)
    total_revenue = merged_df["total_revenue"].sum()
    top_selling_city = merged_df.groupby("city")["total_revenue"].sum().idxmax()
    top_selling_product = merged_df.groupby("product_name")["quantity"].sum().idxmax()

    print("\n--- SUMMARY REPORT ---")
    print(f"Total Transactions : {total_transactions}")
    print(f"Total Revenue      : Rs. {total_revenue:,.2f}")
    print(f"Top Selling City   : {top_selling_city}")
    print(f"Top Selling Product: {top_selling_product}")


# ----------------------------------------------------------------------
# TASK 6: PIPELINE & ERROR HANDLING
# ----------------------------------------------------------------------
def run_pipeline():
    """
    Run the full pipeline end to end: load -> clean -> transform ->
    load to DB -> report. Wrapped in error handling so a missing or
    malformed file produces a clear message instead of a crash.
    """
    try:
        sales_df, products_df, stores_df = load_data()
        sales_df = clean_sales_data(sales_df)
        sales_df = validate_referential_integrity(sales_df, products_df, stores_df)
        merged_df = transform_data(sales_df, products_df, stores_df)
        load_to_database(merged_df)
        generate_report(merged_df)

        print("\n" + "=" * 70)
        print("PIPELINE COMPLETED SUCCESSFULLY")
        print("=" * 70)

    except FileNotFoundError as error:
        logger.error("A required file is missing: %s", error)
    except pd.errors.EmptyDataError as error:
        logger.error("One of the CSV files is empty: %s", error)
    except pd.errors.ParserError as error:
        logger.error("One of the CSV files is malformed and could not be parsed: %s", error)
    except KeyError as error:
        logger.error("An expected column is missing from one of the source files: %s", error)
    except Exception as error:  # noqa: BLE001 - catch-all by design for Task 6
        logger.error("Pipeline failed due to an unexpected error: %s", error)


if __name__ == "__main__":
    run_pipeline()
