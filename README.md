# RetailMart Data Engineering Pipeline

A small end-to-end data pipeline that cleans, transforms, and loads
RetailMart's daily sales data so the business team can use it for
reporting.

## Project Structure

```
retail_pipeline/
├── sales_data.csv      # Raw daily sales transactions (34 rows, with
│                       # intentional missing values and duplicates)
├── products.csv        # Product reference data (product_id, name, category, price)
├── stores.csv          # Store reference data (store_id, name, city, region)
├── pipeline.py          # Main pipeline script (all tasks)
├── retailmart.db        # SQLite database created/refreshed when the pipeline runs
├── run_output.txt        # Sample console output from a full pipeline run
└── README.md             # This file
```

## Requirements

- Python 3.8+
- pandas
- numpy

Install dependencies:

```bash
pip install pandas numpy
```

(`sqlite3` is part of the Python standard library, no install needed.)

## How to Run

1. Keep all three CSV files in the same folder as `pipeline.py`.
2. From a terminal, inside that folder, run:

```bash
python pipeline.py
```

This executes `run_pipeline()`, which performs every step below in
order and prints progress and results to the console.

## What the Pipeline Does

| Step | Task | What happens |
|------|------|--------------|
| 1 | Data Ingestion | Loads the 3 CSVs into DataFrames, prints shape/preview, checks for missing values |
| 2 | Data Cleaning | Removes duplicate rows, fills missing `quantity` with 0, drops rows with missing `amount`, fixes `sale_date`/`amount` data types |
| 2+ | Data Quality Validation *(extra)* | Flags sales rows referencing a `store_id`/`product_id` that doesn't exist in the reference tables, and rows with negative quantity. Flagged rows are logged for visibility and excluded from revenue calculations |
| 3 | Data Transformation | Merges sales + products + stores, adds `total_revenue`, computes mean/max/min revenue with NumPy, aggregates revenue by city |
| 4 | Data Loading (SQL) | Loads the final dataset into a SQLite table `retail_sales`, runs a query for the top 3 best-selling products |
| 5 | Reporting & Insights | Runs a query for revenue per store per day, prints a summary report (total transactions, total revenue, top city, top product) |
| 6 | Pipeline & Error Handling | Wraps everything in `run_pipeline()` with try/except so a missing or empty file fails gracefully with a clear message instead of crashing |

## Sample Output

See `run_output.txt` for a full sample run, including:

- Total Transactions: 31 (after cleaning and removing flagged/invalid rows)
- Total Revenue: ₹14,485.00
- Top Selling City: Delhi
- Top Selling Product: Tata Salt 1kg

## Notes on Data Quality (intentional, for testing the pipeline)

`sales_data.csv` deliberately includes:
- A few rows with missing `quantity`
- A few rows with missing `amount`
- Two duplicate transaction rows
- One sale referencing a `store_id` that doesn't exist in `stores.csv`
- One sale referencing a `product_id` that doesn't exist in `products.csv`
- One sale with a negative `quantity`

The missing-value cases are handled by the cleaning step (Task 2). The
referential and logical-validity issues are caught by the dedicated
`validate_referential_integrity()` step, which logs them clearly and
excludes them from the dataset used for revenue calculations, so bad
data can't silently distort the business reporting.

## Inspecting the Database

After running the pipeline, `retailmart.db` will contain a single
table, `retail_sales`, with the fully cleaned and merged dataset. You
can inspect it with any SQLite client, or directly in Python:

```python
import sqlite3
import pandas as pd

conn = sqlite3.connect("retailmart.db")
df = pd.read_sql("SELECT * FROM retail_sales LIMIT 10;", conn)
print(df)
conn.close()
```
