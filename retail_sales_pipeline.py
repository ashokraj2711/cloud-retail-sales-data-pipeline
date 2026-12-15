import time
import awswrangler as wr
import boto3
import pandas as pd

glue = boto3.client("glue")


def lambda_handler(event, context):
    bucket = "company-retail-sales-data"
    stores = ["001", "002", "003"]

    # 1. Data Ingestion
    dfs = []
    for store_id in stores:
        df = wr.s3.read_csv(path=f"s3://{bucket}/raw/sales/store_{store_id}_sales.csv")
        df["store_id"] = store_id
        dfs.append(df)

    sales = pd.concat(dfs, ignore_index=True)

    # 2. Data Cleaning
    str_columns = [
        "transaction_id",
        "product_id",
        "product_name",
        "category",
        "customer_id",
        "payment_method",
    ]
    for column in str_columns:
        sales[column] = sales[column].astype("string").str.strip()

    sales.replace(
        {
            "nan": pd.NA,
            "NaN": pd.NA,
            "None": pd.NA,
            "none": pd.NA,
            "": pd.NA,
            "Nil": pd.NA,
            "nil": pd.NA,
            "N/A": pd.NA,
            "n/a": pd.NA,
        },
        inplace=True,
    )

    sales["product_name"] = sales["product_name"].str.lower()
    sales["category"] = sales["category"].str.lower()

    sales["transaction_date"] = pd.to_datetime(
        sales["transaction_date"].astype("string").str.strip(), errors="coerce"
    )
    sales["unit_price"] = pd.to_numeric(sales["unit_price"], errors="coerce")
    sales["quantity"] = pd.to_numeric(sales["quantity"], errors="coerce")

    # 3. Data Validation
    duplicate_mask = (sales["transaction_id"].notna()) & (
        sales.duplicated(subset=["store_id", "transaction_id"], keep="first")
    )

    invalid_rows = (
        (sales["transaction_id"].isna())
        | (sales["transaction_date"].isna())
        | (sales["product_id"].isna())
        | (sales["product_name"].isna())
        | (sales["category"].isna())

        | ((sales["quantity"].isna()) | (sales["quantity"] <= 0))
        | ((sales["unit_price"].isna()) | (sales["unit_price"] <= 0))
        | (sales["payment_method"].isna())
        | duplicate_mask
    )

    valid_sales = sales[~invalid_rows].copy()
    invalid_sales = sales[invalid_rows].copy()
    duplicate_records = sales.index[duplicate_mask]

    if not invalid_sales.empty:
        for row, record in invalid_sales.iterrows():
            reasons = []
            if pd.isna(record["transaction_id"]):
                reasons.append("MISSING_TRANSACTION_ID")
            if pd.isna(record["transaction_date"]):
                reasons.append("MISSING_TRANSACTION_DATE")
            if pd.isna(record["product_id"]):
                reasons.append("MISSING_PRODUCT_ID")
            if pd.isna(record["product_name"]):
                reasons.append("MISSING_PRODUCT_NAME")
            if pd.isna(record["category"]):
                reasons.append("MISSING_CATEGORY")
            if pd.isna(record["quantity"]):
                reasons.append("MISSING_QUANTITY")
            elif record["quantity"] <= 0:
                reasons.append("INVALID_QUANTITY")
            if pd.isna(record["unit_price"]):
                reasons.append("MISSING_UNIT_PRICE")
            elif record["unit_price"] <= 0:
                reasons.append("INVALID_UNIT_PRICE")
            if pd.isna(record["payment_method"]):
                reasons.append("MISSING_PAYMENT_METHOD")
            if row in duplicate_records:
                reasons.append("DUPLICATE_TRANSACTION")

            invalid_sales.loc[row, "reason"] = "; ".join(reasons)

    # 4. Transformation
    valid_sales["total_amount"] = valid_sales["quantity"] * valid_sales["unit_price"]

    # 5. Load
    if not valid_sales.empty:
        wr.s3.to_csv(
            df=valid_sales,
            path=f"s3://{bucket}/processed/sales/",
            mode="overwrite",
            dataset=True,
            index=False,
        )

    if not invalid_sales.empty:
        wr.s3.to_csv(
            df=invalid_sales,
            path=f"s3://{bucket}/rejected/sales/",
            mode="overwrite",
            dataset=True,
            index=False,
        )

    # 6. Run Glue Crawler
    crawler_name = "company_retail_sales_crawler"
    glue.start_crawler(Name=crawler_name)
    print("Crawler started...")
    time.sleep(5)

    while True:
        crawler_response = glue.get_crawler(Name=crawler_name)
        state = crawler_response["Crawler"]["State"]
        if state == "READY":
            status = crawler_response["Crawler"].get("LastCrawl", {}).get("Status", "UNKNOWN")
            break
        time.sleep(5)

    # 7. Analytical Queries
    if status == "SUCCEEDED":
        reports = {
            "total_revenue": "SELECT SUM(total_amount) AS total_revenue FROM sales",
            "total_number_of_transactions": "SELECT store_id, count(*) AS total_number_of_transactions FROM sales GROUP BY store_id",
            "total_units_sold": "SELECT store_id, sum(quantity) AS total_units_sold FROM sales GROUP BY store_id",
            "highest_revenue_store": """
                WITH sales_with_revenue AS (
                    SELECT store_id, SUM(total_amount) AS total_revenue FROM sales GROUP BY store_id
                ), ranked_sales AS (
                    SELECT store_id, total_revenue, RANK() OVER(ORDER BY total_revenue DESC) AS rnk FROM sales_with_revenue
                ) SELECT * FROM ranked_sales WHERE rnk = 1
            """,
            "average_transaction_value_for_each_store": "SELECT store_id, AVG(total_amount) AS average_transaction_value FROM sales GROUP BY store_id",
            "Top_products_by_quantity_sold": """
                WITH products_with_units_sold AS (
                    SELECT product_id, product_name, SUM(quantity) AS units_sold FROM sales GROUP BY product_id, product_name
                ), ranked_products AS (
                    SELECT *, RANK() OVER(ORDER BY units_sold DESC) AS rnk FROM products_with_units_sold
                ) SELECT product_id, product_name, units_sold FROM ranked_products WHERE rnk <= 5
            """,
            "highest_revenue_generated_category": """
                WITH category_with_revenue AS (
                    SELECT category, SUM(total_amount) AS total_revenue FROM sales GROUP BY category
                ), ranked_category AS (
                    SELECT *, RANK() OVER(ORDER BY total_revenue DESC) AS rnk FROM category_with_revenue
                ) SELECT category, total_revenue FROM ranked_category WHERE rnk = 1
            """,
            "total_revenue_by_date": "SELECT transaction_date, SUM(total_amount) AS total_revenue FROM sales GROUP BY transaction_date",
            "frequently_used_payment_method": """
                WITH payment_method_frequency AS (
                    SELECT payment_method, COUNT(*) AS times_used FROM sales GROUP BY payment_method
                ), ranked_records AS (
                    SELECT *, DENSE_RANK() OVER(ORDER BY times_used DESC) AS rnk FROM payment_method_frequency
                ) SELECT payment_method, times_used FROM ranked_records WHERE rnk = 1
            """,
            "top_5_customers_by_spending": """
                WITH customers_with_spending AS (
                    SELECT customer_id, SUM(total_amount) AS total_spending FROM sales WHERE customer_id IS NOT NULL GROUP BY customer_id
                ), ranked_records AS (
                    SELECT *, RANK() OVER(ORDER BY total_spending DESC) AS rnk FROM customers_with_spending
                ) SELECT customer_id, total_spending FROM ranked_records WHERE rnk <= 5
            """
        }

        for report_name, sql in reports.items():
            report_path = f"s3://{bucket}/curated/sales_reports/{report_name}/"
            df = wr.athena.read_sql_query(
                sql=sql,
                database="company_retail_data",
                ctas_approach=False,
                s3_output=f"s3://{bucket}/query_results/"
            )
            wr.s3.to_csv(
                df=df,
                path=report_path,
                mode="overwrite",
                dataset=True,
                index=False
            )

    return {"statusCode": 200, "crawlerStatus": status}
