# Cloud-Based Retail Sales Data Pipeline

## Project Overview

An end-to-end cloud data engineering project that ingests sales data from multiple retail stores, cleans and validates the data, stores the processed data in Amazon S3, and makes it available for analytical queries using Amazon Athena.

## Business Scenario

A retail company operates three stores. Each store generates daily sales data in CSV format. The company needs a centralized data pipeline to consolidate sales data, handle data quality issues, and generate business reports.

## Architecture

**Data Sources → Amazon S3 (Raw) → Amazon lambda (Python & Pandas) → Amazon S3 (Processed / Rejected) → AWS Glue Crawler → AWS Glue Data Catalog → Amazon Athena → Analytical Reports**

## Technologies Used

- Python
- Pandas
- Boto3
- AWS Wrangler
- Amazon S3
- AWS Glue
- Amazon Athena
- SQL

## Project Workflow

1. Ingest CSV files from three retail stores stored in Amazon S3.
2. Combine the datasets into a single Pandas DataFrame.
3. Add a store identifier to each record.
4. Clean and standardize string columns.
5. Convert dates and numeric columns into appropriate data types.
6. Validate records and identify duplicates and invalid data.
7. Separate valid records from rejected records.
8. Calculate the total transaction amount.
9. Store processed data in Parquet format and rejected data in CSV format.
10. Use an AWS Glue crawler to create the Data Catalog table.
11. Execute analytical SQL queries using Amazon Athena.
12. Store analytical report outputs in Amazon S3.

## Data Quality Checks

- Missing transaction IDs
- Missing or invalid transaction dates
- Missing product information
- Missing or invalid quantities
- Missing or invalid unit prices
- Missing payment methods
- Duplicate transactions

Rejected records are stored separately with rejection reasons.

## Business Analytics

The pipeline generates reports for:

1. Total revenue across all stores
2. Total transactions per store
3. Units sold per store
4. Highest-revenue store
5. Average transaction value per store
6. Top five products by quantity sold
7. Category generating the highest revenue
8. Daily revenue
9. Most frequently used payment method
10. Top five customers by spending

## AWS Storage Structure

```text
company-retail-sales-data/
│
├── raw/
│   └── sales/
│       ├── store_001_sales.csv
│       ├── store_002_sales.csv
│       └── store_003_sales.csv
│
├── processed/
│   └── sales/
│
├── rejected/
│   └── sales/
│
└── curated/
    └── sales_reports/
        ├── total_revenue/
        ├── total_number_of_transactions/
        ├── total_units_sold/
        ├── highest_revenue_store/
        ├── average_transaction_value_for_each_store/
        ├── Top_products_by_quantity_sold/
        ├── highest_revenue_generated_category/
        ├── total_revenue_by_date/
        ├── frequently_used_payment_method/
        └── top_5_customers_by_spending/
```

## Learning Outcomes

- Building an end-to-end data pipeline using Python and AWS.
- Working with multiple CSV datasets.
- Performing data cleaning and validation using Pandas.
- Using Boto3 and AWS Wrangler to interact with AWS services.
- Storing analytical datasets in Parquet format.
- Cataloging data using AWS Glue.
- Performing SQL analytics using Amazon Athena.

## Security Notes

AWS credentials and account-specific information should never be committed to this repository. Use an appropriately configured AWS profile locally and an IAM role when running workloads on AWS.

## Disclaimer

This project uses sample retail sales data for learning and demonstration purposes.
