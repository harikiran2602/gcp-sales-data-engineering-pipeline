# GCP Sales Data Engineering Pipeline

## Project Overview

An end-to-end incremental data engineering pipeline built using Google Cloud Platform.

The pipeline ingests daily sales CSV files from Google Cloud Storage, validates the incoming data, loads it into BigQuery staging, and uses SQL MERGE operations to update the final sales table.

Apache Airflow, running on Google Cloud Composer, orchestrates the workflow.

## Architecture

Google Cloud Storage → Cloud Composer (Airflow) → BigQuery Staging → BigQuery MERGE → Final Sales Table

## Technologies Used

- Google Cloud Storage (GCS)
- Google Cloud Composer
- Apache Airflow
- Google BigQuery
- Python
- SQL
- Git and GitHub

## Pipeline Workflow

The DAG contains six tasks:

1. **check_gcs_file** – Waits for the date-specific CSV file in GCS.
2. **validate_sales** – Validates CSV headers and checks that records exist.
3. **load_to_bigquery** – Loads incoming CSV data into the staging table.
4. **verify_staging** – Checks for empty data and invalid values.
5. **merge_to_final** – Uses BigQuery MERGE to insert new orders and update eligible existing orders.
6. **verify_data** – Checks that the final table contains records and unique order IDs.

## Key Engineering Concepts

- Automated workflow orchestration using Airflow.
- Date-based file ingestion.
- Data validation and quality checks.
- BigQuery staging and final-table design.
- Deduplication using ROW_NUMBER().
- Incremental data loading using MERGE.
- Idempotent processing of repeated input files.
- Scheduled execution and sensor-based file arrival handling.

## Sample Data

The sample input contains sales orders with the following fields:

- order_id
- customer_name
- product
- quantity
- price
- order_date

## Validation Results

During the completed manual pipeline tests:

| Metric | Result |
|---|---:|
| Total records | 6 |
| Unique orders | 6 |
| Total sales | 113600 |
| Duplicate order IDs | 0 |

The same input file was processed again. The record count and sales amount remained unchanged, demonstrating idempotent processing for the tested input.

## Scheduling

The DAG is configured to run daily at 6:00 AM using the Asia/Kolkata timezone.

A GCS sensor waits for the date-specific input file before processing.

## Repository Structure

```text
gcp-sales-data-engineering-pipeline/
│
├── dags/
│   └── datacolor_sales_pipeline.py
│
├── data/
│   └── sample/
│       └── sales_20261129.csv
│
├── docs/
│   └── architecture.png
│
├── README.md
└── .gitignore
```

## Future Improvements

- Add an updated_at timestamp for reliable record versioning.
- Use batch-specific staging tables to support concurrent processing.
- Add automated failure notifications.
- Implement stronger schema and business-rule validation.
- Add automated tests and CI/CD deployment.
- Improve configuration management using Airflow Variables or environment variables.

## Disclaimer

This is a learning and portfolio project. Cloud resources, permissions, and configuration must be set up in the user's own GCP environment before deployment.

## Architecture

```mermaid
flowchart TD
    A["Daily Sales CSV Files"] --> B["Google Cloud Storage"]
    B --> C["Airflow GCS Sensor"]
    C --> D["Python Data Validation"]
    D --> E["BigQuery Staging Table"]
    E --> F["Staging Data Quality Check"]
    F --> G["Deduplication and MERGE"]
    G --> H["BigQuery Final Table"]
    H --> I["Final Data Quality Verification"]
```

## Pipeline Workflow

1. Sales CSV files arrive in Google Cloud Storage.
2. Airflow waits for the expected daily file.
3. Python validates the CSV structure and data.
4. Validated records are loaded into BigQuery staging.
5. Staging data quality checks are performed.
6. Deduplication and MERGE update the final table.
7. Final data quality verification confirms the result.


## Pipeline Execution Evidence

### 1. Airflow DAG Execution

All six pipeline tasks completed successfully.

![Airflow DAG Success](docs/airflow-success.png.png)

### 2. BigQuery Results

Final sales table validation: 6 records and total sales of 113,600.

![BigQuery Results](docs/bigquery-results.png.png)

### 3. Data Quality Checks

Validation results show no duplicate order IDs or invalid records.

![Data Quality Checks](docs/data-quality-checks.png.png)

