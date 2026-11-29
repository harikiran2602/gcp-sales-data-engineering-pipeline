
import csv
import io
import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator

from airflow.providers.google.cloud.sensors.gcs import (
    GCSObjectExistenceSensor
)

from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
    BigQueryCheckOperator
)

from google.cloud import storage


PROJECT_ID = "YOUR_GCP_PROJECT_ID"
BUCKET_NAME = "YOUR_GCS_BUCKET_NAME"
DATASET_ID = "sales_dataset"
TABLE_ID = "sales_raw"
STAGING_TABLE_ID = "sales_staging"

REQUIRED_COLUMNS = [
    "order_id",
    "customer_name",
    "product",
    "quantity",
    "price",
    "order_date"
]


def get_file_name(logical_date):
    return f"sales_{logical_date.strftime('%Y%m%d')}.csv"


def validate_sales(**context):
    data_interval_end = context["data_interval_end"]
    file_name = get_file_name(data_interval_end)

    client = storage.Client(project=PROJECT_ID)
    bucket = client.bucket(BUCKET_NAME)
    blob = bucket.blob(file_name)

    content = blob.download_as_text()
    reader = csv.DictReader(io.StringIO(content))

    if reader.fieldnames != REQUIRED_COLUMNS:
        raise ValueError("Invalid CSV column names")

    rows = list(reader)

    if not rows:
        raise ValueError("CSV contains no records")

    print(
        f"Validation successful. File: {file_name}, "
        f"Records: {len(rows)}"
    )


with DAG(
    dag_id="datacolor_sales_pipeline",
    start_date=pendulum.datetime(
        2026, 11, 28, tz="Asia/Kolkata"
    ),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["datacolor", "gcp", "bigquery"]
) as dag:

    check_gcs_file = GCSObjectExistenceSensor(
        task_id="check_gcs_file",
        bucket=BUCKET_NAME,
        object="{{ 'sales_' + data_interval_end.strftime('%Y%m%d') + '.csv' }}",
        google_cloud_conn_id="google_cloud_default",
        poke_interval=300,
        timeout=21600,
        mode="reschedule"
    )

    validate_data = PythonOperator(
        task_id="validate_sales",
        python_callable=validate_sales
    )

    load_to_bigquery = BigQueryInsertJobOperator(
        task_id="load_to_bigquery",
        configuration={
            "load": {
                "sourceUris": [
                    f"gs://{BUCKET_NAME}/sales_{{{{ data_interval_end.strftime('%Y%m%d') }}}}.csv"
                ],
                "destinationTable": {
                    "projectId": PROJECT_ID,
                    "datasetId": DATASET_ID,
                    "tableId": STAGING_TABLE_ID
                },
                "sourceFormat": "CSV",
                "skipLeadingRows": 1,
                "autodetect": True,
                "writeDisposition": "WRITE_TRUNCATE",
                "createDisposition": "CREATE_IF_NEEDED"
            }
        },
        location="asia-south2",
        gcp_conn_id="google_cloud_default"
    )

    verify_staging = BigQueryCheckOperator(
        task_id="verify_staging",
        sql=f"""
            SELECT
                COUNT(*) > 0
                AND COUNTIF(order_id IS NULL) = 0
                AND COUNTIF(customer_name IS NULL) = 0
                AND COUNTIF(price IS NULL OR price < 0) = 0
                AND COUNTIF(quantity IS NULL OR quantity <= 0) = 0
            FROM `{PROJECT_ID}.{DATASET_ID}.{STAGING_TABLE_ID}`
        """,
        use_legacy_sql=False,
        location="asia-south2",
        gcp_conn_id="google_cloud_default"
    )

    merge_to_final = BigQueryInsertJobOperator(
        task_id="merge_to_final",
        configuration={
            "query": {
                "query": f"""
                    MERGE `{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}` AS T

                    USING (
                        SELECT *
                        FROM `{PROJECT_ID}.{DATASET_ID}.{STAGING_TABLE_ID}`
                        QUALIFY ROW_NUMBER() OVER (
                            PARTITION BY order_id
                            ORDER BY order_date DESC
                        ) = 1
                    ) AS S

                    ON T.order_id = S.order_id

                    WHEN MATCHED
                    AND S.order_date > T.order_date
                    AND (
                        T.customer_name IS DISTINCT FROM S.customer_name
                        OR T.product IS DISTINCT FROM S.product
                        OR T.quantity IS DISTINCT FROM S.quantity
                        OR T.price IS DISTINCT FROM S.price
                        OR T.order_date IS DISTINCT FROM S.order_date
                    )
                    THEN UPDATE SET
                        customer_name = S.customer_name,
                        product = S.product,
                        quantity = S.quantity,
                        price = S.price,
                        order_date = S.order_date

                    WHEN NOT MATCHED THEN
                        INSERT (
                            order_id,
                            customer_name,
                            product,
                            quantity,
                            price,
                            order_date
                        )
                        VALUES (
                            S.order_id,
                            S.customer_name,
                            S.product,
                            S.quantity,
                            S.price,
                            S.order_date
                        )
                """,
                "useLegacySql": False
            }
        },
        location="asia-south2",
        gcp_conn_id="google_cloud_default"
    )

    verify_data = BigQueryCheckOperator(
        task_id="verify_data",
        sql=f"""
            SELECT
                COUNT(*) > 0
                AND COUNT(*) = COUNT(DISTINCT order_id)
            FROM `{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}`
        """,
        use_legacy_sql=False,
        location="asia-south2",
        gcp_conn_id="google_cloud_default"
    )

    check_gcs_file >> validate_data >> load_to_bigquery
    load_to_bigquery >> verify_staging
    verify_staging >> merge_to_final >> verify_data
