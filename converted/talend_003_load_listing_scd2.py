from datetime import datetime, timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.models import Variable
import pandas as pd
import logging
import json

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1, tzinfo=pendulum.timezone('UTC')),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

def extract_staging_data(**context):
    """Extract data from staging table with watermark filter"""
    mysql_oss_hook = MySqlHook(mysql_conn_id='MYSQL_OSS')
    
    watermark_ts = context['dag_run'].conf.get('WATERMARK_TS', '1970-01-01')
    
    query = f"""
    SELECT id, payload, updated_ts 
    FROM stg_listing 
    WHERE updated_ts > '{watermark_ts}'
    """
    
    df = mysql_oss_hook.get_pandas_df(query)
    logging.info(f"Extracted {len(df)} records from stg_listing")
    
    return df.to_json(orient='records')

def lookup_seller_data(**context):
    """Lookup seller data from dimension table"""
    mysql_dw_hook = MySqlHook(mysql_conn_id='MYSQL_DW')
    
    query = "SELECT seller_id, seller_code FROM dim_seller"
    seller_df = mysql_dw_hook.get_pandas_df(query)
    
    return seller_df.to_json(orient='records')

def transform_and_map_data(**context):
    """Transform data with mapping logic and filtering"""
    
    staging_data = json.loads(context['task_instance'].xcom_pull(task_ids='extract_staging_data'))
    seller_data = json.loads(context['task_instance'].xcom_pull(task_ids='lookup_seller_data'))
    
    staging_df = pd.DataFrame(staging_data)
    seller_df = pd.DataFrame(seller_data)
    
    if staging_df.empty:
        logging.info("No staging data to process")
        return {'main_output': json.dumps([]), 'reject_output': json.dumps([])}
    
    main_df = staging_df[staging_df['id'].notna()].copy()
    reject_df = staging_df[staging_df['id'].isna()].copy()
    
    batch_id = context['dag_run'].conf.get('BATCH_ID', 0)
    loaded_ts = datetime.utcnow().isoformat()
    
    main_df['batch_id'] = int(batch_id)
    main_df['loaded_ts'] = loaded_ts
    
    if not seller_df.empty and not main_df.empty:
        main_df = main_df.merge(seller_df, how='left', left_on='id', right_on='seller_id')
    
    logging.info(f"Processed {len(main_df)} main records, {len(reject_df)} rejected records")
    
    return {
        'main_output': main_df.to_json(orient='records'),
        'reject_output': reject_df.to_json(orient='records')
    }

def upsert_dimension_data(**context):
    """Update or insert data into dimension table"""
    
    mysql_dw_hook = MySqlHook(mysql_conn_id='MYSQL_DW')
    
    transform_result = context['task_instance'].xcom_pull(task_ids='transform_and_map_data')
    main_data = json.loads(transform_result['main_output'])
    
    if not main_data:
        logging.info("No data to upsert")
        return
    
    main_df = pd.DataFrame(main_data)
    
    connection = mysql_dw_hook.get_conn()
    cursor = connection.cursor()
    
    try:
        for _, row in main_df.iterrows():
            upsert_query = """
            INSERT INTO dim_listing (id, payload, updated_ts, batch_id, loaded_ts, seller_id, seller_code)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                payload = VALUES(payload),
                updated_ts = VALUES(updated_ts),
                batch_id = VALUES(batch_id),
                loaded_ts = VALUES(loaded_ts),
                seller_id = VALUES(seller_id),
                seller_code = VALUES(seller_code)
            """
            
            cursor.execute(upsert_query, (
                row.get('id'),
                row.get('payload'),
                row.get('updated_ts'),
                row.get('batch_id'),
                row.get('loaded_ts'),
                row.get('seller_id'),
                row.get('seller_code')
            ))
        
        connection.commit()
        logging.info(f"Successfully upserted {len(main_df)} records")
        
    except Exception as e:
        connection.rollback()
        logging.error(f"Error during upsert: {str(e)}")
        raise
    finally:
        cursor.close()
        connection.close()

def handle_errors(**context):
    """Handle errors and log them"""
    logging.error("Job failed - executing error handling")
    raise Exception("Job terminated due to errors")

with DAG(
    'JOB_DIM_LISTING_SCD2',
    default_args=default_args,
    description='SCD2 dimension loading job for listings',
    schedule_interval=None,
    catchup=False,
    params={
        'ENV': 'prod',
        'WATERMARK_TS': '1970-01-01',
        'BATCH_ID': 0
    }
) as dag:

    extract_staging_data_task = PythonOperator(
        task_id='extract_staging_data',
        python_callable=extract_staging_data,
        on_failure_callback=lambda context: logging.error("Extract task failed")
    )

    lookup_seller_data_task = PythonOperator(
        task_id='lookup_seller_data',
        python_callable=lookup_seller_data,
        on_failure_callback=lambda context: logging.error("Lookup task failed")
    )

    transform_and_map_data_task = PythonOperator(
        task_id='transform_and_map_data',
        python_callable=transform_and_map_data,
        on_failure_callback=lambda context: logging.error("Transform task failed")
    )

    upsert_dimension_data_task = PythonOperator(
        task_id='upsert_dimension_data',
        python_callable=upsert_dimension_data,
        on_failure_callback=lambda context: logging.error("Upsert task failed")
    )

    handle_errors_task = PythonOperator(
        task_id='handle_errors',
        python_callable=handle_errors,
        trigger_rule='one_failed'
    )

    [extract_staging_data_task, lookup_seller_data_task] >> transform_and_map_data_task >> upsert_dimension_data_task
    [extract_staging_data_task, lookup_seller_data_task, transform_and_map_data_task, upsert_dimension_data_task] >> handle_errors_task