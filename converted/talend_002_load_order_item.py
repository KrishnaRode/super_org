from datetime import datetime, timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.models import Variable
from airflow.exceptions import AirflowException
import pandas as pd
import logging

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1, tzinfo=pendulum.timezone('UTC')),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    'JOB_LOAD_ORDER_ITEM',
    default_args=default_args,
    description='Load order item data from OSS to DW with transformations',
    schedule_interval='@daily',
    catchup=False,
    params={
        'ENV': 'prod',
        'WATERMARK_TS': '1970-01-01',
        'BATCH_ID': '0'
    }
)

def extract_and_transform_order_items(**context):
    """Extract from OSS, lookup seller data, transform and load to DW"""
    try:
        # Get parameters
        watermark_ts = context['params']['WATERMARK_TS']
        batch_id = int(context['params']['BATCH_ID'])
        
        # Initialize hooks
        oss_hook = MySqlHook(mysql_conn_id='MYSQL_OSS')
        dw_hook = MySqlHook(mysql_conn_id='MYSQL_DW')
        
        # Extract data from OSS
        extract_query = f"""
        SELECT id, payload, updated_ts 
        FROM stg_order_item 
        WHERE updated_ts > '{watermark_ts}'
        """
        
        logging.info(f"Extracting data with query: {extract_query}")
        source_df = oss_hook.get_pandas_df(extract_query)
        
        if source_df.empty:
            logging.info("No new records to process")
            return
        
        logging.info(f"Extracted {len(source_df)} records")
        
        # Get seller lookup data
        seller_lookup_query = "SELECT seller_id, seller_code FROM dim_seller"
        seller_df = dw_hook.get_pandas_df(seller_lookup_query)
        
        # Transform data
        current_ts = datetime.CURRENT_TIMESTAMP()
        
        # Filter out null IDs (tMap filter logic)
        filtered_df = source_df[source_df['id'].notna()].copy()
        
        # Add batch_id and loaded_ts (tMap variables)
        filtered_df['batch_id'] = batch_id
        filtered_df['loaded_ts'] = current_ts
        
        # Perform lookup join (tDBLookup logic)
        # Assuming payload contains seller information for lookup
        # This is a simplified join - adjust based on actual lookup logic
        result_df = filtered_df.merge(seller_df, how='left', left_on='id', right_on='seller_id')
        
        # Load to target table with upsert logic
        if not result_df.empty:
            # Convert DataFrame to records for upsert
            records = result_df.to_dict('records')
            
            for record in records:
                upsert_query = """
                INSERT INTO fact_order_item (id, payload, updated_ts, batch_id, loaded_ts, seller_id, seller_code)
                VALUES (%(id)s, %(payload)s, %(updated_ts)s, %(batch_id)s, %(loaded_ts)s, %(seller_id)s, %(seller_code)s)
                ON DUPLICATE KEY UPDATE
                    payload = VALUES(payload),
                    updated_ts = VALUES(updated_ts),
                    batch_id = VALUES(batch_id),
                    loaded_ts = VALUES(loaded_ts),
                    seller_id = VALUES(seller_id),
                    seller_code = VALUES(seller_code)
                """
                
                dw_hook.run(upsert_query, parameters=record)
            
            logging.info(f"Successfully loaded {len(records)} records to fact_order_item")
        
    except Exception as e:
        logging.error(f"Error in extract_and_transform_order_items: {str(e)}")
        raise AirflowException(f"Task failed: {str(e)}")

def handle_error_logging(**context):
    """Handle error logging and termination"""
    logging.error("Error detected in workflow execution")
    raise AirflowException("Workflow terminated due to error")

# Define tasks
extract_transform_load = PythonOperator(
    task_id='extract_transform_load_order_items',
    python_callable=extract_and_transform_order_items,
    dag=dag,
    on_failure_callback=lambda context: logging.error("ETL task failed")
)

error_handler = PythonOperator(
    task_id='error_handler',
    python_callable=handle_error_logging,
    dag=dag,
    trigger_rule='one_failed'
)

# Set dependencies
extract_transform_load >> error_handler