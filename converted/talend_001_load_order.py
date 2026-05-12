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
    'JOB_LOAD_ORDER',
    default_args=default_args,
    description='Load order data from OSS to DW with transformations',
    schedule_interval='@daily',
    catchup=False,
    params={
        'ENV': 'prod',
        'WATERMARK_TS': '1970-01-01',
        'BATCH_ID': '0'
    }
)

def extract_and_transform_orders(**context):
    """Extract orders from OSS, lookup seller data, transform and load to DW"""
    
    # Get parameters
    env = context['params'].get('ENV', 'prod')
    watermark_ts = context['params'].get('WATERMARK_TS', '1970-01-01')
    batch_id = int(context['params'].get('BATCH_ID', '0'))
    
    # Database connections
    oss_hook = MySqlHook(mysql_conn_id='MYSQL_OSS')
    dw_hook = MySqlHook(mysql_conn_id='MYSQL_DW')
    
    try:
        # Extract from OSS (tDBInput_1)
        extract_query = f"""
        SELECT id, payload, updated_ts 
        FROM stg_order 
        WHERE updated_ts > '{watermark_ts}'
        """
        
        logging.info(f"Extracting orders with watermark: {watermark_ts}")
        orders_df = oss_hook.get_pandas_df(extract_query)
        
        if orders_df.empty:
            logging.info("No new orders to process")
            return
        
        # Lookup seller data (tDBLookup_1)
        seller_query = "SELECT seller_id, seller_code FROM dim_seller"
        sellers_df = dw_hook.get_pandas_df(seller_query)
        
        # Transform data (tMap_1)
        current_ts = datetime.CURRENT_TIMESTAMP()
        
        # Filter out null IDs and add batch info
        valid_orders = orders_df[orders_df['id'].notna()].copy()
        valid_orders['batch_id'] = batch_id
        valid_orders['loaded_ts'] = current_ts
        
        # Merge with seller lookup (assuming payload contains seller info)
        # This is a simplified merge - adjust based on actual payload structure
        transformed_orders = valid_orders.copy()
        
        if not transformed_orders.empty:
            # Load to DW (tDBOutput_1 - UPDATE_OR_INSERT)
            logging.info(f"Loading {len(transformed_orders)} orders to fact_order")
            
            # Convert DataFrame to records for upsert
            for _, row in transformed_orders.iterrows():
                upsert_query = f"""
                INSERT INTO fact_order (id, payload, updated_ts, batch_id, loaded_ts)
                VALUES ({row['id']}, '{row['payload']}', '{row['updated_ts']}', {row['batch_id']}, '{row['loaded_ts']}')
                ON DUPLICATE KEY UPDATE
                    payload = VALUES(payload),
                    updated_ts = VALUES(updated_ts),
                    batch_id = VALUES(batch_id),
                    loaded_ts = VALUES(loaded_ts)
                """
                dw_hook.run(upsert_query)
        
        logging.info(f"Successfully processed {len(transformed_orders)} orders")
        
    except Exception as e:
        logging.error(f"Error in order processing: {str(e)}")
        raise AirflowException(f"Order processing failed: {str(e)}")

def handle_errors(**context):
    """Error handling function (tLogCatcher_1 + tDie_1)"""
    logging.error("Error detected in order processing workflow")
    raise AirflowException("Workflow failed - terminating execution")

# Define tasks
extract_transform_load = PythonOperator(
    task_id='extract_transform_load_orders',
    python_callable=extract_and_transform_orders,
    dag=dag,
    on_failure_callback=lambda context: handle_errors(**context)
)

error_handler = PythonOperator(
    task_id='error_handler',
    python_callable=handle_errors,
    dag=dag,
    trigger_rule='one_failed'
)

# Task dependencies
extract_transform_load >> error_handler