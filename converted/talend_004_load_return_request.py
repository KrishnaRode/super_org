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
    'JOB_LOAD_RETURNS',
    default_args=default_args,
    description='Load returns data from OSS to DW with transformations',
    schedule_interval='@daily',
    catchup=False,
    params={
        'ENV': 'prod',
        'WATERMARK_TS': '1970-01-01',
        'BATCH_ID': '0'
    }
)

def extract_and_transform_returns(**context):
    """Extract returns data, perform lookup and transformations"""
    try:
        # Get parameters
        env = context['params'].get('ENV', 'prod')
        watermark_ts = context['params'].get('WATERMARK_TS', '1970-01-01')
        batch_id = int(context['params'].get('BATCH_ID', '0'))
        
        # MySQL connections
        oss_hook = MySqlHook(mysql_conn_id='MYSQL_OSS')
        dw_hook = MySqlHook(mysql_conn_id='MYSQL_DW')
        
        # Extract data from OSS (tDBInput_1)
        extract_query = f"""
        SELECT id, payload, updated_ts 
        FROM stg_return_request 
        WHERE updated_ts > '{watermark_ts}'
        """
        
        oss_df = oss_hook.get_pandas_df(extract_query)
        logging.info(f"Extracted {len(oss_df)} records from OSS")
        
        if oss_df.empty:
            logging.info("No new records to process")
            return
        
        # Lookup seller data (tDBLookup_1)
        lookup_query = "SELECT seller_id, seller_code FROM dim_seller"
        seller_df = dw_hook.get_pandas_df(lookup_query)
        
        # Transform data (tMap_1)
        current_ts = datetime.CURRENT_TIMESTAMP()
        
        # Filter out null IDs and add variables
        main_df = oss_df[oss_df['id'].notna()].copy()
        main_df['batch_id'] = batch_id
        main_df['loaded_ts'] = current_ts
        
        # Perform lookup join (assuming payload contains seller info)
        # This is a simplified join - adjust based on actual business logic
        if not seller_df.empty:
            # Extract seller info from payload or use direct join
            # For this example, assuming direct join on a seller field
            pass
        
        # Store processed data for next task
        context['task_instance'].xcom_push(key='processed_data', value=main_df.to_dict('records'))
        context['task_instance'].xcom_push(key='record_count', value=len(main_df))
        
        logging.info(f"Processed {len(main_df)} records successfully")
        
    except Exception as e:
        logging.error(f"Error in extract_and_transform_returns: {str(e)}")
        raise AirflowException(f"Extract and transform failed: {str(e)}")

def load_to_warehouse(**context):
    """Load transformed data to warehouse (tDBOutput_1)"""
    try:
        # Get processed data from previous task
        processed_records = context['task_instance'].xcom_pull(key='processed_data', task_ids='extract_transform_task')
        record_count = context['task_instance'].xcom_pull(key='record_count', task_ids='extract_transform_task')
        
        if not processed_records:
            logging.info("No records to load")
            return
        
        dw_hook = MySqlHook(mysql_conn_id='MYSQL_DW')
        
        # Convert back to DataFrame for easier processing
        df = pd.DataFrame(processed_records)
        
        # Perform UPDATE_OR_INSERT operation
        for _, row in df.iterrows():
            # Check if record exists
            check_query = f"SELECT COUNT(*) as cnt FROM fact_return WHERE id = {row['id']}"
            result = dw_hook.get_first(check_query)
            
            if result[0] > 0:
                # Update existing record
                update_query = f"""
                UPDATE fact_return 
                SET payload = %s, updated_ts = %s, batch_id = %s, loaded_ts = %s
                WHERE id = %s
                """
                dw_hook.run(update_query, parameters=[
                    row['payload'], row['updated_ts'], row['batch_id'], 
                    row['loaded_ts'], row['id']
                ])
            else:
                # Insert new record
                insert_query = f"""
                INSERT INTO fact_return (id, payload, updated_ts, batch_id, loaded_ts)
                VALUES (%s, %s, %s, %s, %s)
                """
                dw_hook.run(insert_query, parameters=[
                    row['id'], row['payload'], row['updated_ts'], 
                    row['batch_id'], row['loaded_ts']
                ])
        
        logging.info(f"Successfully loaded {record_count} records to fact_return")
        
    except Exception as e:
        logging.error(f"Error in load_to_warehouse: {str(e)}")
        raise AirflowException(f"Load to warehouse failed: {str(e)}")

def handle_error(**context):
    """Error handling function (tLogCatcher_1 + tDie_1)"""
    logging.error("Job failed - executing error handler")
    
    # Get error information from context
    task_instance = context['task_instance']
    dag_run = context['dag_run']
    
    error_msg = f"Job JOB_LOAD_RETURNS failed for dag_run {dag_run.run_id}"
    logging.error(error_msg)
    
    # This will cause the task to fail and trigger notifications
    raise AirflowException("Job terminated due to error")

# Define tasks
extract_transform_task = PythonOperator(
    task_id='extract_transform_task',
    python_callable=extract_and_transform_returns,
    dag=dag
)

load_warehouse_task = PythonOperator(
    task_id='load_warehouse_task',
    python_callable=load_to_warehouse,
    dag=dag
)

error_handler_task = PythonOperator(
    task_id='error_handler_task',
    python_callable=handle_error,
    trigger_rule='one_failed',
    dag=dag
)

# Set task dependencies
extract_transform_task >> load_warehouse_task
[extract_transform_task, load_warehouse_task] >> error_handler_task