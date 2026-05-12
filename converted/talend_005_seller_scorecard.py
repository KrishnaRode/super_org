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
    'JOB_SELLER_SCORECARD',
    default_args=default_args,
    description='Seller scorecard ETL job converted from Talend',
    schedule_interval='@daily',
    catchup=False,
    tags=['seller', 'scorecard', 'etl']
)

def extract_order_items(**context):
    """Extract order items from OSS MySQL database"""
    try:
        env = Variable.get('ENV', default_var='prod')
        watermark_ts = Variable.get('WATERMARK_TS', default_var='1970-01-01')
        batch_id = int(Variable.get('BATCH_ID', default_var='0'))
        
        mysql_oss_hook = MySqlHook(mysql_conn_id='MYSQL_OSS')
        
        query = f"""
        SELECT id, payload, updated_ts 
        FROM fact_order_item 
        WHERE updated_ts > '{watermark_ts}'
        """
        
        df = mysql_oss_hook.get_pandas_df(query)
        logging.info(f"Extracted {len(df)} records from fact_order_item")
        
        # Store data for next task
        context['task_instance'].xcom_push(key='order_items_data', value=df.to_json(orient='records', date_format='iso'))
        context['task_instance'].xcom_push(key='batch_id', value=batch_id)
        
        return len(df)
        
    except Exception as e:
        logging.error(f"Error in extract_order_items: {str(e)}")
        raise AirflowException(f"Extract failed: {str(e)}")

def lookup_and_transform(**context):
    """Perform lookup and transformation logic"""
    try:
        # Get data from previous task
        order_items_json = context['task_instance'].xcom_pull(task_ids='extract_order_items', key='order_items_data')
        batch_id = context['task_instance'].xcom_pull(task_ids='extract_order_items', key='batch_id')
        
        if not order_items_json:
            logging.warning("No data received from extract task")
            return 0
            
        df = pd.read_json(order_items_json, orient='records')
        
        # Filter out null IDs (tMap filter logic)
        df_filtered = df[df['id'].notna()].copy()
        logging.info(f"Filtered data: {len(df_filtered)} records after removing null IDs")
        
        if len(df_filtered) == 0:
            logging.info("No valid records to process")
            return 0
        
        # Perform lookup against dim_seller
        mysql_dw_hook = MySqlHook(mysql_conn_id='MYSQL_DW')
        seller_lookup_df = mysql_dw_hook.get_pandas_df("SELECT seller_id, seller_code FROM dim_seller")
        
        # Add batch_id and loaded_ts (tMap variables)
        df_filtered['batch_id'] = batch_id
        df_filtered['loaded_ts'] = pd.Timestamp.CURRENT_TIMESTAMP()
        
        # Store transformed data for output task
        context['task_instance'].xcom_push(key='transformed_data', value=df_filtered.to_json(orient='records', date_format='iso'))
        context['task_instance'].xcom_push(key='seller_lookup', value=seller_lookup_df.to_json(orient='records'))
        
        return len(df_filtered)
        
    except Exception as e:
        logging.error(f"Error in lookup_and_transform: {str(e)}")
        raise AirflowException(f"Transform failed: {str(e)}")

def load_seller_scorecard(**context):
    """Load data into seller_scorecard table with upsert logic"""
    try:
        # Get transformed data
        transformed_json = context['task_instance'].xcom_pull(task_ids='lookup_and_transform', key='transformed_data')
        seller_lookup_json = context['task_instance'].xcom_pull(task_ids='lookup_and_transform', key='seller_lookup')
        
        if not transformed_json:
            logging.info("No data to load")
            return 0
            
        df = pd.read_json(transformed_json, orient='records')
        seller_df = pd.read_json(seller_lookup_json, orient='records')
        
        mysql_dw_hook = MySqlHook(mysql_conn_id='MYSQL_DW')
        
        # Perform upsert operation
        records_processed = 0
        for _, row in df.iterrows():
            # UPDATE_OR_INSERT logic
            upsert_query = """
            INSERT INTO seller_scorecard (id, payload, updated_ts, batch_id, loaded_ts)
            VALUES (%s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                payload = VALUES(payload),
                updated_ts = VALUES(updated_ts),
                batch_id = VALUES(batch_id),
                loaded_ts = VALUES(loaded_ts)
            """
            
            mysql_dw_hook.run(upsert_query, parameters=(
                row['id'],
                row['payload'],
                row['updated_ts'],
                row['batch_id'],
                row['loaded_ts']
            ))
            records_processed += 1
        
        logging.info(f"Successfully processed {records_processed} records")
        return records_processed
        
    except Exception as e:
        logging.error(f"Error in load_seller_scorecard: {str(e)}")
        raise AirflowException(f"Load failed: {str(e)}")

def handle_errors(**context):
    """Error handling logic equivalent to tLogCatcher + tDie"""
    try:
        # Check if any upstream tasks failed
        task_instances = context['dag_run'].get_task_instances()
        failed_tasks = [ti for ti in task_instances if ti.state == 'failed']
        
        if failed_tasks:
            error_msg = f"Job failed. Failed tasks: {[ti.task_id for ti in failed_tasks]}"
            logging.error(error_msg)
            raise AirflowException(error_msg)
        
        logging.info("Error handler completed - no errors detected")
        return "success"
        
    except Exception as e:
        logging.error(f"Critical error in error handler: {str(e)}")
        raise AirflowException(f"Error handler failed: {str(e)}")

# Define tasks
extract_task = PythonOperator(
    task_id='extract_order_items',
    python_callable=extract_order_items,
    dag=dag
)

transform_task = PythonOperator(
    task_id='lookup_and_transform',
    python_callable=lookup_and_transform,
    dag=dag
)

load_task = PythonOperator(
    task_id='load_seller_scorecard',
    python_callable=load_seller_scorecard,
    dag=dag
)

error_handler_task = PythonOperator(
    task_id='handle_errors',
    python_callable=handle_errors,
    trigger_rule='all_done',
    dag=dag
)

# Define dependencies
extract_task >> transform_task >> load_task >> error_handler_task