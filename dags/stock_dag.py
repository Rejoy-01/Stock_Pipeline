from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago
import sys
import os

# Add scripts directory to Python path
sys.path.append('/opt/airflow/scripts')

from stocks import StockDataPipeline

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
}

# Define the DAG
dag = DAG(
    'stock_data_pipeline',
    default_args=default_args,
    description='A data pipeline to fetch and store stock market data',
    schedule_interval='0 9 * * 1-5',  # Run at 9 AM on weekdays
    max_active_runs=1,
    tags=['stock', 'data', 'pipeline'],
)

def fetch_and_store_stock_data(**context):
    """Task to fetch and store stock data"""
    try:
        pipeline = StockDataPipeline()
        result = pipeline.run_pipeline(days=30)
        
        # Log the results
        context['task_instance'].xcom_push(key='pipeline_result', value=result)
        
        # Check if pipeline was successful
        if result['successful_symbols'] == 0:
            raise Exception("No symbols were processed successfully")
        
        return result
        
    except Exception as e:
        print(f"Pipeline execution failed: {e}")
        raise

def validate_data_quality(**context):
    """Task to validate data quality after pipeline execution"""
    try:
        pipeline = StockDataPipeline()
        connection = pipeline.get_db_connection()
        cursor = connection.cursor()
        
        # Check if we have recent data
        cursor.execute("""
            SELECT COUNT(*) as count, 
                   MIN(date) as min_date, 
                   MAX(date) as max_date,
                   COUNT(DISTINCT symbol) as symbol_count
            FROM stock_data 
            WHERE date >= CURRENT_DATE - INTERVAL '30 days'
        """)
        
        result = cursor.fetchone()
        count, min_date, max_date, symbol_count = result
        
        # Validate data quality
        if count == 0:
            raise Exception("No recent data found in database")
        
        if symbol_count < 3:  # Expect at least 3 symbols
            print(f"Warning: Only {symbol_count} symbols found in recent data")
        
        # Check for missing data
        cursor.execute("""
            SELECT symbol, COUNT(*) as record_count
            FROM stock_data 
            WHERE date >= CURRENT_DATE - INTERVAL '30 days'
            GROUP BY symbol
            HAVING COUNT(*) < 20  -- Expect at least 20 trading days
        """)
        
        missing_data = cursor.fetchall()
        if missing_data:
            print(f"Warning: Symbols with insufficient data: {missing_data}")
        
        connection.close()
        
        validation_result = {
            'total_records': count,
            'date_range': f"{min_date} to {max_date}",
            'symbol_count': symbol_count,
            'missing_data_symbols': len(missing_data)
        }
        
        context['task_instance'].xcom_push(key='validation_result', value=validation_result)
        return validation_result
        
    except Exception as e:
        print(f"Data validation failed: {e}")
        raise

def send_notification(**context):
    """Task to send notification about pipeline status"""
    try:
        # Get results from previous tasks
        pipeline_result = context['task_instance'].xcom_pull(key='pipeline_result', task_ids='fetch_and_store_stock_data')
        validation_result = context['task_instance'].xcom_pull(key='validation_result', task_ids='validate_data_quality')
        
        # Create notification message
        message = f"""
        Stock Data Pipeline Execution Report:
        
        Pipeline Results:
        - Successful symbols: {pipeline_result['successful_symbols']}/{pipeline_result['total_symbols']}
        - Total records processed: {pipeline_result['total_records']}
        
        Data Quality Validation:
        - Total records in database: {validation_result['total_records']}
        - Date range: {validation_result['date_range']}
        - Symbols with data: {validation_result['symbol_count']}
        - Symbols with missing data: {validation_result['missing_data_symbols']}
        
        Execution time: {datetime.now()}
        """
        
        print(message)
        
        # In a real scenario, you would send this via email, Slack, etc.
        # For now, we just log it
        
        return {
            'status': 'success',
            'message': message,
            'timestamp': datetime.now().isoformat()
        }
        
    except Exception as e:
        print(f"Notification task failed: {e}")
        raise

# Define tasks
fetch_task = PythonOperator(
    task_id='fetch_and_store_stock_data',
    python_callable=fetch_and_store_stock_data,
    dag=dag,
)

validate_task = PythonOperator(
    task_id='validate_data_quality',
    python_callable=validate_data_quality,
    dag=dag,
)

notification_task = PythonOperator(
    task_id='send_notification',
    python_callable=send_notification,
    dag=dag,
)

# Define task dependencies
fetch_task >> validate_task >> notification_task
