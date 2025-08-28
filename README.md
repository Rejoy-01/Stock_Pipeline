# Stock Data Pipeline with Apache Airflow

A Dockerized data pipeline that automatically fetches, processes, and stores stock market data using Apache Airflow and PostgreSQL.

## Project Overview

This project demonstrates a complete data engineering pipeline that:
- **Fetches Data**: Retrieves stock market data from Alpha Vantage API
- **Processes Data**: Parses JSON responses and extracts financial metrics
- **Stores Data**: Updates PostgreSQL database with structured data
- **Orchestrates**: Uses Apache Airflow for scheduling and workflow management
- **Handles Errors**: Includes comprehensive error handling and data validation

### Prerequisites
- Docker and Docker Compose installed
- Alpha Vantage API key (free at https://www.alphavantage.co/support/#api-key)

### Step 1: Setup Environment
1. **Get API Key**: Sign up at Alpha Vantage for a free API key
2. **Create .env file** in the project root:
```
ALPHA_VANTAGE_KEY=your_api_key
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow
POSTGRES_DB=stocks
```

### Step 2: Run the Pipeline
# Build and start all services
```bash
docker-compose up --build
```

### Step 3: Access Airflow UI
- Open browser: http://localhost:8080
- Login: `admin` / `admin`
- Find DAG: `stock_data_pipeline`

### Step 4: Test the Pipeline
```bash
# Test the data fetching script
docker-compose exec airflow-webserver python /opt/airflow/scripts/stocks.py

# Check database contents
docker-compose exec postgres psql -U airflow -d stocks -c "SELECT * FROM stock_data LIMIT 5;"
```

## Project Structure

```
Stock_Pipeline/
├── dags/stock_dag.py         
├── scripts/stocks.py           
├── docker-compose.yml         
├── Dockerfile                  
├── requirements.txt           
├── init.sql                   
├── .env                     
└── README.md             
```

## What the Pipeline Does

### 1. Data Fetching (`fetch_and_store_stock_data`)
- Fetches IBM stock data from Alpha Vantage API
- Handles API rate limits and errors
- Processes JSON response into structured data
- Stores data in PostgreSQL with UPSERT logic

### 2. Data Validation (`validate_data_quality`)
- Checks data completeness and quality
- Validates date ranges and symbol coverage
- Reports missing or insufficient data

### 3. Notification (`send_notification`)
- Generates execution reports
- Logs pipeline results and statistics

## Database Schema

The pipeline creates and populates a `stock_data` table:

```sql
CREATE TABLE stock_data (
    symbol VARCHAR(10) NOT NULL,
    date DATE NOT NULL,
    open_price DECIMAL(10,4),
    high_price DECIMAL(10,4),
    low_price DECIMAL(10,4),
    close_price DECIMAL(10,4),
    volume BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (symbol, date)
);
```

## Testing Instructions

### Manual Testing
```bash
# 1. Test API connection
docker-compose exec airflow-webserver python -c "
import os
import requests
from dotenv import load_dotenv
load_dotenv()
api_key = os.getenv('ALPHA_VANTAGE_KEY')
url = f'https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol=IBM&apikey={api_key}&outputsize=compact'
response = requests.get(url)
print('API Status:', response.status_code)
data = response.json()
print('Response keys:', list(data.keys())[:3])
"

# 2. Test database connection
docker-compose exec postgres psql -U airflow -d stocks -c "SELECT COUNT(*) FROM stock_data;"

# 3. Test pipeline script
docker-compose exec airflow-webserver python /opt/airflow/scripts/stocks.py
```

### Airflow DAG Testing
1. Open http://localhost:8080
2. Find `stock_data_pipeline` DAG
3. Click "Trigger DAG" to run manually
4. Monitor execution in the Airflow UI






