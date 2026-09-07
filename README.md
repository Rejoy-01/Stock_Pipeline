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





| Types | Unit | Gross Weight (GW) | Gross Volume (GV) | Volumetric Weight (VW) | W/M | Chargeable Weight |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Sea FCL** | SI | Total Weight in KG | `(L/100) * (B/100) * (H/100) * QTY` in CBM | | | |
| | US | Total Weight in lb | `(L * B * H * QTY) / 1728` in CBF | | | |
| **Sea LCL** | SI | Total Weight in KG | `(L/100) * (B/100) * (H/100) * QTY` in CBM | | `GW/1000 > GV ? GW/1000 : GV` | |
| | US | Total Weight in lb | `(L * B * H * QTY) / 1728` in CBF | | `GW/62.42 > GV ? GW/62.42 : GV` | |
| **Air** | SI | Total Weight in KG | `(L/100) * (B/100) * (H/100) * QTY` in CBM | `CBM * 1000 / 6` | | `GW > VW ? GW : VW` |
| | US | Total Weight in lb | `(L * B * H * QTY) / 1728` in CBF | `CBF * 10.41` | | `GW > VW ? GW : VW` |


