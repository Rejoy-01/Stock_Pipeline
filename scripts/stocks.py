import os
import sys
import logging
from datetime import datetime, timedelta
import requests
import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class StockDataPipeline:
    def __init__(self):
        self.api_key = os.getenv("ALPHA_VANTAGE_KEY") 
        if not self.api_key:
            raise ValueError("ALPHA_VANTAGE_KEY environment variable is required")
        
        self.db_config = {
            'host': 'postgres',  
            'port': '5432',
            'database': os.getenv('POSTGRES_DB', 'stocks'),
            'user': os.getenv('POSTGRES_USER', 'airflow'),
            'password': os.getenv('POSTGRES_PASSWORD', 'airflow')
        }
        
        self.symbols = ['IBM']  
    
    def get_db_connection(self):
        """Create database connection with error handling"""
        try:
            connection = psycopg2.connect(**self.db_config)
            return connection
        except psycopg2.Error as e:
            logger.error(f"Database connection failed: {e}")
            raise
    
    def fetch_stock_data(self, symbol: str, days: int = 30):
        """Fetch stock data from Alpha Vantage API"""
        url = (
            f"https://www.alphavantage.co/query?function=TIME_SERIES_DAILY"
            f"&symbol={symbol}&apikey={self.api_key}&outputsize=compact"
        )
        
        try:
            logger.info(f"Fetching data for {symbol}")
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            data = response.json()
            
            # Check for API errors
            if "Error Message" in data:
                logger.error(f"API Error for {symbol}: {data['Error Message']}")
                return None
            
            if "Note" in data:
                logger.warning(f"API Rate limit warning for {symbol}: {data['Note']}")
                return None
            
            # Check if API returned expected data
            if "Time Series (Daily)" not in data:
                logger.error(f"Unexpected response format for {symbol}: {data}")
                return None
            
            # Collect the last `days` daily records
            time_series = data["Time Series (Daily)"]
            cutoff_date = datetime.utcnow().date() - timedelta(days=days)
            
            records = []
            for date_str in sorted(time_series.keys(), reverse=True):
                current_date = datetime.strptime(date_str, "%Y-%m-%d").date()
                if current_date < cutoff_date:
                    break
                daily_info = time_series[date_str]
                records.append({
                    "symbol": symbol,
                    "date": date_str,
                    "open_price": float(daily_info.get("1. open", 0)),
                    "high_price": float(daily_info.get("2. high", 0)),
                    "low_price": float(daily_info.get("3. low", 0)),
                    "close_price": float(daily_info.get("4. close", 0)),
                    "volume": int(daily_info.get("5. volume", 0))
                })
            
            logger.info(f"Fetched {len(records)} daily records for {symbol}")
            return records
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Request failed for {symbol}: {e}")
            return None
        except Exception as e:
            logger.error(f"Unexpected error fetching data for {symbol}: {e}")
            return None
    
    def store_stock_data(self, records):
        """Store stock data in PostgreSQL database"""
        if not records:
            logger.warning("No records to store")
            return
        
        connection = None
        try:
            connection = self.get_db_connection()
            cursor = connection.cursor()
            
            # Prepare data for insertion
            for record in records:
                try:
                    cursor.execute("""
                        INSERT INTO stock_data (symbol, date, open_price, high_price, low_price, close_price, volume)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (symbol, date) 
                        DO UPDATE SET 
                            open_price = EXCLUDED.open_price,
                            high_price = EXCLUDED.high_price,
                            low_price = EXCLUDED.low_price,
                            close_price = EXCLUDED.close_price,
                            volume = EXCLUDED.volume,
                            updated_at = CURRENT_TIMESTAMP
                    """, (
                        record['symbol'],
                        record['date'],
                        record['open_price'],
                        record['high_price'],
                        record['low_price'],
                        record['close_price'],
                        record['volume']
                    ))
                    
                except psycopg2.Error as e:
                    logger.error(f"Database error for record {record}: {e}")
                    continue
            
            connection.commit()
            logger.info(f"Successfully stored {len(records)} records in database")
            
        except Exception as e:
            logger.error(f"Database operation failed: {e}")
            if connection:
                connection.rollback()
            raise
        finally:
            if connection:
                connection.close()
    
    def run_pipeline(self, symbols=None, days=30):
        """Run the complete stock data pipeline"""
        if symbols is None:
            symbols = self.symbols
        
        logger.info(f"Starting stock data pipeline for symbols: {symbols}")
        
        total_records = 0
        successful_symbols = 0
        
        for symbol in symbols:
            try:
                # Fetch data
                records = self.fetch_stock_data(symbol, days)
                
                if records:
                    # Store data
                    self.store_stock_data(records)
                    total_records += len(records)
                    successful_symbols += 1
                    logger.info(f"Successfully processed {symbol}")
                else:
                    logger.warning(f"No data retrieved for {symbol}")
                    
            except Exception as e:
                logger.error(f"Failed to process {symbol}: {e}")
                continue
        
        logger.info(f"Pipeline completed. Processed {successful_symbols}/{len(symbols)} symbols with {total_records} total records")
        return {
            'successful_symbols': successful_symbols,
            'total_symbols': len(symbols),
            'total_records': total_records
        }

def main():
    """Main function to run the pipeline"""
    try:
        pipeline = StockDataPipeline()
        result = pipeline.run_pipeline()
        logger.info(f"Pipeline execution result: {result}")
        return result
    except Exception as e:
        logger.error(f"Pipeline execution failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
