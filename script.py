from sqlite3 import Date
import requests
import os 
import csv
from dotenv import load_dotenv
from datetime import datetime
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import pandas as pd

load_dotenv() 

API_KEY = os.getenv("POLYGON_API_KEY")

# Snowflake connection parameters
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")  # Extracted from your URL
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")  # Default warehouse
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE")   # Database for stock data
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA")         # Schema
SNOWFLAKE_TABLE = os.getenv("SNOWFLAKE_TABLE")         # Table name


def create_snowflake_connection():
    """
    Create and return a Snowflake connection.
    """
    try:
        conn = snowflake.connector.connect(
            user=SNOWFLAKE_USER,
            password=SNOWFLAKE_PASSWORD,
            account=SNOWFLAKE_ACCOUNT,
            warehouse=SNOWFLAKE_WAREHOUSE,
            database=SNOWFLAKE_DATABASE,
            schema=SNOWFLAKE_SCHEMA
        )
        return conn
    except Exception as e:
        print(f"Error connecting to Snowflake: {str(e)}")
        return None 

print(create_snowflake_connection())

def create_table_if_not_exists(conn):
    """
    Create the tickers table if it doesn't exist.
    """
    try:
        cursor = conn.cursor()
        create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {SNOWFLAKE_TABLE} (
            ticker VARCHAR(50),
            name VARCHAR(500),
            market VARCHAR(50),
            locale VARCHAR(10),
            primary_exchange VARCHAR(50),
            type VARCHAR(10),
            active BOOLEAN,
            currency_name VARCHAR(10),
            cik VARCHAR(50),
            composite_figi VARCHAR(50),
            share_class_figi VARCHAR(50),
            last_updated_utc TIMESTAMP,
            inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(), 
            ds DATE
        )
        """
        cursor.execute(create_table_sql)
        print(f"Table {SNOWFLAKE_TABLE} created or already exists")
        cursor.close()
        return True
    except Exception as e:
        print(f"Error creating table: {str(e)}")
        return False

def run_stock_job():
    """
    Fetch stock tickers from Polygon API and save to Snowflake table.
    This function can be called by the scheduler.
    """
    print(f"Starting stock job at {datetime.now()}")
    
    if not API_KEY:
        print("Error: POLYGON_API_KEY not found in environment variables")
        return False
    
    limit = 1000
    url = f"https://api.polygon.io/v3/reference/tickers?market=stocks&active=true&order=asc&limit={limit}&sort=ticker&apiKey={API_KEY}"
    ds = datetime.now().date()

    try:
        response = requests.get(url)
        tickers = [] 
        data = response.json()
        
        print(f"Initial API response received")

        # Check if the response contains an error
        if 'error' in data:
            print(f"API Error: {data['error']}")
            return False

        # Check if 'results' key exists in the initial response
        if 'results' not in data:
            print("No results found in initial response")
            print(f"Response data: {data}")
            return False

        # For each ticker in the results, add it to the tickers list
        for ticker in data["results"]:
            tickers.append(ticker) 

        print(f"Initial batch: {len(tickers)} tickers")

        # Handle pagination
        while 'next_url' in data:
            response = requests.get(data['next_url']+f"&apiKey={API_KEY}")
            data = response.json()
            
            # Check if 'results' key exists before trying to access it
            if 'results' in data:
                for ticker in data['results']:
                    tickers.append(ticker)
            else:
                print("No more results found, stopping pagination")
                break

        print(f"Total tickers fetched: {len(tickers)}")

        if len(tickers) > 0:
            # Connect to Snowflake
            conn = create_snowflake_connection()
            if not conn:
                print("Failed to connect to Snowflake")
                return False
            
            try:
                print(f"Preparing to write data to Snowflake table {SNOWFLAKE_TABLE}...")
                
                # Convert tickers to DataFrame
                df = pd.DataFrame(tickers)
                
                # Ensure all required columns exist with proper data types
                required_columns = {
                    'ticker': str,
                    'name': str,
                    'market': str,
                    'locale': str,
                    'primary_exchange': str,
                    'type': str,
                    'active': bool,
                    'currency_name': str,
                    'cik': str,
                    'composite_figi': str,
                    'share_class_figi': str,
                    'last_updated_utc': str,
                    'ds': date
                }
                
                # Add missing columns with None values
                for col, dtype in required_columns.items():
                    if col not in df.columns:
                        if col == 'ds':
                            df[col] = ds  # Use the date we created earlier
                        else:
                            df[col] = None
                    # Convert data types
                    if dtype == bool and col in df.columns:
                        df[col] = df[col].astype(bool)
                    elif dtype == str and col in df.columns:
                        df[col] = df[col].astype(str)
                
                # Convert last_updated_utc to proper timestamp format
                if 'last_updated_utc' in df.columns:
                    df['last_updated_utc'] = pd.to_datetime(df['last_updated_utc'], errors='coerce')
                
                # Convert ds to proper date format
                if 'ds' in df.columns:
                    df['ds'] = pd.to_datetime(df['ds']).dt.date
                
                print(f"Writing {len(df)} tickers to Snowflake table {SNOWFLAKE_TABLE}...")
                
                # Write DataFrame to Snowflake (auto-create table and overwrite data)
                success, nchunks, nrows, _ = write_pandas(
                    conn, 
                    df, 
                    SNOWFLAKE_TABLE,
                    database=SNOWFLAKE_DATABASE,
                    schema=SNOWFLAKE_SCHEMA,
                    auto_create_table=True,
                    overwrite=True
                )
                
                if success:
                    print(f"Successfully wrote {nrows} tickers to Snowflake table {SNOWFLAKE_TABLE}")
                    print(f"Stock job completed at {datetime.now()}")
                    return True
                else:
                    print("Failed to write data to Snowflake")
                    return False
                    
            except Exception as e:
                print(f"Error writing to Snowflake: {str(e)}")
                return False
            finally:
                conn.close()
                print("Snowflake connection closed")
        else:
            print("No tickers found to write")
            return False
            
    except Exception as e:
        print(f"Error in stock job: {str(e)}")
        return False #

# If script is run directly, execute the job once
if __name__ == "__main__":
    run_stock_job()  

#Without this guard, every time scheduler.py imports run_stock_job, 
#the function would automatically run, which is not what you want for scheduling purposes.
