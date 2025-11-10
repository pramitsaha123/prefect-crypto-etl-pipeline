#prefect_demo.py
from prefect import flow, task, get_run_logger
import pandas as pd
import requests
import sqlite3
from datetime import datetime

# -----------------------
# Prefect Tasks
# -----------------------

@task(retries=3, retry_delay_seconds=5)
def extract_data():
    """Extract latest crypto prices from CoinGecko API."""
    logger = get_run_logger()
    url = "https://api.coingecko.com/api/v3/coins/markets"
    params = {"vs_currency": "usd", "ids": "bitcoin,ethereum,solana,cardano"}
    logger.info("Fetching data from CoinGecko API...")
    
    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()
    logger.info(f"Fetched {len(data)} records successfully.")
    return data


@task
def transform_data(raw_data):
    """Clean and transform JSON into a pandas DataFrame."""
    logger = get_run_logger()
    df = pd.DataFrame(raw_data)[["id", "symbol", "current_price", "market_cap", "price_change_percentage_24h"]]
    df["timestamp"] = datetime.now()
    df.rename(columns={
        "id": "crypto_name",
        "symbol": "symbol",
        "current_price": "price_usd",
        "market_cap": "market_cap_usd",
        "price_change_percentage_24h": "change_24h"
    }, inplace=True)
    
    logger.info(f"Transformed DataFrame with shape: {df.shape}")
    return df


@task
def load_to_csv(df):
    """Save the data to a CSV file."""
    filename = "crypto_prices.csv"
    df.to_csv(filename, index=False, mode="a", header=False)
    get_run_logger().info(f"Data appended to {filename}")
    return filename


@task
def load_to_db(df):
    """Load the data into a local SQLite database."""
    conn = sqlite3.connect("crypto_data.db")
    df.to_sql("crypto_prices", conn, if_exists="append", index=False)
    conn.close()
    get_run_logger().info("Data loaded into SQLite database (crypto_data.db)")


@task
def generate_report(df):
    """Generate a summary report."""
    logger = get_run_logger()
    summary = df.groupby("crypto_name")["price_usd"].agg(["mean", "min", "max"]).round(2)
    summary_filename = "crypto_report.csv"
    summary.to_csv(summary_filename)
    logger.info(f"Summary report generated: {summary_filename}")
    return summary


# -----------------------
# Prefect Flow
# -----------------------

@flow(name="Crypto Price ETL Pipeline")
def crypto_etl_pipeline():
    """Full ETL pipeline flow."""
    raw_data = extract_data()
    clean_df = transform_data(raw_data)
    load_to_csv(clean_df)
    load_to_db(clean_df)
    report = generate_report(clean_df)
    print("\n=== Crypto Summary ===\n", report)


# -----------------------
# Run the pipeline
# -----------------------
if __name__ == "__main__":
    crypto_etl_pipeline()
