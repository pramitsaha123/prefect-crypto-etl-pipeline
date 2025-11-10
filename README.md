# Crypto Price ETL Pipeline

This project implements an automated ETL (Extract, Transform, Load) pipeline using Prefect to fetch and process cryptocurrency price data from the CoinGecko API.

## Features

- Fetches real-time price data for Bitcoin, Ethereum, Solana, and Cardano
- Implements error handling and automatic retries for API calls
- Stores data in both CSV and SQLite database formats
- Generates summary reports with price statistics
- Built with Prefect for reliable workflow orchestration

## Requirements

- Python 3.x
- Dependencies:
  - prefect==2.20.8
  - pandas==2.2.3
  - requests==2.32.3

## Installation

1. Clone this repository
2. Install the required dependencies:
   ```bash
   pip install -r requirements.txt
   ```

## Project Structure

- `prefect_demo.py` - Main ETL pipeline implementation
- `requirements.txt` - Project dependencies
- `prefect.yaml` - Prefect configuration file
- `crypto_prices.csv` - Output file containing raw price data
- `crypto_report.csv` - Generated summary report
- `crypto_data.db` - SQLite database storing the price data

## Pipeline Components

### Tasks

1. `extract_data()`: Fetches cryptocurrency data from CoinGecko API
2. `transform_data()`: Cleans and structures the raw JSON data
3. `load_to_csv()`: Saves data to CSV file
4. `load_to_db()`: Stores data in SQLite database
5. `generate_report()`: Creates summary statistics report

### Flow

The main flow `crypto_etl_pipeline()` orchestrates the entire ETL process by:
1. Extracting data from CoinGecko
2. Transforming the data into a structured format
3. Loading data into both CSV and SQLite storage
4. Generating a summary report

## Usage

Run the pipeline:
```bash
python prefect_demo.py
```

## Data Output

The pipeline generates three main outputs:
1. `crypto_prices.csv`: Contains raw price data with timestamps
2. `crypto_report.csv`: Summary statistics including mean, min, and max prices
3. `crypto_data.db`: SQLite database with historical price data

## Error Handling

- API calls include 3 retry attempts with 5-second delays
- Comprehensive logging throughout the pipeline
- Database transaction management for data integrity

## Logging

The pipeline uses Prefect's built-in logging system to track:
- API call status
- Data transformation details
- Storage operations
- Summary report generation

## License

[Add your chosen license here]