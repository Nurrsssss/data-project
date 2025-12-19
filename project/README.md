# Cryptocurrency Data Pipeline

A real-time cryptocurrency data ingestion and analytics pipeline built with Apache Airflow, Kafka, and SQLite. This project fetches cryptocurrency market data from the WazirX API, processes it through Kafka, and stores it in a SQLite database with daily summary analytics.

## Architecture

The pipeline consists of three main jobs orchestrated by Apache Airflow:

1. **Job 1: Crypto Ingestion** - Fetches real-time cryptocurrency data from WazirX API and publishes to Kafka
2. **Job 2: Data Cleaning & Storage** - Consumes messages from Kafka, cleans the data, and stores it in SQLite
3. **Job 3: Daily Summary** - Generates daily aggregated statistics from the stored data

## Technology Stack

- **Apache Airflow** - Workflow orchestration and scheduling
- **Apache Kafka** - Message streaming and event processing
- **SQLite** - Data storage
- **Python** - Core programming language
- **Pandas** - Data processing and analytics
- **Requests** - HTTP client for API calls

## Project Structure

```
project/
├── airflow/
│   ├── dags/
│   │   ├── job1_crypto_ingestion_dag.py    # DAG for data ingestion
│   │   ├── job2_clean_store_dag.py          # DAG for data cleaning
│   │   └── job3_daily_summary_dag.py        # DAG for daily summaries
│   ├── logs/                                # Airflow execution logs
│   └── airflow.db                           # Airflow metadata database
├── data/
│   └── app.db                               # Application SQLite database
├── src/
│   ├── job1_producer.py                     # WazirX API producer
│   ├── job2_cleaner.py                      # Kafka consumer and data cleaner
│   ├── job3_analytics.py                    # Daily summary generator
│   └── db_utils.py                          # Database utilities
├── requirements.txt                         # Python dependencies
└── README.md                                # This file
```

## Prerequisites

- Python 3.8+
- Apache Kafka (running on localhost:9092)
- Apache Airflow 2.x

## Installation

1. **Clone the repository** (if applicable) or navigate to the project directory

2. **Create a virtual environment**:
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # On Windows: .venv\Scripts\activate
   ```

3. **Install dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

4. **Set up Apache Kafka**:
   - Ensure Kafka is running on `localhost:9092`
   - Create the topic `raw_crypto_rates` if it doesn't exist:
     ```bash
     kafka-topics.sh --create --topic raw_crypto_rates --bootstrap-server localhost:9092
     ```

5. **Initialize Airflow**:
   ```bash
   cd airflow
   airflow db init
   airflow users create \
       --username admin \
       --firstname Admin \
       --lastname User \
       --role Admin \
       --email admin@example.com \
       --password admin
   ```

## Configuration

### Kafka Configuration

The Kafka bootstrap servers are configured in:
- `src/job1_producer.py` - Producer configuration
- `src/job2_cleaner.py` - Consumer configuration

Default: `localhost:9092`

### Database Configuration

The SQLite database path is configured in `src/db_utils.py`:
- Default: `data/app.db`

### Airflow Configuration

Update the DAG files with your project path:
- `PROJECT_PATH` - Absolute path to the project directory
- `PYTHON_BIN` - Path to Python executable in virtual environment

## Usage

### Starting Airflow

1. **Start Airflow Scheduler** (in a separate terminal):
   ```bash
   cd airflow
   airflow scheduler
   ```

2. **Start Airflow Webserver** (in another terminal):
   ```bash
   cd airflow
   airflow webserver
   ```

3. **Access Airflow UI**:
   Open your browser and navigate to `http://localhost:8080`
   - Username: `admin`
   - Password: (check `airflow/standalone_admin_password.txt` or use the password you set during initialization)

### Running Jobs

#### Job 1: Crypto Ingestion (Manual Trigger)
- **DAG ID**: `job1_crypto_ingestion`
- **Schedule**: Manual trigger only
- **Description**: Fetches cryptocurrency data from WazirX API every 60 seconds and publishes to Kafka topic `raw_crypto_rates`
- **To run**: Trigger manually from Airflow UI

#### Job 2: Data Cleaning & Storage (Hourly)
- **DAG ID**: `job2_clean_store`
- **Schedule**: `@hourly` (runs every hour)
- **Description**: Consumes up to 1000 messages from Kafka, cleans the data, and stores it in the `events` table
- **Runs automatically**: Every hour

#### Job 3: Daily Summary (Daily)
- **DAG ID**: `job3_daily_summary`
- **Schedule**: `@daily` (runs once per day at midnight)
- **Description**: Computes daily aggregated statistics (min, max, avg price, total volume) for each cryptocurrency pair and stores in `daily_summary` table
- **Runs automatically**: Daily at 00:00 UTC

### Running Jobs Manually (Without Airflow)

You can also run the jobs directly:

```bash
# Job 1: Producer (runs continuously)
python src/job1_producer.py

# Job 2: Consumer and cleaner (runs once)
python src/job2_cleaner.py

# Job 3: Daily summary (runs once)
python src/job3_analytics.py
```

## Data Schema

### Events Table
Stores raw cryptocurrency market data:
- `id` - Primary key
- `pair` - Trading pair (e.g., "btcusdt")
- `base_currency` - Base currency (e.g., "btc")
- `quote_currency` - Quote currency (e.g., "usdt")
- `last_price` - Last traded price
- `high` - 24h high price
- `low` - 24h low price
- `volume` - 24h trading volume
- `fetched_at` - Timestamp when data was fetched

### Daily Summary Table
Stores daily aggregated statistics:
- `id` - Primary key
- `pair` - Trading pair
- `base_currency` - Base currency
- `quote_currency` - Quote currency
- `min_price` - Minimum price for the day
- `max_price` - Maximum price for the day
- `avg_price` - Average price for the day
- `total_volume` - Total volume for the day
- `record_count` - Number of records aggregated
- `summary_date` - Date of the summary

## API Source

This project uses the **WazirX API**:
- Endpoint: `https://api.wazirx.com/api/v2/tickers`
- Returns real-time ticker data for all trading pairs
- No authentication required

## Monitoring

- **Airflow Logs**: Check `airflow/logs/` for task execution logs
- **Database**: Query SQLite database at `data/app.db` to inspect stored data
- **Kafka**: Monitor Kafka topics and consumer groups using Kafka tools

## Troubleshooting

### Kafka Connection Issues
- Ensure Kafka is running: `kafka-broker-api-versions.sh --bootstrap-server localhost:9092`
- Check if the topic exists: `kafka-topics.sh --list --bootstrap-server localhost:9092`

### Airflow DAG Not Appearing
- Check DAG files are in `airflow/dags/` directory
- Verify Python syntax: `python -m py_compile airflow/dags/*.py`
- Check Airflow logs for parsing errors

### Database Issues
- Ensure `data/` directory exists
- Check file permissions for `data/app.db`

## License

This project is provided as-is for educational and development purposes.

## Contributing

Feel free to submit issues or pull requests for improvements.

