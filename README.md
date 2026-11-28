# Real-Time Market Streaming POC

A Python-based proof of concept for collecting live cryptocurrency market trade data from the Kraken WebSocket API and persisting it in TimescaleDB for time-series analysis and visualisation.

This project is intended for **personal learning and technical experimentation** with real-time data streaming, time-series databases, and analytics.

## Project Overview

The application connects to the Kraken WebSocket API, subscribes to live trade updates for selected trading pairs, and stores incoming trade records in a TimescaleDB database.

Grafana dashboard development is planned for Version 1, Phase 2.

## Architecture

```text
Kraken WebSocket API
        |
        v
Python Market Data Collector
        |
        v
Database Writer (Psycopg)
        |
        v
TimescaleDB (PostgreSQL)
        |
        v
Grafana Dashboard (Version 1 - Phase 2)
```

## Technology Stack

- **Python** – market data collection and processing
- **Kraken WebSocket API v2** – live market trade data
- **PostgreSQL 16** – relational database
- **TimescaleDB** – time-series data storage
- **Psycopg 3** – Python database connectivity
- **Docker** – database and supporting services
- **Grafana** – planned market-data visualisation

## Current Implementation

### Completed — Version 1, Phase 1

- Established connectivity with the Kraken WebSocket API.
- Subscribed to the trade channel for BTC/USD and ETH/USD.
- Implemented continuous market-data collection.
- Added reconnection handling with exponential backoff.
- Created the TimescaleDB hypertable for market trades.
- Implemented database writers using Psycopg.
- Integrated market-data collection with database persistence.
- Verified that live trade records are stored in TimescaleDB.
- Added project execution and technical documentation.

### Planned — Version 1, Phase 2

- Connect Grafana to TimescaleDB.
- Build a market-data dashboard.
- Visualise latest prices, trade volumes, buy/sell activity, and trade frequency.

## Future Roadmap

### Version 2 — Engineering Improvements

- Asynchronous database operations.
- Batch database inserts.
- Database connection recovery.
- Improved duplicate-insertion reporting.
- Resilience, recovery, and data-integrity testing.
- Throughput benchmarking and performance optimisation.

## Prerequisites

- Python 3
- Docker Desktop
- PostgreSQL / TimescaleDB running in Docker
- Access to the public Kraken WebSocket API

## Running the Collector

Activate the project's Python virtual environment and install dependencies:

```powershell
pip install -r requirements.txt
```

Configure the database connection through the project's local `.env` file. Refer to `PROJECT_EXECUTION_GUIDE.md` for the required configuration and setup instructions.

Start the integrated market-data collector from the project root:

```powershell
python -m collectors.market_stream_db
```

The collector connects to Kraken and persists incoming trade records in TimescaleDB.

## Project Documentation

Refer to **[PROJECT_EXECUTION_GUIDE.md](PROJECT_EXECUTION_GUIDE.md)** for detailed setup instructions, implementation steps, commands, verification results, and technical decisions.

## Important Notes

- This is a proof of concept, not a production-ready trading or market-data platform.
- The project uses Kraken's public market-data feed.
- No trading orders or account credentials are involved.
- Database credentials and other secrets must remain in the local `.env` file and must never be committed to Git.

## Repository

[GitHub – realtime-market-streaming-poc](https://github.com/samratbtprof/realtime-market-streaming-poc)
