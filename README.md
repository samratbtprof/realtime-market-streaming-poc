# Real-Time Market Streaming POC

A Python-based proof of concept for collecting live cryptocurrency market trade data from the Kraken WebSocket API and persisting it in TimescaleDB for time-series analysis and visualisation.

This project is intended for **personal learning and technical experimentation** with real-time data streaming, time-series databases, and analytics.

## 1. Project Overview

The application connects to the Kraken WebSocket API, subscribes to live trade updates for selected trading pairs, and stores incoming trade records in a TimescaleDB database.

Grafana dashboard development for Version 1, Phase 2 has been completed.

## 2. Architecture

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

## 3. Technology Stack

- **Python** – market data collection and processing
- **Kraken WebSocket API v2** – live market trade data
- **PostgreSQL 16** – relational database
- **TimescaleDB** – time-series data storage
- **Psycopg 3** – Python database connectivity
- **Docker** – database and supporting services
- **Grafana** – market-data visualisation

## 4. Current Implementation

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

### Milestone 9 — Grafana Market-Data Dashboard

**Status: Completed and verified.**

Configured Grafana to visualise live market trades stored in TimescaleDB.

**Dashboard details**

- Dashboard name: `Kraken Market Data Dashboard`
- Data source: `TimescaleDB` (PostgreSQL)
- Grafana URL: `http://localhost:3000`
- Dashboard time range used during verification: Last 15 minutes
- Automatic refresh interval: 5 seconds

**Six completed dashboard panels**

| No. | Panel | Visualisation |
|---|---|---|
| 1 | Latest Market Price | Stat |
| 2 | Trade Volume Over Time | Time series |
| 3 | Buy vs Sell Volume | Time series |
| 4 | Trade Frequency | Time series |
| 5 | Latest Trades | Table |
| 6 | Data Ingestion Delay | Time series |

**Verification performed**

- Verified Grafana connectivity to TimescaleDB.
- Executed and verified the SQL queries used by all six panels.
- Confirmed BTC/USD and ETH/USD market data are displayed.
- Observed dashboard panels updating as new trades arrived.
- Enabled automatic refresh at 5-second intervals and verified that it works.
- Ran the integrated collector continuously and verified database persistence.
- Stopped the collector using Ctrl+C; the terminal returned to the command prompt.
- Executed a final database query to verify persisted trade records.

**Final database verification — 29 November 2026**

| Symbol | Total stored trades | Latest received timestamp (UTC) |
|---|---:|---|
| BTC/USD | 1,144 | 2026-11-29 06:10:59.820272 |
| ETH/USD | 395 | 2026-11-29 06:10:46.876637 |
| **Total** | **1,539** | |

These counts represent the records present in the table at final verification, including earlier collection sessions.

**Dashboard screenshot**

![Kraken Market Data Dashboard](docs/images/market-data-dashboard.png)

Screenshot file: `docs/images/market-data-dashboard.png`

**Outcome:** Version 1 dashboard implementation and live-data verification completed.

## 5. Project Version Roadmap

The project is being developed in two versions within the same GitHub repository. RabbitMQ integration remains a separate POC.

### Version 1 — Foundation

**Status: Development completed; final Git review, commit, push and release tagging pending.**

- Phase 1 — Kraken WebSocket market-data collection and TimescaleDB persistence.
- Phase 2 — Grafana market-data dashboard with six panels and automatic refresh.

Version 1 delivers the complete initial market-data streaming and visualisation POC.

Planned release tag: `v1.0.0`

### Version 2 — Engineering Improvements

**Status: Planned — not yet implemented.**

- Phase 3 — Asynchronous and batch database operations.
- Phase 4 — Resilience, recovery and data-integrity testing.
- Phase 5 — Throughput benchmarking and performance optimisation.

A separate `VERSION_2_EXECUTION_GUIDE.md` will document Version 2 implementation, commands, decisions and verification results.

Planned release tag: `v2.0.0`

### Separate POC — RabbitMQ Integration

**Status: Planned — independent project.**

Evaluate broker-based market-data ingestion:

Kraken WebSocket → RabbitMQ → Python Consumer → TimescaleDB → Grafana

This work will be maintained in a separate repository with its own `PROJECT_EXECUTION_GUIDE.md`. It is not part of Version 1 or Version 2.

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
