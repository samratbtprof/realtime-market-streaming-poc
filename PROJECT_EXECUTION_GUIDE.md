# Project Execution Guide — Real-Time Market Streaming POC

## 1. Project Objective

Build a Python-based real-time market-data ingestion pipeline using Kraken's public WebSocket API.

The project is intended for personal learning and technical experimentation. No trading account, trading activity, or authenticated market-data access is required.

### Initial Scope

- Exchange: Kraken
- API: Public WebSocket API v2
- Endpoint: `wss://ws.kraken.com/v2`
- Instruments: BTC/USD and ETH/USD
- Initial data feed: Individual trade events
- Database: TimescaleDB
- Visualisation: Grafana
- Programming language: Python

## 2. Architecture

Kraken WebSocket → Python Streaming Collector → TimescaleDB → Grafana

RabbitMQ integration is reserved for a future, separate POC.

## 3. Development Environment

| Component | Configuration |
|---|---|
| OS | Windows |
| Shell | PowerShell |
| Container platform | Docker |
| Database | TimescaleDB (PostgreSQL 16) |
| Visualisation | Grafana |
| Language | Python |
| Version control | Git |
| Remote repository | To be configured |

## 4. Local Repository

`D:\SAM_WORK\SAM_WS_Win\Data\Timeseries\realtime-market-streaming-poc`

Git default branch: `main`

## 5. Project Structure

```text
realtime-market-streaming-poc/
├── collectors/
├── database/
├── docs/
├── grafana/
│   └── dashboards/
├── .gitignore
├── docker-compose.yml
└── PROJECT_EXECUTION_GUIDE.md
```

## 6. Completed Work

### Milestone 1 — Repository Setup

- Created a separate project directory.
- Initialised a new Git repository.
- Renamed the default branch to `main`.
- Created the initial project folder structure.
- Created `.gitignore`.

### Milestone 2 — Docker Infrastructure Reuse

The existing Docker infrastructure from `realtime-analytics-poc` is being reused.

- TimescaleDB container: `timescaledb`
- Grafana container: `grafana`
- TimescaleDB host port: `5433`
- Grafana host port: `3000`
- Database: `telemetry`
- Docker Compose project identity: `realtime-analytics-poc`

Existing named volumes verified:

- `realtime-analytics-poc_tsdb_data`
- `realtime-analytics-poc_grafana_data`

Both existing containers were successfully started and verified using `docker ps`.

Grafana access was verified at `http://localhost:3000`.

The existing System Telemetry dashboard and its Temperature and CPU Usage panels are retained. They currently show no data because the old telemetry simulator is stopped.

**Important:** Do not execute `docker compose down -v`. Do not create a second Docker infrastructure stack.

### Milestone 3 — Python Environment

- Created `.venv` in the new project directory.
- Successfully activated the virtual environment in PowerShell.
- Python 3.14.6 verified.
- Virtual environment pip 26.1.2 verified.
- Installed websockets==17.4.
- Dependency installation verified inside .venv
- requirements.txt created with pinned dependency.

Python version and installed dependencies: Pending verification.

### Milestone 4 — Kraken WebSocket Connectivity
- 
### Milestone 4 — Kraken WebSocket Connectivity and Continuous Collector

**Status: Completed — connectivity and live trade reception verified.**

- Connected to the Kraken public WebSocket API v2.
- Successfully subscribed to the `trade` channel for BTC/USD and ETH/USD.
- Received successful subscription acknowledgements.
- Received initial trade snapshots.
- Implemented `collectors/market_stream.py` for continuous asynchronous trade collection.
- Verified live trade update messages in `streamout.txt`.
- Parsed and logged trade fields: symbol, side, price, quantity, timestamp and trade ID.
- Implemented automatic reconnection with exponential backoff (1–30 seconds). Reconnection behaviour is implemented but not yet independently tested.
- Verified terminal and file output capture.

**Output capture commands**

PowerShell:
```powershell
python collectors/market_stream.py 2>&1 | Tee-Object -FilePath streamout.txt
```

CMD:
```cmd
python collectors\market_stream.py 2>&1 | powershell -NoProfile -Command "$input | Tee-Object -FilePath streamout.txt"
```

**Not yet completed**
- TimescaleDB connection from Python.
- Database table and hypertable creation.
- Persisting incoming market trades.
- Grafana market-data dashboard.


## 7. Planned Work

1. Verify Python version.
2. Install the WebSocket client dependency.
3. Establish a connection to Kraken's public WebSocket API.
4. Subscribe to BTC/USD and ETH/USD trade events.
5. Inspect and validate incoming messages.
6. Implement the Python streaming collector.
7. Design the TimescaleDB market-trades schema.
8. Persist incoming trade events.
9. Configure Grafana for market-data visualisation.
10. Test ingestion continuity, throughput and latency.
11. Commit meaningful milestones and publish the project to GitHub.

## 8. Verification and Troubleshooting Log

Record actual commands, results and resolutions as development progresses.

| Date | Activity | Result |
|---|---|---|
| 2026-11-28 | Repository initialised | Completed |
| 2026-11-28 | Existing Docker volumes verified | Completed |
| 2026-11-28 | TimescaleDB and Grafana started | Completed |
| 2026-11-28 | Grafana access verified | Completed |
| 2026-11-28 | Python virtual environment activated | Completed |

## 9. Future Enhancement — RabbitMQ

A separate POC is planned to compare direct market-data ingestion with broker-based ingestion:

Kraken WebSocket → RabbitMQ → Python Consumer → TimescaleDB → Grafana

This is outside the scope of the current project.
