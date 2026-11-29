# Project Execution Guide — Real-Time Market Streaming POC

## 1. Project Objective

Build a Python-based real-time market-data ingestion pipeline using
Kraken's public WebSocket API.

The project is intended for personal learning and technical
experimentation. No trading account, trading activity, or authenticated
market-data access is required.

### Initial Scope

-   Exchange: Kraken
-   API: Public WebSocket API v2
-   Endpoint: `wss://ws.kraken.com/v2`
-   Instruments: BTC/USD and ETH/USD
-   Initial data feed: Individual trade events
-   Database: TimescaleDB
-   Visualisation: Grafana
-   Programming language: Python

## 2. Architecture

Kraken WebSocket → Python Streaming Collector → TimescaleDB → Grafana

RabbitMQ integration is reserved for a future, separate POC.

## 3. Development Environment

  ---------------------------------------------------------------------------------------------------
  Component                           Configuration
  ----------------------------------- ---------------------------------------------------------------
  OS                                  Windows

  Shell                               PowerShell and CMD

  Container platform                  Docker

  Database                            TimescaleDB (PostgreSQL 16)

  Visualisation                       Grafana

  Language                            Python 3.14.6

  Virtual environment                 `.venv`

  Python package installer            pip 26.1.2

  Version control                     Git

  Git default branch                  `main`

  Remote repository                   https://github.com/samratbtprof/realtime-market-streaming-poc
  ---------------------------------------------------------------------------------------------------

### Python dependencies

Pinned dependencies in `requirements.txt`:

``` text
websockets==17.4
psycopg[binary]==3.3.9
python-dotenv==1.2.4
```

Installed package versions were checked in the project's `.venv`.

## 4. Local Repository

`D:\\SAM_WORK\\SAM_WS_Win\\Data\\Timeseries\\realtime-market-streaming-poc`

Git default branch: `main`

Remote:

``` text
origin https://github.com/samratbtprof/realtime-market-streaming-poc.git
```

The repository is public. Do not commit `.env`, passwords, credentials,
or generated runtime logs.

## 5. Project Structure

``` text
realtime-market-streaming-poc/
├── collectors/
│   ├── connection_test.py
│   ├── market_stream.py
│   └── market_stream_db.py
├── database/
│   ├── db_writer.py
│   ├── db_writer_reusable.py
│   ├── schema.sql
│   ├── test_connection.py
│   ├── test_db_writer.py
│   ├── test_db_writer_reusable.py
│   └── test_insert_trade.py
├── docs/
├── grafana/
│   └── dashboards/
├── .env                  # local only; ignored by Git
├── .gitignore
├── docker-compose.yml
├── requirements.txt
└── PROJECT_EXECUTION_GUIDE.md
```

The exact local folder contents should be checked with `git status`
before staging. Generated logs such as `streamout.txt` and
`streamout_db.txt` are excluded by `.gitignore`.

## 6. Completed Work

### Milestone 1 — Repository Setup

**Status: Completed.**

-   Created a separate project directory.
-   Initialised a new Git repository.
-   Set the default branch to `main`.
-   Created the initial project folder structure.
-   Created `.gitignore`.
-   Configured the GitHub remote repository:
    `https://github.com/samratbtprof/realtime-market-streaming-poc.git`
-   Initial commit: `cc5bde8 Initialise real-time market streaming POC`

### Milestone 2 — Docker Infrastructure Reuse

**Status: Completed and verified.**

The existing Docker infrastructure from `realtime-analytics-poc` is
being reused.

-   TimescaleDB container: `timescaledb`
-   Grafana container: `grafana`
-   TimescaleDB host port: `5433`
-   Grafana host port: `3000`
-   Database: `telemetry`
-   Docker Compose project identity: `realtime-analytics-poc`

Existing named volumes verified:

-   `realtime-analytics-poc_tsdb_data`
-   `realtime-analytics-poc_grafana_data`

Both existing containers were started and verified using `docker ps`.

Grafana access was verified at `http://localhost:3000`.

The existing System Telemetry dashboard and its Temperature and CPU
Usage panels are retained. They currently show no data because the old
telemetry simulator is stopped.

**Important:** Do not execute `docker compose down -v`. Do not create a
second Docker infrastructure stack or remove the existing volumes.

### Milestone 3 — Python Environment and Dependencies

**Status: Completed and verified.**

-   Created `.venv` in the new project directory.
-   Activated the virtual environment.
-   Verified Python 3.14.6.
-   Verified virtual environment pip 26.1.2.
-   Installed and verified:
    -   `websockets==17.4`
    -   `psycopg[binary]==3.3.9`
    -   `python-dotenv==1.2.4`
-   Updated `requirements.txt` with the pinned dependencies.

### Milestone 4 — Kraken WebSocket Connectivity and Continuous Collector

**Status: Completed — connectivity and live trade reception
verified.**

-   Connected to the Kraken public WebSocket API v2.
-   Endpoint: `wss://ws.kraken.com/v2`
-   Subscribed to the `trade` channel for BTC/USD and ETH/USD.
-   Received successful subscription acknowledgements.
-   Received initial trade snapshots and live trade updates.
-   Implemented `collectors/market_stream.py` for continuous
    asynchronous trade collection.
-   Parsed and logged symbol, side, price, quantity, timestamp and trade
    ID.
-   Implemented automatic reconnection with exponential backoff (1--30
    seconds). Reconnection behaviour is implemented but has not been
    independently tested.
-   Verified terminal and file output capture.

**Output capture commands**

PowerShell:

``` powershell
python -m collectors.market_stream 2>&1 | Tee-Object -FilePath streamout.txt
```

CMD:

``` cmd
python -m collectors.market_stream 2>&1 | powershell -NoProfile -Command "$input | Tee-Object -FilePath streamout.txt"
```

The module invocation is recommended when running project modules from
the repository root.

### Milestone 5 — TimescaleDB Schema and Python Connectivity

**Status: Completed and verified.**

-   Reused the existing TimescaleDB container and `telemetry` database.
-   Verified TimescaleDB extension version `2.32.1`.
-   Verified PostgreSQL version `16.16`.
-   Configured local database connection settings in `.env`.
-   Added `.env` loading with `python-dotenv`.
-   Verified Python-to-TimescaleDB connectivity using Psycopg.
-   Created `database/schema.sql`.
-   Created `market_trades` with columns:
    -   `time TIMESTAMPTZ NOT NULL`
    -   `symbol TEXT NOT NULL`
    -   `side TEXT NOT NULL`
    -   `price DOUBLE PRECISION NOT NULL`
    -   `qty DOUBLE PRECISION NOT NULL`
    -   `trade_id BIGINT NOT NULL`
    -   `received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
-   Converted `market_trades` into a TimescaleDB hypertable using
    `time`.
-   Created unique index `idx_market_trades_unique` on
    `(time, symbol, trade_id)`.
-   Verified the table, hypertable and indexes in the database.

Schema execution command:

``` powershell
Get-Content database/schema.sql | docker exec -i timescaledb psql -U postgres -d telemetry
```

### Milestone 6 — Database Writers and Insert Tests

**Status: Completed and verified.**

-   Created `database/db_writer.py` with a basic connection and insert
    function.
-   Created `database/db_writer_reusable.py` with a reusable
    `DatabaseWriter` class.
-   The reusable writer manages a persistent connection, commits
    successful inserts, rolls back failed inserts and closes the
    connection.
-   Both writers use `.env` for database settings; credentials are not
    intended to be hardcoded in source files.
-   Tested database connectivity through the writer.
-   Inserted synthetic test trades and verified their presence in
    TimescaleDB.
-   Deleted the synthetic test rows after verification.

The insert statement uses:

``` sql
ON CONFLICT (time, symbol, trade_id) DO NOTHING
```

This prevents duplicate rows for the defined unique key.

### Milestone 7 — Integrated Kraken-to-TimescaleDB Collector

**Status: Completed — live ingestion and persistence verified.**

-   Created `collectors/market_stream_db.py`.
-   Integrated the Kraken public WebSocket trade stream with
    `DatabaseWriter`.
-   Configured subscriptions for BTC/USD and ETH/USD.
-   Added message parsing and database insertion.
-   Added logging for saved trades, database errors and Kraken
    responses.
-   Added reconnect delay handling to the collector.
-   Verified Python syntax compilation.
-   Verified module import.
-   Resolved the direct-script import issue by running the collector as
    a module from the repository root.

**Recommended run command**

``` cmd
python -m collectors.market_stream_db
```

PowerShell output and log capture:

``` powershell
python -m collectors.market_stream_db 2>&1 | Tee-Object -FilePath streamout_db.txt
```

CMD output and log capture:

``` cmd
python -m collectors.market_stream_db 2>&1 | powershell -NoProfile -Command "$input | Tee-Object -FilePath streamout_db.txt"
```

**Database persistence verification**

The following query was executed:

``` sql
SELECT time, symbol, side, price, qty, trade_id, received_at
FROM market_trades
ORDER BY time DESC
LIMIT 20;
```

Actual Kraken trade rows were returned.

A grouped count query confirmed:

  Symbol        Stored trades at verification
  ----------- -------------------------------
  BTC/USD                                  98
  ETH/USD                                  61
  **Total**                           **159**

This confirms that live trades from both subscribed instruments were
persisted to TimescaleDB during the verification run. These counts are
the observed counts at that point in time, not a fixed expected total.

### Milestone 8 — Credential and Repository Hygiene

**Status: Local corrections completed; final Git review and commit
pending.**

-   Confirmed `.env` is ignored by Git.
-   Added `streamout*.txt` to `.gitignore`.
-   Verified Git ignores `.env` and `streamout_db.txt`.
-   Corrected `database/test_connection.py` to call `load_dotenv()`
    before reading `DB_PASSWORD`.
-   Verified the connection test succeeds using the password loaded from
    `.env`.
-   Reviewed `database/test_db_writer.py`,
    `database/test_db_writer_reusable.py` and
    `database/test_insert_trade.py`; no hardcoded credentials were found
    in the reviewed contents.
-   Rotated the PostgreSQL `postgres` password after a concern that a
    previous version may have been exposed.
-   Updated local `.env` with the new password and verified that the
    database connection succeeds.
-   Checked the public GitHub repository and local `origin/main`:
    `database/test_connection.py` is not present in the current remote
    `main` branch or its locally visible commit history. No Git history
    rewrite was performed for this file.

**Security rule:** Never commit `.env`, passwords, API keys or other
secrets. If any credential is exposed in a public repository, rotate it
immediately and investigate the affected commits and files.

### Milestone 9 — Grafana Market-Data Dashboard

**Status: Completed and verified.**

Configured Grafana to visualise live market trades stored in
TimescaleDB.

**Dashboard details**

-   Dashboard name: `Kraken Market Data Dashboard`
-   Data source: `TimescaleDB` (PostgreSQL)
-   Dashboard URL: `http://localhost:3000`
-   Dashboard time range used during verification: Last 15 minutes
-   Automatic refresh interval: 5 seconds

**Six completed dashboard panels**

  No.   Panel                    Visualisation
  ----- ------------------------ ---------------
  1     Latest Market Price      Stat
  2     Trade Volume Over Time   Time series
  3     Buy vs Sell Volume       Time series
  4     Trade Frequency          Time series
  5     Latest Trades            Table
  6     Data Ingestion Delay     Time series

**Verification performed**

-   Verified Grafana connectivity to TimescaleDB.
-   Executed and verified the SQL queries used by all six panels.
-   Confirmed BTC/USD and ETH/USD market data are displayed.
-   Observed dashboard panels updating as new trades arrived.
-   Enabled automatic refresh at 5-second intervals and verified
    automatic panel refresh.
-   Ran the integrated collector and verified live trade persistence in
    TimescaleDB.
-   Stopped the collector using Ctrl+C and confirmed that the terminal
    returned to the command prompt.
-   Executed a final database query to verify persisted trade records.

**Final database verification — 29 November 2026**

  Symbol        Total stored trades Latest received timestamp (UTC)
  ----------- --------------------- ---------------------------------
  BTC/USD                     1,144 2026-11-29 06:10:59.820272
  ETH/USD                       395 2026-11-29 06:10:46.876637
  **Total**               **1,539**

These counts represent the records present in the table at final
verification, including earlier collection sessions.

**Dashboard screenshot**

![Kraken Market Data Dashboard](docs/images/market-data-dashboard.png)

Screenshot file: `docs/images/market-data-dashboard.png`

**Outcome:** Version 1 dashboard implementation and live-data
verification completed.

[ 	]+$. Project Version Roadmap

This repository will maintain two successive versions of the
market-streaming application. RabbitMQ integration remains a separate
POC.

### Version 1 — Foundation

**Status: Implementation completed; final Git review, commit, push and
release tagging pending.**

-   Phase 1: Kraken WebSocket market-data collection and persistence in
    TimescaleDB.
-   Phase 2: Grafana dashboard for market-data visualisation, with six
    panels and automatic 5-second refresh.

**Objective:** Deliver a functional end-to-end market-data collection,
storage and visualisation solution.

**Documentation:** `PROJECT_EXECUTION_GUIDE.md`

**Planned release tag:** `v1.0.0`

### Version 2 — Engineering Improvements

**Status: Planned — not yet implemented.**

-   Phase 3: Asynchronous and batch database operations.
-   Phase 4: Resilience, recovery and data-integrity testing.
-   Phase 5: Throughput benchmarking and performance optimisation.

**Objective:** Improve reliability, scalability and measurable
performance.

**Documentation:** A separate `VERSION_2_EXECUTION_GUIDE.md` will be
created when Version 2 development begins. It will document
implementation, decisions, commands, tests and results.

**Planned release tag:** `v2.0.0`

### Versioning Strategy

-   Maintain both versions in the same Git repository.
-   Use Git tags to identify stable releases (`v1.0.0`, `v2.0.0`).
-   Preserve this Version 1 execution guide as the historical record of
    Version 1.

## 8. Verification and Troubleshooting Log

Record actual commands, results and resolutions as development
progresses.

  -----------------------------------------------------------------------
  Date                    Activity                Result
  ----------------------- ----------------------- -----------------------
  2026-11-28              Repository initialised  Completed

  2026-11-28              Existing Docker volumes Completed
                          verified

  2026-11-28              TimescaleDB and Grafana Completed
                          started

  2026-11-28              Grafana access verified Completed

  2026-11-28              Python virtual          Completed
                          environment and
                          dependencies verified

  2026-11-28              Kraken WebSocket        Completed
                          connection and
                          subscriptions verified

  2026-11-28              Continuous Kraken       Completed
                          collector implemented
                          and live output
                          verified

  2026-11-28              TimescaleDB schema and  Completed
                          hypertable created

  2026-11-28              Python database         Completed
                          connection verified

  2026-11-28              Basic and reusable      Completed
                          database writers tested

  2026-11-28              Integrated              Completed
                          Kraken-to-TimescaleDB
                          collector run

  2026-11-28              BTC/USD and ETH/USD     Completed
                          persistence verified
                          (159 rows at check)

  2026-11-28              `.env` and runtime log  Completed
                          ignore rules verified

  2026-11-28              Database test           Completed
                          connection corrected to
                          load `.env`

  2026-11-28              PostgreSQL password     Completed
                          rotated and connection
                          reverified

  2026-11-29              Grafana TimescaleDB     Completed
                          datasource and six
                          market-data panels
                          verified

  2026-11-29              Dashboard automatic     Completed
                          refresh at 5-second
                          interval verified

  2026-11-29              Live BTC/USD and        Completed
                          ETH/USD dashboard
                          updates observed

  2026-11-29              Final database          Completed
                          persistence verified:
                          BTC/USD 1,144; ETH/USD
                          395 (1,539 total)

  2026-11-29              Collector stopped and   Completed
                          terminal prompt
                          returned

  2026-11-29              Final Git review,       Pending
                          commit, push and
                          Version 1 release
                          tagging
  -----------------------------------------------------------------------

### Troubleshooting — Direct script invocation and imports

Running:

``` cmd
python collectors\market_stream_db.py
```

resulted in:

``` text
ModuleNotFoundError: No module named 'database'
```

The collector imports a sibling project package. Running it as a module
from the project root resolves the import path:

``` cmd
python -m collectors.market_stream_db
```

### Troubleshooting — Environment variable not loaded

The first version of `database/test_connection.py` imported
`load_dotenv` but did not call it. Consequently,
`os.getenv("DB_PASSWORD")` returned no password when the script was run.

Adding:

``` python
load_dotenv()
```

before constructing `DB_CONFIG` resolved the issue. The connection test
subsequently succeeded without a hardcoded password.

## 9. Separate POC — RabbitMQ Integration

RabbitMQ integration is intentionally excluded from both versions of
this repository.

A separate repository and independent POC will evaluate:

Kraken WebSocket → RabbitMQ → Python Consumer → TimescaleDB → Grafana

The separate POC will maintain its own `PROJECT_EXECUTION_GUIDE.md`.

Its objective will be to compare broker-based ingestion against direct
ingestion in terms of throughput, reliability and operational
complexity.

## Final Pre-Commit Checklist

Before committing changes to Git, perform the following checks from the
project root.

### 1. Review Git status

``` powershell
git status --short
```

Confirm that only intended project changes are staged.

### 2. Check for whitespace errors

``` powershell
git diff --cached --check
```

Expected result: No output.

### 3. Review the staged change summary

``` powershell
git diff --cached --stat
```

Review the number of files and lines added or removed.

### 4. Perform a preliminary credential scan

For PowerShell:

``` powershell
git diff --cached | Select-String -Pattern 'password\s*[:=]\s*["'']|api[_-]?key\s*[:=]\s*["'']|secret\s*[:=]\s*["'']|BEGIN (RSA |EC |OPENSSH )?PRIVATE KEY'
```

Investigate any matches before committing. This is a preliminary scan
and does not guarantee detection of every possible secret.

### 5. Verify excluded files

``` powershell
git status --short --untracked-files=all
```

Confirm that environment files, credentials and generated log files are
not included in the staged changes.

### 6. Inspect the complete staged changes

``` powershell
git diff --cached
```

Review the actual content before committing.

### 7. Commit

Once all checks are satisfactory:

``` powershell
git commit -m "Describe the changes in this commit"
```

### 8. Verify the commit

``` powershell
git status
git log -1 --oneline
```

Confirm that the working tree is clean and the intended commit was
created.

### 9. Push to GitHub

``` powershell
git push origin main
```

Verify that the push succeeds and the local branch is synchronised with
the remote.

**Important:** Repeat the relevant checks whenever additional changes
are made after staging. A modification to a file after staging must be
staged again before committing.
