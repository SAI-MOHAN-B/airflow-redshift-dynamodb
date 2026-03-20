# Airflow Redshift DynamoDB - Spotify KPI Calculations

A comprehensive Apache Airflow data pipeline that orchestrates the calculation and storage of key performance indicators (KPIs) from Spotify streaming data. This project processes streaming data from S3, calculates aggregated metrics at genre and hourly levels, and upserts results into Amazon Redshift for analytics and reporting.

## 📋 Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Features](#features)
- [DAG Structure](#dag-structure)
- [KPIs Calculated](#kpis-calculated)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Data Structure](#data-structure)
- [Error Handling](#error-handling)
- [File Structure](#file-structure)
- [Troubleshooting](#troubleshooting)

## 🎯 Project Overview

This Airflow DAG automates the process of:

1. **Validating** datasets from S3 to ensure data quality and required columns
2. **Calculating genre-level KPIs** including listen counts, popularity metrics, average duration, and most popular tracks
3. **Calculating hourly KPIs** including unique listeners, trending artists, session counts, track diversity, and demographic engagement
4. **Upserting data** to Redshift tables using an efficient merge strategy
5. **Archiving processed files** to maintain data lineage and prevent reprocessing

This pipeline is designed to run on a schedule, processing streaming data and generating actionable insights from music consumption patterns.

## 🏗️ Architecture

### Technology Stack

- **Orchestration**: Apache Airflow 2.x
- **Data Processing**: Python, Pandas
- **Data Storage**: Amazon S3 (source), Amazon Redshift (destination)
- **Database Connectivity**: PostgreSQL hooks for Redshift connections
- **AWS Services**: S3, Redshift

### System Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         AIRFLOW ORCHESTRATION LAYER                          │
│                                                                              │
│  ┌──────────────────────────────────────────────────────────────────────┐  │
│  │                    DAG: song_kpi_calculations                        │  │
│  │                                                                      │  │
│  │   ┌─────────────────┐                                               │  │
│  │   │  validate_task  │  (PythonOperator)                             │  │
│  │   │  • Validate     │  Checks required columns in all datasets      │  │
│  │   │    datasets     │  • Songs (21 columns)                         │  │
│  │   │  • Check S3     │  • Users (5 columns)                          │  │
│  │   │    data quality │  • Streams (3 columns)                        │  │
│  │   └────────┬────────┘                                               │  │
│  │            │                                                         │  │
│  │   ┌────────▼────────┐                                               │  │
│  │   │  branching      │  (BranchPythonOperator)                       │  │
│  │   │  • Read XCom    │  Conditional logic based on validation        │  │
│  │   │    results      │                                               │  │
│  │   │  • Route to     │                                               │  │
│  │   │    next tasks   │                                               │  │
│  │   └────────┬────────┘                                               │  │
│  │            │                                                         │  │
│  │   ┌────────┴─────────────────────────────┐                          │  │
│  │   │                                      │                          │  │
│  │   ▼                                      ▼                          │  │
│  │ ┌──────────────────┐          ┌──────────────────┐                 │  │
│  │ │ calculate_genre  │          │   end_task       │                 │  │
│  │ │ _level_kpis      │          │  (EmptyOperator) │                 │  │
│  │ │ (PythonOperator) │          │                  │                 │  │
│  │ └────────┬─────────┘          └──────────────────┘                 │  │
│  │          │                                                          │  │
│  │   ┌──────▼──────────────┐                                           │  │
│  │   │ calculate_hourly    │  (PythonOperator)                         │  │
│  │   │ _kpis               │  Aggregates data by hour                  │  │
│  │   │ • Unique listeners  │  • Top artists                            │  │
│  │   │ • Diversity index   │  • Session counts                         │  │
│  │   │ • Age groups        │  • Demographics                           │  │
│  │   └──────┬──────────────┘                                           │  │
│  │          │                                                          │  │
│  │   ┌──────▼──────────────┐                                           │  │
│  │   │ move_processed      │  (PythonOperator)                         │  │
│  │   │ _files              │  Archives processed files                 │  │
│  │   │ • Copy to archive   │                                           │  │
│  │   │ • Delete originals  │                                           │  │
│  │   └──────┬──────────────┘                                           │  │
│  │          │                                                          │  │
│  │   ┌──────▼──────────────┐                                           │  │
│  │   │ DAG Completion      │  All tasks successful                     │  │
│  │   │ Triggers on end_dag │                                           │  │
│  │   └─────────────────────┘                                           │  │
│  │                                                                      │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
                                     │
                    ┌────────────────┼────────────────┐
                    │                │                │
                    ▼                ▼                ▼
         ┌──────────────────┐  ┌──────────────┐  ┌──────────────┐
         │   Amazon S3      │  │   Redshift   │  │   Logging    │
         │  (Data Source)   │  │  (Analytics) │  │  (Monitoring)│
         │                  │  │              │  │              │
         │ • songs.csv      │  │ • genre_*    │  │ • Task logs  │
         │ • users.csv      │  │ • hourly_*   │  │ • DAG logs   │
         │ • streams/       │  │ • tmp_*      │  │ • Metrics    │
         │ • archive/       │  │   (staging)  │  │              │
         └──────────────────┘  └──────────────┘  └──────────────┘
```

### Data Flow Diagram

```
INPUT DATA (S3)                    PROCESSING                     OUTPUT (REDSHIFT)
════════════════                   ══════════════                 ═══════════════════

┌──────────────┐                 ┌─────────────────┐              ┌──────────────────┐
│  songs.csv   │                 │   Validate      │ ──Error──►   │  DLQ / Logs      │
│ (Music Meta) │    ┌────────►   │   Datasets      │              │ (Failed records) │
└──────────────┘    │            └────────┬────────┘              └──────────────────┘
                    │                     │ (✓ Passed)
┌──────────────┐    │            ┌────────▼────────┐              ┌──────────────────┐
│  users.csv   │    │            │  Genre-Level    │ ────────►   │ genre_level_kpis │
│ (User Data)  │────┤            │  KPI Calc       │              │ (Read + Analyze) │
└──────────────┘    │            └────────┬────────┘              └──────────────────┘
                    │                     │
┌──────────────┐    │            ┌────────▼────────┐              ┌──────────────────┐
│ streams1.csv │    │            │  Hourly KPI     │ ────────►   │  hourly_kpis     │
│ streams2.csv │ ───┤            │  Calc           │              │ (Real-time dash) │
│ streams3.csv │    │            └────────┬────────┘              └──────────────────┘
│ (Event Data) │    │                     │
└──────────────┘    │            ┌────────▼────────┐              ┌──────────────────┐
                    │            │  Archive Files  │ ────────►   │ archive/ (S3)    │
                    │            │  to S3          │              │ (Historical data)│
                    │            └─────────────────┘              └──────────────────┘
                    │
                    └────────────────────────────────────────────────┘
                              Pandas DataFrames
```

### Component Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        PYTHON AIRFLOW DAG                               │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │                    HELPER FUNCTIONS                              │  │
│  │                                                                  │  │
│  │  • list_s3_files()          - Lists all S3 objects by prefix    │  │
│  │  • read_s3_csv()            - Reads CSV from S3 to DataFrame   │  │
│  │  • validate_datasets()      - Validates data schema            │  │
│  │  • branch_task()            - Conditional logic for branching  │  │
│  │  • upsert_to_redshift()     - Merge strategy for updates       │  │
│  │                                                                  │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │                 KPI CALCULATION FUNCTIONS                        │  │
│  │                                                                  │  │
│  │  Genre-Level KPIs:                                              │  │
│  │  ├─ Merge streams + songs data                                  │  │
│  │  ├─ Group by (listen_date, track_genre)                         │  │
│  │  ├─ Calculate listen_count, popularity_index                   │  │
│  │  ├─ Calculate avg_duration                                      │  │
│  │  └─ Identify most_popular_track_id                              │  │
│  │                                                                  │  │
│  │  Hourly KPIs:                                                   │  │
│  │  ├─ Merge streams + songs + users data                          │  │
│  │  ├─ Extract listen_date and listen_hour                         │  │
│  │  ├─ KPI 1: unique_listeners (COUNT DISTINCT user_id)           │  │
│  │  ├─ KPI 2: top_artist (Artist with MAX listen_count)           │  │
│  │  ├─ KPI 3: avg_sessions_per_user (AVG session count)           │  │
│  │  ├─ KPI 4: diversity_index (unique_tracks / total_streams)      │  │
│  │  └─ KPI 5: most_engaged_age_group (Age group with MAX streams)  │  │
│  │                                                                  │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │             DATA PERSISTENCE & ARCHIVAL                          │  │
│  │                                                                  │  │
│  │  upsert_to_redshift():                                          │  │
│  │  1. Load DataFrame to tmp_<table> in Redshift                   │  │
│  │  2. BEGIN transaction                                           │  │
│  │  3. DELETE matching records from main table                     │  │
│  │  4. INSERT new records from tmp table                           │  │
│  │  5. TRUNCATE tmp table                                          │  │
│  │  6. COMMIT transaction                                          │  │
│  │                                                                  │  │
│  │  move_processed_files():                                        │  │
│  │  1. List all files in streams/ prefix                           │  │
│  │  2. For each file:                                              │  │
│  │     - Copy to archive/ location                                 │  │
│  │     - Delete from original location                             │  │
│  │     - Log file movement                                         │  │
│  │                                                                  │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### Error Handling Flow

```
┌──────────────────┐
│  Task Execution  │
└────────┬─────────┘
         │
         ├─ Error Occurs
         │
    ┌────▼────┐
    │ Logging  │  Detailed error message logged
    └────┬────┘
         │
    ┌────▼──────────────┐
    │  Retry Logic      │  retry=1, retry_delay=1min
    │  Triggered        │
    └────┬──────────────┘
         │
    ┌────┴────────────┬────────────────┐
    │                 │                │
    ▼ (Success)       ▼ (Failure)      ▼ (Failure)
┌────────┐        ┌─────────┐      ┌──────────┐
│ Resume │        │ Retry   │      │ Final    │
│ Next   │        │ Wait    │      │ Failure  │
│ Task   │        │ 1 min   │      │ Logged   │
└────────┘        └──┬──────┘      └──────────┘
                     │
                 ┌───▼─────┐
                 │ Attempt  │
                 │ #2       │
                 └──────────┘
```

### Data Flow - Detailed Processing

```
S3 Stream Files (Multiple)
    │
    ├─ streams1.csv ──┐
    ├─ streams2.csv ──┤─► pd.concat()
    └─ streams3.csv ──┘
         │
         ▼
    Streams DF (All rows combined)
    [user_id, track_id, listen_time]
         │
         ├────────────────────────────────────┐
         │                                    │
    For Genre KPIs:                    For Hourly KPIs:
    │                                   │
    ▼                                   ▼
    Merge with Songs DF             Merge with Songs DF
    [metadata]                      [metadata]
    │                               │
    ▼                               ▼
    Add listen_date                Add listen_date + listen_hour
    │                               │
    ▼                               ▼
    Group by:                       Merge with Users DF
    - listen_date                   - age_group
    - track_genre                   - demographics
    │                               │
    ▼                               ▼
    Calculate 4 KPIs:              Calculate 5 KPIs:
    ├─ listen_count                ├─ unique_listeners
    ├─ popularity_index            ├─ top_artist
    ├─ avg_duration                ├─ avg_sessions
    └─ most_pop_track              ├─ diversity_index
                                    └─ age_group engagement
    │                               │
    ▼                               ▼
    DataFrame shape:                DataFrame shape:
    [date, genre, ...]              [date, hour, ...]
    │                               │
    ▼                               ▼
    ┌──────────────────────────────────────┐
    │  upsert_to_redshift()                │
    │                                      │
    │  1. Create tmp_table in Redshift    │
    │  2. Load data from DataFrame        │
    │  3. Delete existing (date,key)      │
    │  4. Insert new data                 │
    │  5. Cleanup tmp table               │
    └──────────────────────────────────────┘
         │
         ▼
    Redshift Tables Updated:
    - genre_level_kpis
    - hourly_kpis
```

### AWS Infrastructure Integration

```
┌────────────────────────────────────────────────────────────────┐
│                    AWS ENVIRONMENT                             │
│                                                                │
│  ┌──────────────────────────────────────────────────────────┐ │
│  │  Amazon S3                                               │ │
│  │  (Data Lake)                                             │ │
│  │                                                          │ │
│  │  spotify-dev-data002/                                   │ │
│  │  ├── spotify_data/                                       │ │
│  │  │   ├── songs.csv                                       │ │
│  │  │   ├── users.csv                                       │ │
│  │  │   ├── streams/                                        │ │
│  │  │   │   ├── streams1.csv ─────┐                         │ │
│  │  │   │   ├── streams2.csv ─────┤                         │ │
│  │  │   │   ├── streams3.csv ─────┤─► Airflow DAG          │ │
│  │  │   │   └── ...                │                         │ │
│  │  │   └── streams/archive/       │                         │ │
│  │  │       ├── streams1.csv ◄─────┤─ After Processing      │ │
│  │  │       ├── streams2.csv ◄─────┤                         │ │
│  │  │       └── ...                │                         │ │
│  │  │                              └─► Connection           │ │
│  │  └──────────────────────────────────────────────────────┘ │
│  │                          ▲                                 │
│  │                          │ boto3 client                    │
│  │                          │                                 │
│  ├──────────────────────────┼──────────────────────────────┐ │
│  │                          │                              │ │
│  │              ┌───────────▼─────────┐                    │ │
│  │              │  AWS MWAA / Airflow │                    │ │
│  │              │  (Orchestration)    │                    │ │
│  │              └───────────┬─────────┘                    │ │
│  │                          │ PostgreSQL Connection        │ │
│  │                          │                              │ │
│  │  ┌───────────────────────▼──────────────────────────┐  │ │
│  │  │  Amazon Redshift                                 │  │ │
│  │  │  (Data Warehouse)                                │  │ │
│  │  │                                                  │  │ │
│  │  │  reporting_schema:                               │  │ │
│  │  │  ├── genre_level_kpis                            │  │ │
│  │  │  ├── tmp_genre_level_kpis                        │  │ │
│  │  │  ├── hourly_kpis                                 │  │ │
│  │  │  └── tmp_hourly_kpis                             │  │ │
│  │  │                                                  │  │ │
│  │  │  BI Tools / Analytics Access ◄──► Users         │  │ │
│  │  └──────────────────────────────────────────────────┘  │ │
│  │                                                         │ │
│  └──────────────────────────────────────────────────────┘ │
│                                                            │
└────────────────────────────────────────────────────────────┘
```

### Data Flow

```
S3 Input Data
    ↓
Validate Datasets
    ↓
    ├─→ Genre-Level KPIs Calculation
    │   ├─ Group by date & genre
    │   ├─ Aggregate metrics
    │   └─ Upsert to Redshift
    │
    ├─→ Hourly KPIs Calculation
    │   ├─ Group by date & hour
    │   ├─ Merge with demographics
    │   ├─ Calculate 5 KPIs
    │   └─ Upsert to Redshift
    │
    └─→ Archive Processed Files
        ├─ Copy to S3 archive
        ├─ Delete originals
        └─ Log operations
            ↓
        DAG Completion
```

### Processing Timeline

```
Timeline (per DAG run):

validate_task          [████]  ~30 sec (read 3 files, validate schema)
branching              [███]   ~5 sec  (check results, conditional logic)
calculate_genre_kpis   [█████████████]  ~2 min (merge, aggregate, upsert)
calculate_hourly_kpis  [███████████████]  ~2.5 min (merge, KPIs, upsert)
move_files_task        [████]  ~1 min (copy & delete S3 files)
────────────────────────────────────────────────────────────────────
Total Estimated Time:  ~6 minutes for typical dataset

Note: Times vary based on data volume, S3 latency, and Redshift capacity
```

## ✨ Features

- **Data Validation**: Ensures all required columns are present in source datasets before processing
- **Conditional Branching**: Skips KPI calculations if validation fails
- **Multi-level Aggregation**: Calculates metrics at both genre and hourly granularity
- **Efficient Upserts**: Uses temporary tables and merge strategy to handle updates without data conflicts
- **File Archiving**: Automatically moves processed files to archive location to prevent duplicate processing
- **Comprehensive Logging**: Detailed logging throughout the pipeline for debugging and monitoring
- **Retry Logic**: Built-in retry mechanism for resilience (1 retry with 1-minute delay)
- **XCom Communication**: Passes validation results between tasks using Airflow XCom

## 🔄 DAG Structure

### DAG Name: `song_kpi_calculations`

### Tasks and Dependencies

#### 1. **validate_datasets** (PythonOperator)
- **Purpose**: Validates presence of required columns in songs, users, and streams datasets
- **Input**: CSV files from S3
- **Output**: Dictionary with validation results
- **Validation Checks**:
  - Songs dataset: 21 required columns (track metadata, audio features)
  - Users dataset: 5 required columns (user demographics)
  - Streams dataset: 3 required columns (listening events)
- **Dependency**: None (starting task)

#### 2. **branching** (BranchPythonOperator)
- **Purpose**: Conditionally determines workflow path based on validation results
- **Logic**: If all validations pass, proceeds to genre KPI calculation; otherwise continues regardless
- **Dependency**: `validate_datasets`

#### 3. **calculate_genre_level_kpis** (PythonOperator)
- **Purpose**: Aggregates streaming data by genre and date, calculates genre-level metrics
- **Metrics Calculated**:
  - Listen count per genre per date
  - Popularity index (normalized listen count)
  - Average track duration per genre
  - Most popular track per genre
- **Output**: Genre-level KPI dataset upserted to `reporting_schema.genre_level_kpis` table
- **Dependency**: `branching`

#### 4. **calculate_hourly_kpis** (PythonOperator)
- **Purpose**: Aggregates streaming data by date and hour, calculates hourly engagement metrics
- **Metrics Calculated**: 5 distinct KPIs (see KPI details below)
- **Output**: Hourly KPI dataset upserted to `reporting_schema.hourly_kpis` table
- **Dependency**: `calculate_genre_level_kpis`

#### 5. **move_processed_files** (PythonOperator)
- **Purpose**: Archives processed stream files to prevent reprocessing
- **Operation**: Copies processed files from `spotify_data/streams/` to `spotify_data/streams/archive/` and deletes originals
- **Dependency**: `calculate_hourly_kpis`

#### 6. **end_dag** (EmptyOperator)
- **Purpose**: Final terminal task marking successful DAG completion
- **Dependencies**: `move_processed_files`, `end_task` from branching

### Task Dependency Graph

```
validate_task
    ↓
branching ──→ [calculate_genre_kpis, end_task]
    ↓
calculate_genre_kpis
    ↓
calculate_hourly_kpis
    ↓
move_files_task
    ↓
end_task
```

## 📊 KPIs Calculated

### Genre-Level KPIs

| KPI | Description | Dimensions | Formula |
|-----|-------------|-----------|---------|
| **Listen Count** | Total listening events | genre, date | COUNT(*) |
| **Popularity Index** | Relative popularity by genre | genre, date | listen_count / total_listens |
| **Average Duration** | Mean track duration | genre, date | AVG(duration_seconds) |
| **Most Popular Track** | Top track ID by streams | genre, date | track_id with MAX(streams) |

### Hourly KPIs

| KPI | Description | Calculation |
|-----|-------------|------------|
| **Hourly Unique Listeners** | Number of distinct users listening in each hour | COUNT(DISTINCT user_id) |
| **Top Listened Artist** | Most streamed artist per hour | Artist with MAX(listen_count) |
| **Listening Sessions per User** | Average session count per user per hour | AVG(session_count) grouped by hour |
| **Track Diversity Index** | Variety of tracks played (0-1 scale) | unique_tracks / total_streams |
| **Most Engaged Age Group** | Age demographic with highest engagement | age_group with MAX(stream_count) |

### Age Groups

Sessions are categorized into the following age groups:
- 18-25
- 26-35
- 36-45
- 46-55
- 56-65
- 65+

## 📦 Prerequisites

### System Requirements

- Python 3.8+
- Apache Airflow 2.0+
- AWS Account with S3 and Redshift access

### AWS Resources Required

1. **S3 Bucket**: `spotify-dev-data002`
2. **Redshift Cluster**: With database and required tables
3. **IAM Permissions**: 
   - S3: ListBucket, GetObject, PutObject, DeleteObject
   - Redshift: Connect and query permissions

### Required Database Tables in Redshift

```sql
-- Genre-level KPIs table
CREATE TABLE reporting_schema.genre_level_kpis (
    listen_date DATE,
    track_genre VARCHAR(255),
    listen_count INTEGER,
    popularity_index DECIMAL(10,4),
    average_duration DECIMAL(10,2),
    most_popular_track_id VARCHAR(255),
    PRIMARY KEY (listen_date, track_genre)
);

-- Temporary table for genre KPIs
CREATE TABLE reporting_schema.tmp_genre_level_kpis (
    listen_date DATE,
    track_genre VARCHAR(255),
    listen_count INTEGER,
    popularity_index DECIMAL(10,4),
    average_duration DECIMAL(10,2),
    most_popular_track_id VARCHAR(255)
);

-- Hourly KPIs table
CREATE TABLE reporting_schema.hourly_kpis (
    listen_date DATE,
    listen_hour INTEGER,
    unique_listeners INTEGER,
    top_artist VARCHAR(255),
    avg_sessions_per_user DECIMAL(10,2),
    diversity_index DECIMAL(10,4),
    most_engaged_age_group VARCHAR(10),
    PRIMARY KEY (listen_date, listen_hour)
);

-- Temporary table for hourly KPIs
CREATE TABLE reporting_schema.tmp_hourly_kpis (
    listen_date DATE,
    listen_hour INTEGER,
    unique_listeners INTEGER,
    top_artist VARCHAR(255),
    avg_sessions_per_user DECIMAL(10,2),
    diversity_index DECIMAL(10,4),
    most_engaged_age_group VARCHAR(10)
);
```

## 🚀 Installation

### 1. Clone the Repository

```bash
cd /Users/saimohanb/Desktop/airflow-redshift-dynamodb
```

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Deploy to Airflow

Copy the DAG file to your Airflow DAGs directory:

```bash
cp airflow-dag/dag-song-kpi-calculations.py $AIRFLOW_HOME/dags/
```

Or use AWS MWAA deployment:

```bash
aws s3 cp airflow-dag/dag-song-kpi-calculations.py s3://aws-mwaa-dags-dev/dags/
```

## ⚙️ Configuration

### S3 Configuration

The DAG uses the following S3 structure:

```
s3://spotify-dev-data002/
├── spotify_data/
│   ├── songs.csv              # Track and audio feature metadata
│   ├── users.csv              # User demographic information
│   ├── streams/               # Daily/hourly streaming data
│   │   ├── streams1.csv
│   │   ├── streams2.csv
│   │   └── ...
│   └── streams/archive/       # Archive of processed streams
```

### Redshift Connection

Set up an Airflow connection named `redshift_default`:

**In Airflow UI:**
- Connection ID: `redshift_default`
- Connection Type: `Postgres`
- Host: Your Redshift endpoint
- Database: Your database name
- Schema: `reporting_schema`
- Login: Your Redshift username
- Password: Your Redshift password
- Port: 5439

**Or using Airflow CLI:**

```bash
airflow connections add redshift_default \
  --conn-type postgres \
  --conn-host <redshift-endpoint> \
  --conn-login <username> \
  --conn-password <password> \
  --conn-port 5439 \
  --conn-extra '{"database":"<db_name>"}'
```

### DAG Configuration

Edit the configuration variables in [dag-song-kpi-calculations.py](airflow-dag/dag-song-kpi-calculations.py):

```python
bucket_name = 'spotify-dev-data002'              # S3 bucket name
songs_file_path = 'spotify_data/songs.csv'       # Path to songs data
users_file_path = 'spotify_data/users.csv'       # Path to users data
streams_prefix = 'spotify_data/streams/'         # Prefix for stream files
archive_prefix = 'spotify_data/streams/archive/' # Archive location
```

### Default DAG Arguments

```python
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}
```

Modify these parameters based on your requirements:
- **retries**: Number of times to retry failed tasks
- **retry_delay**: Wait time between retries
- **email_on_failure**: Send email notifications on failure
- **start_date**: Initial DAG run date

## 📝 Usage

### Trigger DAG Manually

**Using Airflow CLI:**

```bash
airflow dags trigger song_kpi_calculations
```

**Using Airflow UI:**
1. Navigate to http://localhost:8080/
2. Find `song_kpi_calculations` DAG
3. Click "Trigger DAG" button

### Monitor DAG Execution

**Using Airflow CLI:**

```bash
# View DAG status
airflow dags list-runs -d song_kpi_calculations

# View task logs
airflow tasks logs song_kpi_calculations <task_id> <run_id>

# Example: View logs for validate_datasets task
airflow tasks logs song_kpi_calculations validate_datasets 2024-03-20T00:00:00+00:00
```

**Using Airflow UI:**
1. Navigate to Airflow UI
2. Click on `song_kpi_calculations` DAG
3. View DAG runs in the Runs tab
4. Click on a run to see task instances
5. Click on a task to view execution details and logs

### Schedule the DAG

To run automatically on a schedule, add to DAG initialization:

```python
with DAG(
    'song_kpi_calculations',
    default_args=default_args,
    schedule_interval='0 2 * * *',  # Run daily at 2 AM
    catchup=False
) as dag:
    ...
```

## 📂 Data Structure

### Input Data Files

#### Songs Dataset (songs.csv)

```
Columns: id, track_id, artists, album_name, track_name, popularity,
         duration_ms, explicit, danceability, energy, key, loudness,
         mode, speechiness, acousticness, instrumentalness, liveness,
         valence, tempo, time_signature, track_genre
```

#### Users Dataset (users.csv)

```
Columns: user_id, user_name, user_age, user_country, created_at
```

#### Streams Dataset (streams*.csv)

```
Columns: user_id, track_id, listen_time
```

### Output Data Structure

#### Redshift - genre_level_kpis Table

```
listen_date DATE
track_genre VARCHAR
listen_count INTEGER
popularity_index DECIMAL
average_duration DECIMAL
most_popular_track_id VARCHAR
```

#### Redshift - hourly_kpis Table

```
listen_date DATE
listen_hour INTEGER
unique_listeners INTEGER
top_artist VARCHAR
avg_sessions_per_user DECIMAL
diversity_index DECIMAL
most_engaged_age_group VARCHAR
```

## 🛡️ Error Handling

### Validation Failures

If dataset validation fails:
- The DAG logs detailed error messages specifying which columns are missing
- KPI calculations are skipped, but the DAG continues to completion
- Check S3 bucket structure and file contents

### Redshift Connection Errors

Common issues and solutions:

| Error | Cause | Solution |
|-------|-------|----------|
| Connection refused | Redshift endpoint unreachable | Verify security groups allow traffic |
| Authentication failed | Invalid credentials | Check Airflow connection configuration |
| Table not found | Missing staging tables | Execute table creation SQL |
| Timeout | Large data volume | Increase Airflow task timeout |

### Data Quality Issues

**Null values in merge operations**: May cause data loss during merge. Ensure upstream data quality.

**Duplicate records**: Upsert logic uses `listen_date` and `listen_hour` as keys. Duplicates are handled automatically.

## 📁 File Structure

```
airflow-redshift-dynamodb/
├── README.md                           # This file
├── requirements.txt                    # Python dependencies
├── airflow-dag/
│   └── dag-song-kpi-calculations.py   # Main Airflow DAG definition
├── data/
│   ├── songs.csv                       # Sample songs data
│   ├── users.csv                       # Sample users data
│   ├── streams1.csv                    # Sample streaming data
│   ├── streams2.csv
│   ├── streams3.csv
│   ├── test.csv/                       # Test data output
│   │   ├── _SUCCESS
│   │   ├── part-00000-*.csv
│   │   ├── part-00001-*.csv
│   │   ├── part-00002-*.csv
│   │   └── part-00003-*.csv
│   └── test.csv
├── pyspark_local.ipynb                 # PySpark testing notebook
├── pyspark_hourly_kpi's.ipynb          # Hourly KPI calculation notebook
└── local_dev.ipynb                     # Local development notebook
```

## 🔧 Troubleshooting

### DAG Not Appearing in Airflow

**Problem**: DAG doesn't show in Airflow UI after deployment

**Solutions**:
```bash
# Check syntax errors
python /path/to/dag-song-kpi-calculations.py

# Verify DAG file location
ls $AIRFLOW_HOME/dags/dag-song-kpi-calculations.py

# Reload DAG cache
airflow dags list

# Check Airflow logs
tail -f $AIRFLOW_HOME/logs/dag_processor_manager/
```

### Task Execution Hangs

**Problem**: Tasks get stuck in "running" state

**Solutions**:
- Check logs: `airflow tasks logs song_kpi_calculations <task_id> <run_id>`
- Verify S3 connectivity and credentials
- Check Redshift connection health
- Increase task timeout if processing large datasets
- Review Airflow executor logs

### Incomplete KPI Calculations

**Problem**: Missing data in Redshift tables

**Possible Causes**:
- Validation failed silently (check logs)
- S3 files missing or incorrect format
- Data merges resulted in empty DataFrames
- Redshift table schema mismatch

**Debugging**:
1. Check validation task logs
2. Verify S3 file contents
3. Review merge operations in task logs
4. Validate Redshift table structure

### Memory Issues with Large Datasets

**Problem**: Out of memory errors during data processing

**Solutions**:
- Process files in batches instead of all at once
- Use Spark for distributed processing (modify DAG)
- Increase Airflow worker memory allocation
- Filter data before merge operations

## 📞 Support & Contributions

For issues, questions, or contributions:
1. Check existing documentation
2. Review task logs for detailed error messages
3. Verify AWS credentials and permissions
4. Check S3 bucket structure and Redshift connectivity

## 📄 License

[Add your license here]

## 📞 Contact

**Project Owner**: Airflow Data Engineering Team

---

**Last Updated**: March 2024  
**Version**: 1.0  
**Airflow Version**: 2.0+  
**Python Version**: 3.8+
