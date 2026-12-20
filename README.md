# Airflow ETL Pipeline for Historical Weather Data

[![Python](https://img.shields.io/badge/Python-3.9--3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.9.2-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![pandas](https://img.shields.io/badge/pandas-2.2.2-150458?logo=pandas&logoColor=white)](https://pandas.pydata.org/)
[![SQLite](https://img.shields.io/badge/SQLite-database-003B57?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![Kaggle dataset](https://img.shields.io/badge/Kaggle-Weather%20History-20BEFF?logo=kaggle&logoColor=white)](https://www.kaggle.com/datasets/muthuj7/weather-dataset)
[![Tests](https://img.shields.io/badge/tests-pytest-0A9EDC?logo=pytest&logoColor=white)](scripts/tests)

An automated ETL pipeline, orchestrated with Apache Airflow, that downloads historical weather data from Kaggle, cleans and aggregates it, validates the results, and loads them into a SQLite database.

Built as a group project for the *Introduction to Data Engineering* course.

![Successful DAG run in the Airflow UI](screenshots/successfull_run_screenshot.jpg)

## Contents

- [Architecture](#architecture)
- [Pipeline steps](#pipeline-steps)
- [Output](#output)
- [Getting started](#getting-started)
- [Tests](#tests)
- [Project structure](#project-structure)
- [Team](#team)

## Architecture

The `weather_history_etl` DAG runs daily and consists of nine tasks:

```mermaid
flowchart LR
    E[Extract] --> T[Transform]
    T --> VD[Validate_daily]
    T --> VM[Validate_monthly]
    T --> DO[Detect_outliers]
    VD --> J[Join_validation]
    VM --> J
    DO --> J
    J --> C[Create_tables]
    C --> LD[Load_daily_data]
    C --> LM[Load_monthly_data]
```

File paths are passed between tasks with **XCom**. The validation tasks run in parallel, and `Join_validation` uses the `ALL_SUCCESS` **trigger rule**, so nothing is loaded unless every check passes.

## Pipeline steps

| Step | What it does |
| --- | --- |
| **Extract** | Authenticates with the Kaggle API, downloads the dataset, and unzips `weatherHistory.csv` into `data/raw` |
| **Transform** | Normalizes dates, removes duplicates and rows with invalid pressure, and builds daily and monthly averages plus the most frequent precipitation type per month |
| **Validate** | Checks required columns, missing values, and value ranges in both datasets |
| **Detect outliers** | Flags outliers in the daily data using the interquartile range (IQR) and saves them to a separate CSV |
| **Load** | Creates the SQLite tables if needed and appends the daily and monthly data |

## Output

The pipeline writes two tables to `database/weather.db`:

| Table | Columns |
| --- | --- |
| `daily_weather` | `id`, `formatted_date`, `avg_temperature_c`, `avg_humidity`, `avg_wind_speed_kmh` |
| `monthly_weather` | `id`, `month`, `avg_temperature_c`, `avg_wind_speed_kmh`, `avg_humidity`, `avg_visibility_km`, `avg_pressure_millibars`, `mode_precip_type` |

<details>
<summary>Screenshots of the loaded tables</summary>

**Daily**

![Daily weather table](screenshots/daily_weather_screenshot.jpg)

**Monthly**

![Monthly weather table](screenshots/monthly_weather_screenshot.jpg)

</details>

## Getting started

### Prerequisites

- Linux, with Python 3.9–3.12
- A Kaggle account and [API token](https://www.kaggle.com/docs/api), saved as `~/.kaggle/kaggle.json`

### Installation

Clone the repository into your Airflow DAGs folder and install the dependencies in a virtual environment:

```bash
mkdir -p ~/airflow/dags && cd ~/airflow/dags
git clone https://github.com/Sairanyx/airflow-weather-pipeline.git
cd airflow-weather-pipeline

python -m venv ~/airflow/venv
source ~/airflow/venv/bin/activate
pip install -r requirements.txt
```

### Configuration

Two paths are currently hardcoded and must be changed to match your machine:

| File | Variable | Set it to |
| --- | --- | --- |
| `scripts/transform.py` | `output_folder` | The absolute path of `data/downloads` |
| `scripts/load.py` | `DB_PATH` | The absolute path of `database/weather.db` |

### Running the pipeline

```bash
airflow standalone
```

Open <http://localhost:8080>, then enable and trigger the `weather_history_etl` DAG.

> **Note:** Each run appends to the database. Delete `database/weather.db` before running again to avoid duplicate rows.

## Tests

The unit tests cover transformation, feature engineering, and validation. Run them from the repository root, after setting the paths above:

```bash
pip install pytest
python -m pytest scripts/tests
```

## Project structure

```
airflow-weather-pipeline
├── dags/
│   └── etl_weather_dags.py      # DAG definition and task wiring
├── data/                        # Downloaded and generated CSV files
├── database/                    # SQLite database (created at runtime)
├── diagram/                     # Text diagram of the ETL flow
├── reports_pdf/                 # Project report
├── screenshots/                 # Airflow UI and database screenshots
├── scripts/
│   ├── cleaning/                # Date, missing value, pressure and duplicate steps
│   ├── exploratory/             # Initial data exploration
│   ├── feature_engineering/     # Daily, monthly, precipitation and wind features
│   ├── tests/                   # pytest unit tests
│   ├── extract.py
│   ├── transform.py
│   ├── validate.py
│   └── load.py
└── requirements.txt
```

## Team

| Member | GitHub | Contributions |
| --- | --- | --- |
| **Eduard Rednic** | [@Sairanyx](https://github.com/Sairanyx) | Repository and environment setup, Extract step (Kaggle API, ZIP handling, XCom), validation logic, README |
| **Zoi Theofilakou** | [@zoitheofilakou-ctrl](https://github.com/zoitheofilakou-ctrl) | Transform step (cleaning, aggregation, feature engineering), daily and monthly metrics, early validation logic |
| **Iuliia Radionova** | [@IuliiaRadionova](https://github.com/IuliiaRadionova) | Database creation and Load step, Airflow DAG with dependencies and trigger rules, XCom integration, DAG verification |
