# North Africa Weather Data Warehouse

> Data warehouse and dashboard for weather data from Algeria, Morocco and Tunisia (1920–2022)

![Dashboard](readme/Dash.png)

## Introduction

The quality and content of some kinds of data change over time: health data, demographic data, consumer data or, here, climate data. To use such data it has to be collected, processed, stored and delivered as information that supports decisions, for example in agriculture, emergency planning or climate change research.

This project builds a climate data warehouse from raw CSV files and explores it through an interactive dashboard. It covers a full BI cycle:

1. **Extract**: merge the files in `etl/Weather Data/`
2. **Transform**: clean the data and build the station and date dimensions
3. **Load**: load a star schema into a DuckDB database
4. **Cube**: aggregate into `dash/data/cube_data.csv` (station × year × season)
5. **Visualise**: Dash + Plotly dashboard

## Data

The dataset comes from the **National Centers for Environmental Information (NCEI, NOAA)**: daily observations from 109 stations, about 1.29 million station-days.

Studying the source files is the first step of the design. What stands out:

- The data is spread over many CSV files.
- The files do not share the same columns: some have many more attributes than others (for example, the `WT**` weather type columns exist only in some files).
- Many values are missing (`PRCP`, `TAVG`, `TMAX`, `TMIN`).
- The station `NAME` column holds two things: the city name and the country code.

## Warehouse Model (Star Schema)

```mermaid
erDiagram
    station_dim ||--o{ weather_fact : STATION_ID
    date_dim    ||--o{ weather_fact : Date_ID

    station_dim {
        varchar STATION_ID PK
        varchar CITY
        varchar COUNTRY
        varchar COUNTRY_ISO
        integer CODEN
        double  LATITUDE
        double  LONGITUDE
        double  ELEVATION
    }
    weather_fact {
        varchar STATION_ID PK, FK
        bigint  Date_ID PK, FK
        double  PRCP
        double  TAVG
        double  TMAX
        double  TMIN
        double  SNWD
        double  PGTM
        double  SNOW
        double  WDFG
        double  WSFG
        double  WT01_to_WT18
    }
    date_dim {
        bigint  Date_ID PK
        date    Date
        bigint  Year
        bigint  Quarter
        bigint  Month_Number
        varchar Season
    }
```

| Table | Type | Description |
|---|---|---|
| `weather_fact` | Fact | The measures: the recorded weather conditions. Its primary key is the combination of the two dimension keys |
| `station_dim` | Dimension (geography) | The station where the facts were recorded: position, city and country |
| `date_dim` | Dimension (time) | Time attributes; the most used are season, quarter, month and year. It also holds day, week and holiday attributes |

- **Grain:** one row per station per day.
- **Measures:** `PRCP`, `TAVG`, `TMAX`, `TMIN`, `SNWD`, `PGTM`, `SNOW`, `WDFG`, `WSFG`.
- **`WT01`…`WT18`:** weather type indicators (`1` or empty), kept with the measures.

## ETL (`etl/main_etl.py`)

| Function | Role |
|---|---|
| `extract()` | Read all CSV files into a temporary table, matching columns by name |
| `create_schema()` | Create the three tables with primary and foreign keys; `date_dim` comes from `etl/Staging_Area/Dim_Date_1850-2050.csv` |
| `load_stations()` | One row per station; split `NAME` into city and country code (`AG` → Algeria/DZA, `MO` and `SP` → Morocco/MAR, `TS` → Tunisia/TUN) |
| `load_weather()` | Clean and load the fact table |
| `create_multidimensional_cube()` | Aggregate by station, year and season, and save `dash/data/cube_data.csv` |

The database `etl/weather.duckdb` is rebuilt from scratch on every run.

### Cleaning rules

- A value that failed a NOAA quality check (non-empty quality flag in `*_ATTRIBUTES`) becomes `NULL`.
- Missing values stay `NULL`; they are not replaced by `0` or by a mean.
- A missing `TAVG` is computed as `(TMAX + TMIN) / 2` when both exist.

### Data cube

Querying the fact table for every chart is expensive, so the data is pre-aggregated into a cube that the dashboard reads.

```text
STATION_ID, CITY, COUNTRY, COUNTRY_ISO, CODEN, LATITUDE, LONGITUDE, ELEVATION,
Year, Season, AVG_PRCP, AVG_TAVG, AVG_TMAX, AVG_TMIN, N_PRCP, N_TAVG, N_TMAX, N_TMIN
```

An `AVG_*` cell is empty when there is no observation. `N_*` is the number of observations behind the average; the dashboard uses it as a weight, so country, station and city values are true means over the observations.

`AVG_TAVG` can be slightly above `AVG_TMAX` in a few rows, because the two are not always measured on the same days.

## Dashboard (`dash/main_dash.py`)

- **Measures:** precipitation, average, maximum and minimum temperature
- **Filters:** country, city, season, range of years
- **Summary:** mean value, number of stations and observations, years covered
- **Charts:** map by country, map by station, yearly trend by country, top 20 cities
- **Data tables:** values by station, and yearly means by country

The yearly trend hides years with fewer than 30 observations. Read long-term changes with care: the set of reporting stations changes over time.

## Getting Started

Requires Python 3.11 (tested). Run the commands from the project root.

```bash
python -m venv .venv
.venv\Scripts\activate        # Linux/macOS: source .venv/bin/activate
pip install -r etl/requirements.txt -r dash/requirements.txt
```

Build the warehouse and the cube:

```bash
python etl/main_etl.py
```

Start the dashboard, then open `http://127.0.0.1:8050`:

```bash
python dash/main_dash.py
```

The dashboard reads the committed cube, so it also runs without the ETL step. The maps load country outlines from the Plotly CDN and need an internet connection.

## Windows Executable

```bash
dash\build.bat
```

The script creates its own environment (`dash/.venv-build`) and produces `dash/dist/dash.exe`, a single file of about 19 MB that runs without Python. Double-click it: the dashboard opens in the browser, and closing the console window stops it.

- The cube is packed inside the `.exe`. To use newer data without rebuilding, put it in a `data/cube_data.csv` folder next to the `.exe`.
- To stay small, the dashboard uses only Dash and Plotly (no pandas or NumPy), and `dash/dash.spec` leaves out files that are never used. If you add a feature such as `DataTable` or math in Markdown, remove the matching exclusion there.

### Release on GitHub

`.github/workflows/release.yml` builds and tests the executable on GitHub Actions. Pushing a version tag publishes a release with `dash.exe` attached:

```bash
git tag v1.0.0
git push origin v1.0.0
```

The **Run workflow** button in the Actions tab builds without publishing; the executable is then available as an artifact of the run.

## Project Structure

```text
datawarehows_project/
├── etl/                             # Source data and warehouse
│   ├── main_etl.py                  # ETL, warehouse and cube creation
│   ├── requirements.txt
│   ├── Weather Data/                # Raw data: Algeria/, Morocco/, Tunisia/
│   ├── Staging_Area/
│   │   └── Dim_Date_1850-2050.csv   # Ready-made date dimension
│   └── weather.duckdb               # Data warehouse (generated, not committed)
├── dash/                            # Dashboard
│   ├── main_dash.py
│   ├── assets/style.css
│   ├── data/cube_data.csv           # Data cube (ETL output, dashboard input)
│   ├── requirements.txt
│   ├── build.bat                    # Builds dist/dash.exe
│   └── dash.spec                    # PyInstaller settings
└── readme/Dash.png
```

## Conclusion

Building a data warehouse takes several steps: extracting and cleaning the data, which largely determines the quality of the final decisions; designing the star schema and loading the warehouse; and finally presenting the processed data as maps and charts that give the user new information and knowledge to improve those decisions.

## Academic Context

Data Warehouse course project, 2021/2022.

- **University:** Benyoucef Benkhedda University, Algiers 1
- **Faculty:** Faculty of Sciences, Department of Mathematics and Computer Science
- **Speciality:** Intelligent Information Systems Engineering
- **Professor:** Dr. Drias

| Project stage (original version) | Contributors |
|---|---|
| Star schema design | KESRI Ahlem, BEKHOUCHE Racha, LOUNIS Amar, MEDJBER Hamza |
| Extraction and transformation | LOUNIS Amar, MEDJBER Hamza, BEKHOUCHE Racha |
| Database class | LOUNIS Amar |
| Warehouse creation, loading, cube and dashboard | LOUNIS Amar, KESRI Ahlem |
| Report | KESRI Ahlem, BEKHOUCHE Racha, LOUNIS Amar, MEDJBER Hamza |

The original version used Python 3.10, MySQL Server 5.7, PyMySQL, Pandas, NumPy, Dash and Plotly 5.8.2. It was later moved to DuckDB.
