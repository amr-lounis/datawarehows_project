"""ETL: raw CSV files -> star schema in DuckDB -> cube_data.csv"""
import time
from pathlib import Path

import duckdb

# -----------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
RAW_CSV_GLOB = (BASE_DIR / 'Weather Data' / '*' / '*.csv').as_posix()
DATE_DIM_CSV = (BASE_DIR / 'Staging_Area' / 'Dim_Date_1850-2050.csv').as_posix()
DB_PATH = BASE_DIR / 'weather.duckdb'
CUBE_PATH = BASE_DIR.parent / 'dash' / 'data' / 'cube_data.csv'  # input of the dashboard

# measurements kept in the fact table (TAVG is derived separately)
MEASURES = ['PRCP', 'TMAX', 'TMIN', 'SNWD', 'PGTM', 'SNOW', 'WDFG', 'WSFG',
            'WT01', 'WT02', 'WT03', 'WT05', 'WT07', 'WT08', 'WT09', 'WT16', 'WT18']


def sql_str(value):
    return "'" + value.replace("'", "''") + "'"


def checked_value(column):
    """Value of a measurement, or NULL when it failed a NOAA quality check.

    <column>_ATTRIBUTES is "measurement flag,quality flag,source flag";
    a non-empty quality flag means the value is not reliable.
    CAST fails loudly if a raw value is not a number.
    """
    return (f"CASE WHEN COALESCE(split_part({column}_ATTRIBUTES, ',', 2), '') = '' "
            f"THEN CAST({column} AS DOUBLE) END")


# ----------------------------------------------------------------------------- extract
def extract(con):
    # union_by_name: the files do not all have the same columns
    con.execute(f"""
        CREATE TEMP TABLE raw AS
        SELECT * FROM read_csv({sql_str(RAW_CSV_GLOB)}, header = true, union_by_name = true)
    """)


# ----------------------------------------------------------------------------- schema
def create_schema(con):
    con.execute("""
        CREATE TABLE station_dim (
            STATION_ID  VARCHAR PRIMARY KEY,
            CITY        VARCHAR,
            COUNTRY     VARCHAR,
            COUNTRY_ISO VARCHAR,
            CODEN       INTEGER,
            LATITUDE    DOUBLE,
            LONGITUDE   DOUBLE,
            ELEVATION   DOUBLE
        )
    """)
    # quote must be explicit: auto-detection misses it (holiday names contain
    # commas and only appear far down in the file)
    con.execute(f"""
        CREATE TABLE date_dim AS
        SELECT * FROM read_csv({sql_str(DATE_DIM_CSV)}, header = true, quote = '"', sample_size = -1)
    """)
    con.execute('ALTER TABLE date_dim ADD PRIMARY KEY (Date_ID)')

    measure_columns = ',\n            '.join(f'{m} DOUBLE' for m in ['TAVG'] + MEASURES)
    con.execute(f"""
        CREATE TABLE weather_fact (
            STATION_ID VARCHAR REFERENCES station_dim (STATION_ID),
            Date_ID    BIGINT REFERENCES date_dim (Date_ID),
            {measure_columns},
            PRIMARY KEY (STATION_ID, Date_ID)
        )
    """)


# ----------------------------------------------------------------------------- transform + load
def load_stations(con):
    # an unknown country code gives a NULL country and is reported
    con.execute("""
        INSERT INTO station_dim
        WITH stations AS (
            SELECT DISTINCT ON (STATION)
                   STATION, NAME, LATITUDE, LONGITUDE, ELEVATION,
                   trim(split_part(NAME, ',', 2)) AS CODE
            FROM raw
            ORDER BY STATION, DATE
        ),
        countries (CODE, COUNTRY, COUNTRY_ISO, CODEN) AS (
            VALUES ('AG', 'Algeria', 'DZA', 12),
                   ('TS', 'Tunisia', 'TUN', 788),
                   ('MO', 'Morocco', 'MAR', 504),
                   ('SP', 'Morocco', 'MAR', 504)
        )
        SELECT STATION, split_part(NAME, ',', 1), COUNTRY, COUNTRY_ISO, CODEN,
               LATITUDE, LONGITUDE, ELEVATION
        FROM stations LEFT JOIN countries USING (CODE)
    """)
    unknown = con.execute('SELECT STATION_ID FROM station_dim WHERE COUNTRY IS NULL').fetchall()
    if unknown:
        raise ValueError(f'unknown country code for stations: {[row[0] for row in unknown]}')


def load_weather(con):
    # Missing values stay NULL: AVG() ignores them, so nothing is invented.
    cleaned = ',\n                   '.join(f'{checked_value(m)} AS {m}' for m in MEASURES)
    measures = ', '.join(MEASURES)
    con.execute(f"""
        INSERT INTO weather_fact (STATION_ID, Date_ID, TAVG, {measures})
        WITH cleaned AS (
            SELECT STATION, DATE,
                   {checked_value('TAVG')} AS TAVG,
                   {cleaned}
            FROM raw
        )
        SELECT STATION,
               CAST(strftime(DATE, '%Y%m%d') AS BIGINT),
               round(COALESCE(TAVG, (TMAX + TMIN) / 2), 1),
               {measures}
        FROM cleaned
    """)


# ----------------------------------------------------------------------------- cube
def create_multidimensional_cube(con):
    CUBE_PATH.parent.mkdir(parents=True, exist_ok=True)
    # N_xxx = number of observations behind each average, so that the dashboard
    # can aggregate further without computing an average of averages
    con.execute(f"""
        COPY (
            SELECT s.*, d.Year, d.Season,
                   round(avg(w.PRCP), 2) AS AVG_PRCP,
                   round(avg(w.TAVG), 2) AS AVG_TAVG,
                   round(avg(w.TMAX), 2) AS AVG_TMAX,
                   round(avg(w.TMIN), 2) AS AVG_TMIN,
                   count(w.PRCP) AS N_PRCP,
                   count(w.TAVG) AS N_TAVG,
                   count(w.TMAX) AS N_TMAX,
                   count(w.TMIN) AS N_TMIN
            FROM weather_fact w
            JOIN station_dim s USING (STATION_ID)
            JOIN date_dim d USING (Date_ID)
            GROUP BY ALL
            ORDER BY s.STATION_ID, d.Year, d.Season
        ) TO {sql_str(CUBE_PATH.as_posix())} (HEADER)
    """)


# ----------------------------------------------------------------------------- main
def main():
    start = time.perf_counter()
    DB_PATH.unlink(missing_ok=True)  # full rebuild on every run

    with duckdb.connect(str(DB_PATH)) as con:
        for step in (extract, create_schema, load_stations, load_weather, create_multidimensional_cube):
            step_start = time.perf_counter()
            step(con)
            print(f'{step.__name__:<30} {time.perf_counter() - step_start:6.1f} s')

        for table in ('station_dim', 'date_dim', 'weather_fact'):
            rows = con.execute(f'SELECT count(*) FROM {table}').fetchone()[0]
            print(f'{table:<30} {rows:>9} rows')

    print(f'total {time.perf_counter() - start:.1f} s')


if __name__ == '__main__':
    main()
