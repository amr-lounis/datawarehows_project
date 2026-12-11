"""Interactive dashboard over data/cube_data.csv (produced by etl/main_etl.py).

Only dash and plotly are used (no pandas / numpy) to keep the .exe small.
"""
import csv
import sys
import threading
import webbrowser
from collections import defaultdict
from pathlib import Path

import plotly.graph_objects as go
from dash import Dash, Input, Output, State, dcc, html

FROZEN = getattr(sys, 'frozen', False)  # True inside the .exe
# files packed in the .exe are unpacked to sys._MEIPASS
BUNDLE_DIR = Path(sys._MEIPASS) if FROZEN else Path(__file__).resolve().parent


def find_cube():
    """A data/cube_data.csv placed next to the .exe replaces the packed one."""
    if FROZEN:
        external = Path(sys.executable).parent / 'data' / 'cube_data.csv'
        if external.exists():
            return external
    return BUNDLE_DIR / 'data' / 'cube_data.csv'


def load_cube(path):
    integers = ['Year', 'N_PRCP', 'N_TAVG', 'N_TMAX', 'N_TMIN']
    floats = ['LATITUDE', 'LONGITUDE', 'AVG_PRCP', 'AVG_TAVG', 'AVG_TMAX', 'AVG_TMIN']
    with open(path, encoding='utf-8-sig', newline='') as file:
        rows = list(csv.DictReader(file))
    for row in rows:
        for column in integers:
            row[column] = int(row[column])
        for column in floats:
            row[column] = float(row[column]) if row[column] else None
    return rows


data = load_cube(find_cube())

METRICS = {  # code: (label, unit)
    'PRCP': ('Precipitation', 'mm/day'),
    'TAVG': ('Average temperature', '°C'),
    'TMAX': ('Maximum temperature', '°C'),
    'TMIN': ('Minimum temperature', '°C'),
}
COUNTRIES = {'DZA': 'Algeria', 'MAR': 'Morocco', 'TUN': 'Tunisia'}
# a country keeps its colour whatever the filters
COUNTRY_COLORS = {'Algeria': '#257de0', 'Morocco': '#f47230', 'Tunisia': '#00b894'}
SEQUENTIAL = ['#84b9f3', '#519ced', '#257de0', '#1757ac', '#0e3d7e']  # one hue, light -> dark
SEASONS = ['Winter', 'Spring', 'Summer', 'Fall']
ALL_CITIES = sorted({row['CITY'] for row in data})
FIRST_YEAR = min(row['Year'] for row in data)
LAST_YEAR = max(row['Year'] for row in data)
TOP_CITIES = 20
MIN_YEAR_OBSERVATIONS = 30  # fewer observations do not describe a year


# --------------------------------------------------------------------------- data
def select_data(countries, cities, seasons, years):
    """Apply the filters; an empty filter selects everything."""
    wanted = [(column, set(values)) for column, values in
              (('COUNTRY_ISO', countries), ('CITY', cities), ('Season', seasons)) if values]
    first, last = years
    return [row for row in data
            if first <= row['Year'] <= last
            and all(row[column] in values for column, values in wanted)]


def weighted_mean(rows, keys, metric):
    """Mean over all observations of each group (not a mean of cube averages).

    Returns one dict per group, sorted by the keys: the keys, 'value' (the mean)
    and 'n' (number of observations).
    """
    average, count = f'AVG_{metric}', f'N_{metric}'
    totals = defaultdict(lambda: [0.0, 0])
    for row in rows:
        if row[count] > 0:
            group = totals[tuple(row[key] for key in keys)]
            group[0] += row[average] * row[count]
            group[1] += row[count]
    return [dict(zip(keys, group), value=total / n, n=n)
            for group, (total, n) in sorted(totals.items())]


# --------------------------------------------------------------------------- figures
def style(fig, height):
    fig.update_layout(
        template='plotly_white',
        height=height,
        margin={'l': 8, 'r': 8, 't': 8, 'b': 8},
        font={'family': 'system-ui, -apple-system, "Segoe UI", sans-serif',
              'color': '#666666', 'size': 12},
        paper_bgcolor='#ffffff',
        plot_bgcolor='#ffffff',
    )
    return fig


def style_map(fig, unit):
    fig.update_geos(scope='africa', lonaxis_range=[-18, 13], lataxis_range=[18.5, 38],
                    showland=True, landcolor='#f4f4f4',
                    showcountries=True, countrycolor='#c2c2c2',
                    coastlinecolor='#c2c2c2', showframe=False)
    fig.update_layout(coloraxis={'colorscale': SEQUENTIAL,
                                 'colorbar': {'title': {'text': unit}, 'thickness': 10, 'len': 0.8}})
    return style(fig, 380)


def empty_figure(height):
    fig = go.Figure()
    fig.add_annotation(text='No data for this selection', showarrow=False,
                       xref='paper', yref='paper', x=0.5, y=0.5)
    fig.update_xaxes(visible=False)
    fig.update_yaxes(visible=False)
    return style(fig, height)


def country_map(df, metric, unit):
    values = weighted_mean(df, ['COUNTRY_ISO', 'COUNTRY'], metric)
    if not values:
        return empty_figure(380)
    fig = go.Figure(go.Choropleth(
        locations=[v['COUNTRY_ISO'] for v in values],
        z=[v['value'] for v in values],
        text=[v['COUNTRY'] for v in values],
        coloraxis='coloraxis',
        hovertemplate=f'<b>%{{text}}</b><br>{unit}=%{{z:.2f}}<extra></extra>'))
    return style_map(fig, unit)


def station_map(df, metric, unit):
    stations = weighted_mean(df, ['STATION_ID', 'CITY', 'LATITUDE', 'LONGITUDE'], metric)
    if not stations:
        return empty_figure(380)
    fig = go.Figure(go.Scattergeo(
        lat=[s['LATITUDE'] for s in stations],
        lon=[s['LONGITUDE'] for s in stations],
        text=[s['CITY'] for s in stations],
        mode='markers',
        marker={'size': 9, 'line': {'width': 1, 'color': '#ffffff'},
                'color': [s['value'] for s in stations], 'coloraxis': 'coloraxis'},
        hovertemplate=f'<b>%{{text}}</b><br>{unit}=%{{marker.color:.2f}}<extra></extra>'))
    return style_map(fig, unit)


def yearly_values(df, metric):
    """{year: {country: mean}}; years with too little data stay empty."""
    values = {}
    for v in weighted_mean(df, ['Year', 'COUNTRY'], metric):
        if v['n'] >= MIN_YEAR_OBSERVATIONS:
            values.setdefault(v['Year'], {})[v['COUNTRY']] = v['value']
    if not values:
        return {}
    return {year: values.get(year, {}) for year in range(min(values), max(values) + 1)}


def countries_in(yearly):
    return [c for c in COUNTRY_COLORS if any(c in means for means in yearly.values())]


def trend_chart(yearly, unit):
    if not yearly:
        return empty_figure(320)
    fig = go.Figure()
    for country in countries_in(yearly):
        fig.add_scatter(x=list(yearly), y=[means.get(country) for means in yearly.values()],
                        name=country, mode='lines+markers', connectgaps=False,
                        line={'width': 2, 'color': COUNTRY_COLORS[country]},
                        marker={'size': 5}, hovertemplate='%{y:.2f}')
    fig.update_layout(hovermode='x unified', showlegend=True,
                      legend={'orientation': 'h', 'y': 1.12, 'x': 0})
    fig.update_yaxes(title={'text': unit}, gridcolor='#e7e7e7', zeroline=False)
    fig.update_xaxes(showgrid=False)
    return style(fig, 320)


def city_chart(df, metric, unit):
    cities = weighted_mean(df, ['CITY'], metric)
    if not cities:
        return empty_figure(480)
    top = sorted(cities, key=lambda c: c['value'], reverse=True)[:TOP_CITIES][::-1]
    fig = go.Figure(go.Bar(x=[c['value'] for c in top], y=[c['CITY'] for c in top],
                           orientation='h',
                           marker={'color': '#257de0', 'cornerradius': 4},
                           hovertemplate='%{y}: %{x:.2f}<extra></extra>'))
    fig.update_layout(bargap=0.3)
    fig.update_xaxes(title={'text': unit}, gridcolor='#e7e7e7')
    fig.update_yaxes(automargin=True)
    return style(fig, 480)


# --------------------------------------------------------------------------- tables
def table(header, rows):
    return html.Table([
        html.Thead(html.Tr([html.Th(cell) for cell in header])),
        html.Tbody([html.Tr([html.Td(cell) for cell in row]) for row in rows]),
    ])


def station_table(df, metric, unit):
    stations = weighted_mean(df, ['STATION_ID', 'CITY', 'COUNTRY'], metric)
    stations.sort(key=lambda s: s['value'], reverse=True)
    return table(['City', 'Country', f'Mean ({unit})', 'Observations'],
                 [(s['CITY'], s['COUNTRY'], f"{s['value']:.2f}", f"{s['n']:,}")
                  for s in stations])


def yearly_table(yearly, unit):
    countries = countries_in(yearly)
    return table(['Year'] + [f'{c} ({unit})' for c in countries],
                 [[year] + [f'{means[c]:.2f}' if c in means else '–' for c in countries]
                  for year, means in yearly.items()])


# --------------------------------------------------------------------------- summary tiles
def tile(label, value):
    return html.Div([html.Div(label, className='tile-label'),
                     html.Div(value, className='tile-value')], className='card tile')


def summary_tiles(df, metric, label, unit):
    average, count = f'AVG_{metric}', f'N_{metric}'
    rows = [row for row in df if row[count] > 0]
    if not rows:
        mean = stations = observations = years = '–'
    else:
        total = sum(row[count] for row in rows)
        mean = f'{sum(row[average] * row[count] for row in rows) / total:.2f} {unit}'
        stations = f'{len({row["STATION_ID"] for row in rows})}'
        observations = f'{total:,}'
        years = f'{min(row["Year"] for row in rows)} – {max(row["Year"] for row in rows)}'
    return [tile(f'Mean {label.lower()}', mean), tile('Stations', stations),
            tile('Daily observations', observations), tile('Years with data', years)]


# --------------------------------------------------------------------------- layout
def field(label, control, class_name='field'):
    return html.Div([html.Label(label), control], className=class_name)


def card(title, content, note=None, class_name='card'):
    heading = [html.H2(title)] + ([html.P(note, className='note')] if note else [])
    return html.Section(heading + [content], className=class_name)


def graph(element_id):
    return dcc.Graph(id=element_id, config={'displayModeBar': False})


app = Dash(__name__, title='North Africa Weather',
           assets_folder=str(BUNDLE_DIR / 'assets'))

app.layout = html.Main([
    html.Header([
        html.H1('North Africa Weather Data Warehouse'),
        html.P(f'Algeria, Morocco and Tunisia · daily NOAA observations, {FIRST_YEAR}–{LAST_YEAR}'),
    ]),

    # one filter bar that scopes everything below it
    html.Div([
        field('Measure', dcc.RadioItems(
            id='metric', value='PRCP', inline=True, className='segmented',
            options=[{'label': label, 'value': code} for code, (label, _) in METRICS.items()]),
            'field wide'),
        field('Country', dcc.Dropdown(id='countries', options=COUNTRIES, multi=True,
                                      placeholder='All countries')),
        field('City', dcc.Dropdown(id='cities', options=ALL_CITIES, multi=True,
                                   placeholder='All cities')),
        field('Season', dcc.Dropdown(id='seasons', options=SEASONS, multi=True,
                                     placeholder='All seasons')),
        field('Years', dcc.RangeSlider(
            id='years', min=FIRST_YEAR, max=LAST_YEAR, step=1,
            value=[FIRST_YEAR, LAST_YEAR], allowCross=False,
            marks={y: str(y) for y in range(FIRST_YEAR, LAST_YEAR + 1, 20)},
            tooltip={'placement': 'bottom'}), 'field wide'),
    ], className='card filters'),

    html.Div(id='tiles', className='tiles'),

    html.Div([
        card('By country', graph('country-map')),
        card('By station', graph('station-map')),
    ], className='pair'),
    card('Yearly trend', graph('trend'),
         f'Years with fewer than {MIN_YEAR_OBSERVATIONS} observations are hidden. '
         'The set of reporting stations changes over time; the last year is incomplete.'),
    card(f'Top {TOP_CITIES} cities', graph('city-bars')),

    html.Details([html.Summary('Data table: stations'),
                  html.Div(id='station-table', className='table-wrap')], className='card'),
    html.Details([html.Summary('Data table: yearly means by country'),
                  html.Div(id='yearly-table', className='table-wrap')], className='card'),
])


# --------------------------------------------------------------------------- callbacks
@app.callback(
    Output('cities', 'options'),
    Output('cities', 'value'),
    Input('countries', 'value'),
    State('cities', 'value'),
)
def limit_cities(countries, selected):
    """Only offer the cities of the selected countries."""
    options = (sorted({row['CITY'] for row in data if row['COUNTRY_ISO'] in countries})
               if countries else ALL_CITIES)
    return options, [city for city in selected or [] if city in options]


@app.callback(
    Output('tiles', 'children'),
    Output('country-map', 'figure'),
    Output('station-map', 'figure'),
    Output('trend', 'figure'),
    Output('city-bars', 'figure'),
    Output('station-table', 'children'),
    Output('yearly-table', 'children'),
    Input('metric', 'value'),
    Input('countries', 'value'),
    Input('cities', 'value'),
    Input('seasons', 'value'),
    Input('years', 'value'),
)
def update_dashboard(metric, countries, cities, seasons, years):
    selected = select_data(countries, cities, seasons, years)
    label, unit = METRICS[metric]
    yearly = yearly_values(selected, metric)
    return (summary_tiles(selected, metric, label, unit),
            country_map(selected, metric, unit),
            station_map(selected, metric, unit),
            trend_chart(yearly, unit),
            city_chart(selected, metric, unit),
            station_table(selected, metric, unit),
            yearly_table(yearly, unit))


# ---------------------------------------------------------------------------
if __name__ == '__main__':
    url = 'http://127.0.0.1:8050'
    if FROZEN and '--no-browser' not in sys.argv:
        print(f'Dashboard running at {url}  (close this window to stop it)')
        threading.Timer(1.5, webbrowser.open, [url]).start()
    app.run(host='127.0.0.1', port=8050, debug=False)
