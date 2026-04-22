import os
import warnings

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from dash import Dash, Input, Output, State, dcc, html
from influxdb_client import InfluxDBClient
from influxdb_client.client.warnings import MissingPivotFunction

warnings.simplefilter("ignore", MissingPivotFunction)
warnings.filterwarnings("ignore", category=FutureWarning)

INFLUX_URL = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "")
INFLUX_ORG = os.getenv("INFLUX_ORG", "")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "")
DASH_PORT = int(os.getenv("DASH_PORT", "8050"))

client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
query_api = client.query_api()

def normalize_df(result):
    if isinstance(result, list):
        frames = [df for df in result if isinstance(df, pd.DataFrame) and not df.empty]
        if not frames:
            return pd.DataFrame()
        df = pd.concat(frames, ignore_index=True)
    else:
        df = result

    if df is None or df.empty:
        return pd.DataFrame()

    drop_cols = ["result", "table", "_start", "_stop", "_measurement"]
    df = df.drop(columns=[c for c in drop_cols if c in df.columns], errors="ignore")
    return df

def query_latest(minutes=10):
    q = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -{minutes}m)
      |> filter(fn: (r) => r._measurement == "iot_environment")
      |> filter(fn: (r) =>
        r._field == "temperature_c" or
        r._field == "humidity_pct" or
        r._field == "co2_ppm" or
        r._field == "occupancy" or
        r._field == "battery_pct"
      )
      |> last()
      |> pivot(
        rowKey: ["sensor_id", "room", "floor", "alert", "comfort_status", "occupancy_band"],
        columnKey: ["_field"],
        valueColumn: "_value"
      )
    '''
    try:
        df = normalize_df(query_api.query_data_frame(q))
        if df.empty:
            return pd.DataFrame()

        numeric_cols = ["temperature_c", "humidity_pct", "co2_ppm", "occupancy", "battery_pct"]
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        df = df.dropna(subset=["temperature_c", "humidity_pct", "co2_ppm", "occupancy"])
        return df.sort_values("room").reset_index(drop=True)
    except Exception as exc:
        print(f"[DASH] latest query error: {exc}")
        return pd.DataFrame()

def query_timeseries(sensor_id, minutes=15):
    q = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -{minutes}m)
      |> filter(fn: (r) => r._measurement == "iot_environment")
      |> filter(fn: (r) => r._field == "temperature_c")
      |> filter(fn: (r) => r.sensor_id == "{sensor_id}")
      |> aggregateWindow(every: 15s, fn: mean, createEmpty: false)
    '''
    try:
        df = normalize_df(query_api.query_data_frame(q))
        if df.empty:
            return pd.DataFrame()

        df = df[["_time", "_value"]].copy()
        df["_value"] = pd.to_numeric(df["_value"], errors="coerce")
        df = df.dropna()
        df = df.rename(columns={"_time": "time", "_value": "temperature_c"})
        return df.sort_values("time")
    except Exception as exc:
        print(f"[DASH] timeseries query error: {exc}")
        return pd.DataFrame()

app = Dash(__name__, title="Monitoreo Ambiental IoT")

app.layout = html.Div(
    [
        html.H1(
            "Monitoreo Ambiental en Tiempo Real",
            style={
                "fontFamily": "Arial",
                "padding": "16px 24px 4px",
                "fontSize": "28px",
                "fontWeight": "700",
                "margin": "0",
            },
        ),
        html.P(
            "Producer → Kafka → Consumer ETL → InfluxDB → Dash",
            style={
                "fontFamily": "Arial",
                "padding": "0 24px 16px",
                "margin": "0",
                "color": "#475569",
            },
        ),
        html.Div(
            [dcc.Graph(id="chart-1", style={"height": "320px"})],
            style={"padding": "0 24px 20px"},
        ),
        html.Div(
            [dcc.Graph(id="chart-2", style={"height": "360px"})],
            style={"padding": "0 24px 20px"},
        ),
        html.Div(
            [
                dcc.Dropdown(
                    id="source-dropdown",
                    placeholder="Selecciona un sensor...",
                    style={"marginBottom": "12px"},
                ),
                dcc.Graph(id="chart-3", style={"height": "300px"}),
            ],
            style={"padding": "0 24px 24px"},
        ),
        dcc.Interval(id="tick", interval=5000, n_intervals=0),
    ],
    style={"fontFamily": "Arial", "backgroundColor": "#F8FAFC", "minHeight": "100vh"},
)

@app.callback(
    Output("chart-1", "figure"),
    Output("chart-2", "figure"),
    Output("source-dropdown", "options"),
    Output("source-dropdown", "value"),
    Input("tick", "n_intervals"),
    State("source-dropdown", "value"),
)
def update_main_charts(n, current_sensor):
    df = query_latest()

    if df.empty:
        empty = go.Figure()
        empty.update_layout(title="Esperando datos...")
        return empty, empty, [], None

    fig1 = px.bar(
        df,
        x="room",
        y="temperature_c",
        color="alert",
        text="temperature_c",
        title="Temperatura actual por sala",
        labels={"room": "Sala", "temperature_c": "Temperatura (°C)", "alert": "Alerta"},
    )
    fig1.update_traces(textposition="outside")
    fig1.update_layout(margin={"t": 50, "b": 20, "l": 20, "r": 20}, uirevision="chart1")

    fig2 = px.scatter(
        df,
        x="humidity_pct",
        y="co2_ppm",
        size="occupancy",
        color="comfort_status",
        hover_name="room",
        symbol="floor",
        title="Humedad vs CO₂ (tamaño = ocupación)",
        labels={
            "humidity_pct": "Humedad (%)",
            "co2_ppm": "CO₂ (ppm)",
            "comfort_status": "Confort",
            "floor": "Piso",
        },
    )
    fig2.update_layout(margin={"t": 50, "b": 20, "l": 20, "r": 20}, uirevision="chart2")

    options = [{"label": f"{row['room']} ({row['sensor_id']})", "value": row["sensor_id"]} for _, row in df.iterrows()]
    valid_values = {opt["value"] for opt in options}
    selected = current_sensor if current_sensor in valid_values else options[0]["value"]

    return fig1, fig2, options, selected

@app.callback(
    Output("chart-3", "figure"),
    Input("source-dropdown", "value"),
    Input("tick", "n_intervals"),
)
def update_timeseries(sensor_id, n):
    if not sensor_id:
        fig = go.Figure()
        fig.update_layout(title="Selecciona un sensor para ver la serie temporal")
        return fig

    df = query_timeseries(sensor_id)
    if df.empty:
        fig = go.Figure()
        fig.update_layout(title="Sin datos de serie temporal todavía")
        return fig

    fig = px.line(
        df,
        x="time",
        y="temperature_c",
        markers=True,
        title=f"Serie temporal de temperatura — {sensor_id}",
        labels={"time": "Tiempo", "temperature_c": "Temperatura (°C)"},
    )
    fig.update_layout(margin={"t": 50, "b": 40, "l": 20, "r": 20}, uirevision=sensor_id)
    return fig

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=DASH_PORT, debug=False)