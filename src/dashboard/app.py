"""
Plotly Dash dashboard for the local fraud-risk pipeline.

Polls MongoDB every 5 seconds and displays:
  - raw/scored/alert/critical counts
  - recent alert queue
  - priority distribution
  - recent risk score and fraud probability trend

Run:
    python src/dashboard/app.py
    Open http://localhost:8050
"""

import sys
import subprocess
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

import dash
from dash import Input, Output, ctx, dash_table, dcc, html
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import pymongo

from src.utils.config import (
    DASHBOARD_HOST,
    DASHBOARD_POLL_INTERVAL_MS,
    DASHBOARD_PORT,
    MONGO_ALERTS_COLLECTION,
    MONGO_DB,
    MONGO_RAW_COLLECTION,
    MONGO_SCORED_COLLECTION,
    MONGO_URI,
)


COLORS = {
    "bg": "#0d1117",
    "panel": "#161b22",
    "line": "#30363d",
    "text": "#c9d1d9",
    "blue": "#58a6ff",
    "green": "#3fb950",
    "yellow": "#e3b341",
    "orange": "#f0883e",
    "red": "#ff7b72",
}

PRIORITY_COLORS = {
    "Low": COLORS["green"],
    "Medium": COLORS["blue"],
    "High": COLORS["yellow"],
    "Critical": COLORS["red"],
}

app = dash.Dash(__name__, title="Fraud Risk Pipeline")


def panel_style(extra=None):
    style = {
        "background": COLORS["panel"],
        "border": f"1px solid {COLORS['line']}",
        "borderRadius": "8px",
        "padding": "14px",
    }
    if extra:
        style.update(extra)
    return style


app.layout = html.Div(
    style={
        "fontFamily": "Arial, sans-serif",
        "backgroundColor": COLORS["bg"],
        "color": COLORS["text"],
        "minHeight": "100vh",
        "padding": "20px",
    },
    children=[
        html.H2(
            "Near-Real-Time Fraud Risk Dashboard",
            style={
                "color": COLORS["blue"],
                "borderBottom": f"1px solid {COLORS['line']}",
                "paddingBottom": "10px",
                "marginTop": 0,
            },
        ),
        html.Div(id="status-line", style={"marginBottom": "14px", "fontSize": "13px"}),
        html.Div(
            style=panel_style({"marginBottom": "16px"}),
            children=[
                html.H4(
                    "Demo Controls",
                    style={"color": COLORS["orange"], "margin": "0 0 10px 0"},
                ),
                html.Div(
                    style={"display": "flex", "gap": "10px", "flexWrap": "wrap"},
                    children=[
                        html.Button(
                            "Send 20 Normal Transactions",
                            id="send-normal-button",
                            n_clicks=0,
                            style={
                                "background": COLORS["blue"],
                                "color": "#ffffff",
                                "border": "0",
                                "borderRadius": "6px",
                                "padding": "10px 14px",
                                "cursor": "pointer",
                            },
                        ),
                        html.Button(
                            "Send 20 Fraud Transactions",
                            id="send-fraud-button",
                            n_clicks=0,
                            style={
                                "background": COLORS["red"],
                                "color": "#ffffff",
                                "border": "0",
                                "borderRadius": "6px",
                                "padding": "10px 14px",
                                "cursor": "pointer",
                            },
                        ),
                    ],
                ),
                html.Div(
                    id="producer-status",
                    children="No demo transactions sent from dashboard yet.",
                    style={"fontSize": "13px", "marginTop": "10px"},
                ),
            ],
        ),
        html.Div(
            id="kpi-row",
            style={
                "display": "grid",
                "gridTemplateColumns": "repeat(4, minmax(140px, 1fr))",
                "gap": "12px",
                "marginBottom": "16px",
            },
        ),
        html.Div(
            style={
                "display": "grid",
                "gridTemplateColumns": "repeat(2, minmax(280px, 1fr))",
                "gap": "16px",
                "marginBottom": "18px",
            },
            children=[
                dcc.Graph(id="severity-chart"),
                dcc.Graph(id="risk-chart"),
            ],
        ),
        html.H4("Recent Alerts", style={"color": COLORS["orange"], "marginBottom": "8px"}),
        dash_table.DataTable(
            id="alert-table",
            columns=[
                {"name": "Transaction ID", "id": "transaction_id"},
                {"name": "Priority", "id": "priority_level"},
                {"name": "Priority Score", "id": "priority_score"},
                {"name": "Reason Codes", "id": "reason_codes"},
                {"name": "Created At", "id": "created_at"},
                {"name": "Status", "id": "alert_status"},
            ],
            data=[],
            page_size=10,
            sort_action="native",
            filter_action="native",
            style_table={"overflowX": "auto"},
            style_cell={
                "backgroundColor": COLORS["panel"],
                "color": COLORS["text"],
                "border": f"1px solid {COLORS['line']}",
                "padding": "8px",
                "fontSize": "12px",
                "whiteSpace": "normal",
            },
            style_header={
                "backgroundColor": "#21262d",
                "fontWeight": "bold",
                "color": COLORS["blue"],
            },
            style_data_conditional=[
                {
                    "if": {"filter_query": '{priority_level} = "Critical"'},
                    "backgroundColor": "#3d1a1a",
                    "color": COLORS["red"],
                },
                {
                    "if": {"filter_query": '{priority_level} = "High"'},
                    "backgroundColor": "#2d1f00",
                    "color": COLORS["yellow"],
                },
            ],
        ),
        dcc.Interval(id="interval", interval=DASHBOARD_POLL_INTERVAL_MS, n_intervals=0),
    ],
)


def empty_figure(title: str) -> go.Figure:
    fig = go.Figure()
    fig.update_layout(title=title, xaxis={"visible": False}, yaxis={"visible": False})
    return style_figure(fig)


def style_figure(fig: go.Figure) -> go.Figure:
    fig.update_layout(
        paper_bgcolor=COLORS["panel"],
        plot_bgcolor=COLORS["bg"],
        font={"color": COLORS["text"]},
        title_font_color=COLORS["blue"],
        margin={"l": 40, "r": 20, "t": 50, "b": 40},
    )
    return fig


def fetch_dashboard_data() -> tuple[dict, pd.DataFrame, pd.DataFrame, str]:
    """Read counts and recent documents from MongoDB. Never crash the UI."""
    counts = {"raw": 0, "scored": 0, "alerts": 0, "critical": 0}
    scored_df = pd.DataFrame()
    alerts_df = pd.DataFrame()

    client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
    try:
        db = client[MONGO_DB]
        counts["raw"] = db[MONGO_RAW_COLLECTION].count_documents({})
        counts["scored"] = db[MONGO_SCORED_COLLECTION].count_documents({})
        counts["alerts"] = db[MONGO_ALERTS_COLLECTION].count_documents({})
        counts["critical"] = db[MONGO_ALERTS_COLLECTION].count_documents(
            {"priority_level": "Critical"}
        )

        scored_docs = list(
            db[MONGO_SCORED_COLLECTION]
            .find({}, {"_id": 0})
            .sort("scored_at", -1)
            .limit(200)
        )
        alert_docs = list(
            db[MONGO_ALERTS_COLLECTION]
            .find({}, {"_id": 0})
            .sort("created_at", -1)
            .limit(100)
        )

        scored_df = pd.DataFrame(scored_docs) if scored_docs else pd.DataFrame()
        alerts_df = pd.DataFrame(alert_docs) if alert_docs else pd.DataFrame()
        status = f"Connected to MongoDB database '{MONGO_DB}'"
    except pymongo.errors.PyMongoError as exc:
        status = f"MongoDB unavailable: {exc}"
    finally:
        client.close()

    if not alerts_df.empty and "reason_codes" in alerts_df.columns:
        alerts_df["reason_codes"] = alerts_df["reason_codes"].apply(
            lambda value: ", ".join(value) if isinstance(value, list) else ""
        )

    return counts, scored_df, alerts_df, status


def kpi_card(label: str, value: int, color: str):
    return html.Div(
        style=panel_style({"textAlign": "center"}),
        children=[
            html.Div(
                f"{value:,}",
                style={"fontSize": "28px", "fontWeight": "bold", "color": color},
            ),
            html.Div(label, style={"fontSize": "12px", "marginTop": "4px"}),
        ],
    )


def build_severity_chart(scored_df: pd.DataFrame, alerts_df: pd.DataFrame) -> go.Figure:
    if not scored_df.empty and "priority_level" in scored_df.columns:
        counts = scored_df["priority_level"].value_counts().reset_index()
        counts.columns = ["priority_level", "count"]
        title = "Severity Distribution - Scored Transactions"
    elif not alerts_df.empty and "priority_level" in alerts_df.columns:
        counts = alerts_df["priority_level"].value_counts().reset_index()
        counts.columns = ["priority_level", "count"]
        title = "Severity Distribution - Alerts"
    else:
        return empty_figure("Severity Distribution (waiting for data)")

    fig = px.bar(
        counts,
        x="priority_level",
        y="count",
        color="priority_level",
        color_discrete_map=PRIORITY_COLORS,
        title=title,
    )
    return style_figure(fig)


def build_risk_chart(scored_df: pd.DataFrame) -> go.Figure:
    if scored_df.empty:
        return empty_figure("Recent Risk Scores (waiting for data)")

    fields = [
        field for field in ["priority_score", "fraud_probability"] if field in scored_df.columns
    ]
    if not fields:
        return empty_figure("Recent Risk Scores (fields not available)")

    df = scored_df.copy().iloc[::-1].reset_index(drop=True)
    df["event_index"] = range(1, len(df) + 1)

    fig = go.Figure()
    for field in fields:
        fig.add_trace(
            go.Scatter(
                x=df["event_index"],
                y=df[field],
                mode="lines+markers",
                name=field,
            )
        )
    fig.update_layout(title="Recent Risk Score / Fraud Probability")
    return style_figure(fig)


def run_bounded_producer(fraud_only: bool) -> str:
    """Run a fixed, bounded producer command for dashboard demo controls."""
    command = [
        sys.executable,
        "src/producer/kafka_producer.py",
        "--rate",
        "10",
        "--limit",
        "20",
    ]
    if fraud_only:
        command.append("--fraud-only")

    try:
        result = subprocess.run(
            command,
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return "Producer command timed out after 15 seconds."

    output = (result.stdout or result.stderr or "").strip()
    if result.returncode == 0:
        kind = "fraud" if fraud_only else "normal"
        return f"Sent 20 {kind} transactions successfully."

    short_output = output.splitlines()[-1] if output else "No output captured."
    return f"Producer failed: {short_output}"


@app.callback(
    Output("producer-status", "children"),
    Input("send-normal-button", "n_clicks"),
    Input("send-fraud-button", "n_clicks"),
    prevent_initial_call=True,
)
def send_demo_transactions(_normal_clicks, _fraud_clicks):
    triggered = ctx.triggered_id
    if triggered == "send-normal-button":
        return run_bounded_producer(fraud_only=False)
    if triggered == "send-fraud-button":
        return run_bounded_producer(fraud_only=True)
    return "No producer action selected."


@app.callback(
    Output("status-line", "children"),
    Output("kpi-row", "children"),
    Output("severity-chart", "figure"),
    Output("risk-chart", "figure"),
    Output("alert-table", "data"),
    Input("interval", "n_intervals"),
)
def update_dashboard(_n):
    counts, scored_df, alerts_df, status = fetch_dashboard_data()

    status_color = COLORS["green"] if status.startswith("Connected") else COLORS["red"]
    status_line = html.Span(status, style={"color": status_color})

    kpis = [
        kpi_card("Raw Transactions", counts["raw"], COLORS["blue"]),
        kpi_card("Scored Transactions", counts["scored"], COLORS["green"]),
        kpi_card("Alerts", counts["alerts"], COLORS["yellow"]),
        kpi_card("Critical Alerts", counts["critical"], COLORS["red"]),
    ]

    severity_chart = build_severity_chart(scored_df, alerts_df)
    risk_chart = build_risk_chart(scored_df)

    alert_records = []
    if not alerts_df.empty:
        cols = [
            "transaction_id",
            "priority_level",
            "priority_score",
            "reason_codes",
            "created_at",
            "alert_status",
        ]
        for col in cols:
            if col not in alerts_df.columns:
                alerts_df[col] = ""
        if "priority_score" in alerts_df.columns:
            alerts_df = alerts_df.sort_values("priority_score", ascending=False)
        alert_records = alerts_df[cols].to_dict("records")

    return status_line, kpis, severity_chart, risk_chart, alert_records


if __name__ == "__main__":
    print(f"Dashboard running at http://localhost:{DASHBOARD_PORT}")
    app.run(host=DASHBOARD_HOST, port=DASHBOARD_PORT, debug=False)
