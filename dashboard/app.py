import os
import json
from pathlib import Path

import pandas as pd
import streamlit as st
import plotly.graph_objects as go
import psycopg2

from plotly.subplots import make_subplots

st.set_page_config(
    page_title="Crypto Tick Analytics",
    page_icon="📊",
    layout="wide"
)

st.markdown("""
<style>
[data-testid="stMetric"] {
    background-color: #151F32;
    border: 1px solid #263449;
    padding: 18px;
    border-radius: 12px;
}
.block-container {
    padding-top: 2rem;
}
</style>
""", unsafe_allow_html=True)

REFRESH_SECONDS = max(
    5, int(os.getenv("DASHBOARD_REFRESH_SECONDS", "15"))
)

REPORT_PATH = Path(
    "/opt/project/quality/reports/latest_report.json"
)


def query_db(query, params=None):
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5
    )

    try:
        with conn.cursor() as cur:
            cur.execute(query, params)
            columns = [col.name for col in cur.description]
            return pd.DataFrame(
                cur.fetchall(),
                columns=columns
            )
    finally:
        conn.close()


@st.cache_data(ttl=15)
def get_markets():
    return query_db("""
        SELECT DISTINCT symbol, source
        FROM marts.fact_candles_1m
        ORDER BY symbol, source
    """)


@st.cache_data(ttl=10)
def get_candles(symbol, source, limit):
    return query_db("""
        SELECT *
        FROM (
            SELECT
                symbol,
                source,
                window_start,
                open_price,
                high_price,
                low_price,
                close_price,
                volume,
                trade_count,
                vwap,
                volatility,
                moving_avg_5m
            FROM marts.fact_candles_1m
            WHERE symbol = %s
              AND source = %s
            ORDER BY window_start DESC
            LIMIT %s
        ) recent
        ORDER BY window_start ASC
    """, (symbol, source, limit))


def get_quality_report():
    if not REPORT_PATH.exists():
        return None

    try:
        return json.loads(REPORT_PATH.read_text())
    except (OSError, ValueError):
        return None


st.title("📊 Crypto Tick Analytics Platform")

st.caption(
    "Market Analytics | Streaming Data Engineering | "
    "Kafka · Spark · PostgreSQL · dbt · Airflow"
)

st.sidebar.title("Market Controls")

try:
    markets = get_markets()
except Exception as exc:
    st.error("Warehouse connection failed.")
    st.code(str(exc))
    st.stop()

if markets.empty:
    st.warning("No warehouse records available.")
    st.stop()

symbol = st.sidebar.selectbox(
    "Cryptocurrency",
    markets["symbol"].unique()
)

source = st.sidebar.selectbox(
    "Data Source",
    markets.loc[
        markets["symbol"] == symbol, "source"
    ].unique()
)

limit = st.sidebar.selectbox(
    "Number of candles",
    [15, 30, 60, 120, 300],
    index=2
)

auto_refresh = st.sidebar.toggle(
    "Auto Refresh",
    value=True
)

if st.sidebar.button("Refresh Now"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.divider()

st.sidebar.markdown("### Technology Stack")

st.sidebar.markdown("""
- Apache Kafka
- Apache Spark
- PostgreSQL
- dbt
- Great Expectations
- Apache Airflow
- Streamlit
""")

st.sidebar.caption(
    f"Refresh interval: {REFRESH_SECONDS} seconds"
)


@st.fragment(
    run_every=REFRESH_SECONDS if auto_refresh else None
)
def render_dashboard():

    try:
        df = get_candles(symbol, source, limit)
    except Exception as exc:
        st.error(f"Unable to load candles: {exc}")
        return

    if df.empty:
        st.warning("No candles available.")
        return

    df["window_start"] = pd.to_datetime(
        df["window_start"], utc=True
    )

    latest = df.iloc[-1]
    first = df.iloc[0]

    change = (
        (latest["close_price"] - first["open_price"])
        / first["open_price"]
    ) * 100

    total_volume = df["volume"].sum()
    total_trades = df["trade_count"].sum()

    if source == "simulator":
        st.info(
            "SIMULATED MARKET DATA — "
            "Not actual exchange prices."
        )
    else:
        st.caption("Source: Binance exchange data")

    st.caption(
        f"Latest candle: {latest['window_start']} | "
        f"Displayed candles: {len(df)}"
    )

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Latest Close",
        f"{latest['close_price']:,.4f} USDT",
        f"{change:+.2f}%"
    )

    c2.metric(
        "Trading Volume",
        f"{total_volume:,.2f}"
    )

    c3.metric(
        "Total Trades",
        f"{int(total_trades):,}"
    )

    c4.metric(
        "Latest VWAP",
        f"{latest['vwap']:,.4f}"
    )

    st.divider()

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.06,
        row_heights=[0.75, 0.25]
    )

    fig.add_trace(
        go.Candlestick(
            x=df["window_start"],
            open=df["open_price"],
            high=df["high_price"],
            low=df["low_price"],
            close=df["close_price"],
            name="OHLC",
            increasing_line_color="#22C55E",
            decreasing_line_color="#EF4444"
        ),
        row=1, col=1
    )

    fig.add_trace(
        go.Scatter(
            x=df["window_start"],
            y=df["moving_avg_5m"],
            name="5-Min Moving Average",
            line=dict(color="#FBBF24", width=2)
        ),
        row=1, col=1
    )

    fig.add_trace(
        go.Scatter(
            x=df["window_start"],
            y=df["vwap"],
            name="VWAP",
            line=dict(color="#00D4FF", width=2)
        ),
        row=1, col=1
    )

    colors = [
        "#22C55E" if close >= open_ else "#EF4444"
        for close, open_ in zip(
            df["close_price"], df["open_price"]
        )
    ]

    fig.add_trace(
        go.Bar(
            x=df["window_start"],
            y=df["volume"],
            marker_color=colors,
            name="Volume"
        ),
        row=2, col=1
    )

    fig.update_layout(
        title=f"{symbol} | 1-Minute Market Candles",
        template="plotly_dark",
        paper_bgcolor="#0B1120",
        plot_bgcolor="#0B1120",
        height=650,
        xaxis_rangeslider_visible=False,
        hovermode="x unified",
        legend=dict(
            orientation="h",
            y=1.08
        )
    )

    fig.update_yaxes(
        title_text="Price (USDT)", row=1, col=1
    )

    fig.update_yaxes(
        title_text="Volume", row=2, col=1
    )

    st.plotly_chart(fig, use_container_width=True)

    left, right = st.columns(2)

    with left:
        st.subheader("Price Volatility")

        vol_fig = go.Figure(
            go.Scatter(
                x=df["window_start"],
                y=df["volatility"],
                fill="tozeroy",
                line=dict(color="#A78BFA")
            )
        )

        vol_fig.update_layout(
            template="plotly_dark",
            paper_bgcolor="#0B1120",
            plot_bgcolor="#0B1120",
            height=320,
            margin=dict(l=20, r=20, t=20, b=20)
        )

        st.plotly_chart(
            vol_fig,
            use_container_width=True
        )

    with right:
        st.subheader("Market Statistics")

        st.metric(
            "Period High",
            f"{df['high_price'].max():,.4f} USDT"
        )

        st.metric(
            "Period Low",
            f"{df['low_price'].min():,.4f} USDT"
        )

        st.metric(
            "Average Trades / Candle",
            f"{df['trade_count'].mean():,.1f}"
        )

    st.divider()

    st.subheader("Data Quality Monitoring")

    report = get_quality_report()

    if report is None:
        st.warning("Validation report unavailable.")
    else:
        success = report.get("success")

        if success is True:
            st.success("Data quality validation passed.")
        elif success is False:
            st.error("Data quality validation failed.")
        else:
            st.info("Latest validation report available.")

        with st.expander("View Validation Report"):
            st.json(report)

    st.divider()

    st.subheader("Warehouse Records")

    st.dataframe(
        df.sort_values(
            "window_start", ascending=False
        ),
        use_container_width=True,
        hide_index=True
    )

    st.download_button(
        "Download Market Data (CSV)",
        data=df.to_csv(index=False),
        file_name=f"{symbol}_{source}_candles.csv",
        mime="text/csv"
    )

    st.caption(
        "Dashboard refreshes warehouse data. "
        "New candles depend on upstream pipeline execution."
    )


render_dashboard()
