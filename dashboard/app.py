import json
import urllib.request
from datetime import datetime, timezone

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import yfinance as yf
from google.cloud import bigquery
from google.oauth2 import service_account

st.set_page_config(
    page_title="Crypto Market Dashboard",
    page_icon="📈",
    layout="wide",
)

def _fmt_vol(val):
    try:
        v = float(val)
    except Exception:
        return str(val)
    av = abs(v)
    if av >= 1_000_000_000_000:
        return f"{v / 1_000_000_000_000:.2f}T"
    if av >= 1_000_000_000:
        return f"{v / 1_000_000_000:.2f}B"
    if av >= 1_000_000:
        return f"{v / 1_000_000:.2f}M"
    if av >= 1_000:
        return f"{v / 1_000:.2f}K"
    return f"{v:,.2f}"


st.markdown(
    """
    <style>
    /* --- Chart Fade-In Animation --- */
    
    .stPlotlyChart, .stPlotlyChart > div, .js-plotly-plot, .plot-container { width: 100% !important; max-width: 100% !important; animation: none !important; transition: none !important; }
    
    
    

    
    /* --- Match stock-dashboard-aadi slate & teal theme --- */
    .stApp {
        background-color: #0e1117 !important;
    }
    section[data-testid="stSidebar"] {
        background-color: #161b22 !important;
        border-right: 1px solid #262c36;
    }
    button[data-baseweb="tab"][aria-selected="true"] {
        color: #10b981 !important;
        border-bottom-color: #10b981 !important;
    }
    div[data-baseweb="tab-highlight"] {
        background-color: #10b981 !important;
    }
    .stDataFrame {
        border: 1px solid #262c36;
        border-radius: 8px;
    }

    </style>
    """,
    unsafe_allow_html=True,
)


PROJECT_ID = "project-07361b20-6c8d-4869-804"
TABLE_ID = f"{PROJECT_ID}.analytics.mart_candles_1m"
TRADING_PAIRS = [
    "BTC-USD",
    "ETH-USD",
    "SOL-USD",
    "XRP-USD",
    "DOGE-USD",
    "ADA-USD",
    "AVAX-USD",
]
PERIOD_OPTIONS = [
    "Live",
    "6mo",
    "1y",
    "2y",
    "5y",
]



def detect_anomalies_iso(df: pd.DataFrame) -> pd.DataFrame:
    """Real-time anomaly detection on OHLCV candles using Isolation Forest."""
    from sklearn.ensemble import IsolationForest

    if df is None or len(df) < 20:
        return pd.DataFrame()

    out = df.copy().sort_values("minute").reset_index(drop=True)
    out["return_pct"] = out["close_price"].pct_change().fillna(0.0) * 100.0
    out["range_pct"] = (
        (out["high_price"] - out["low_price"]) / out["close_price"].replace(0, pd.NA)
    ).fillna(0.0) * 100.0
    out["vol_zscore"] = (
        (out["volume"] - out["volume"].mean()) / (out["volume"].std() or 1.0)
    ).fillna(0.0)

    features = out[["return_pct", "range_pct", "vol_zscore"]].fillna(0.0)
    model = IsolationForest(
        n_estimators=100,
        contamination=0.05,
        random_state=42,
    )
    preds = model.fit_predict(features)
    out["is_anomaly"] = preds == -1
    out["anomaly_score"] = model.decision_function(features)
    return out



def predict_regime_rf(df: pd.DataFrame, horizon: int = 5) -> dict | None:
    """Train a lightweight RandomForestClassifier on OHLCV features to predict short-term regime."""
    from sklearn.ensemble import RandomForestClassifier

    if df is None or len(df) < 40:
        return None

    out = df.copy().sort_values("minute").reset_index(drop=True)
    out["ret_1"] = out["close_price"].pct_change(1) * 100.0
    out["ret_3"] = out["close_price"].pct_change(3) * 100.0
    out["ret_5"] = out["close_price"].pct_change(5) * 100.0
    out["range_pct"] = ((out["high_price"] - out["low_price"]) / out["close_price"].replace(0, pd.NA)) * 100.0
    out["vol_z"] = (out["volume"] - out["volume"].mean()) / (out["volume"].std() or 1.0)
    out["sma_fast"] = out["close_price"].rolling(5).mean()
    out["sma_slow"] = out["close_price"].rolling(15).mean()
    out["sma_spread"] = ((out["sma_fast"] - out["sma_slow"]) / out["sma_slow"].replace(0, pd.NA)) * 100.0

    # Target: forward horizon return regime
    out["fwd_ret"] = (out["close_price"].shift(-horizon) / out["close_price"] - 1.0) * 100.0
    thresh = max(0.05, float(out["fwd_ret"].abs().quantile(0.40)))

    def label_regime(r):
        if pd.isna(r):
            return None
        if r > thresh:
            return "Trending Up"
        if r < -thresh:
            return "Trending Down"
        return "Sideways"

    out["target"] = out["fwd_ret"].apply(label_regime)
    feature_cols = ["ret_1", "ret_3", "ret_5", "range_pct", "vol_z", "sma_spread"]

    train_df = out.dropna(subset=feature_cols + ["target"])
    if len(train_df) < 25 or train_df["target"].nunique() < 2:
        return None

    X_train = train_df[feature_cols]
    y_train = train_df["target"]

    latest_row = out[feature_cols].dropna().iloc[-1:]
    if latest_row.empty:
        return None

    clf = RandomForestClassifier(
        n_estimators=100,
        max_depth=5,
        random_state=42,
    )
    clf.fit(X_train, y_train)

    probs = clf.predict_proba(latest_row)[0]
    classes = list(clf.classes_)
    pred_idx = int(probs.argmax())
    pred_label = classes[pred_idx]
    confidence = float(probs[pred_idx]) * 100.0

    return {
        "regime": pred_label,
        "confidence": confidence,
        "probs": dict(zip(classes, [round(float(p) * 100.0, 1) for p in probs])),
        "horizon": horizon,
    }



def _fetch_crypto_news(symbol: str, limit: int = 3) -> list[dict]:
    """Fetch latest free crypto news headlines with multiple RSS fallbacks."""
    import urllib.request
    import xml.etree.ElementTree as ET

    feeds = [
        ("Cointelegraph", "https://cointelegraph.com/rss"),
        ("CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/"),
        ("Decrypt", "https://decrypt.co/feed"),
    ]
    keyword = symbol.split("-")[0].lower()
    headers = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "application/rss+xml, application/xml, text/xml;q=0.9, */*;q=0.8",
    }

    for source_name, url in feeds:
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=8) as resp:
                root = ET.fromstring(resp.read())
            matched, fallback = [], []
            for item in root.findall(".//item"):
                title = (item.findtext("title") or "").strip()
                link = (item.findtext("link") or "").strip()
                if not title or not link:
                    continue
                short_title = title[:55] + ("..." if len(title) > 55 else "")
                entry = {
                    "title": source_name,
                    "full_title": f"[{source_name}] {title}",
                    "uri": link,
                }
                if keyword in title.lower():
                    matched.append(entry)
                else:
                    fallback.append(entry)
            results = (matched + fallback)[:limit]
            if results:
                return results
        except Exception:
            continue
    return []


@st.cache_data(ttl=300, show_spinner=False)
def generate_market_brief(symbol: str, latest_price: float, start_price: float, high_price: float, low_price: float, total_vol: float, avg_vol: float, range_pct: float, candles: int) -> tuple[str, list[dict], str]:
    """Generate a 3-bullet market brief using Gemini + free RSS news (no search grounding quota)."""
    import os
    from google import genai

    api_key = st.secrets.get("GEMINI_API_KEY") if hasattr(st, "secrets") and "GEMINI_API_KEY" in st.secrets else os.getenv("GEMINI_API_KEY")
    if not api_key:
        return "", [], ""

    sources = _fetch_crypto_news(symbol, limit=3)
    news_context = "\n".join(f"- {s['full_title']}" for s in sources) if sources else "No headlines fetched."

    pct_change = ((latest_price - start_price) / start_price * 100.0) if start_price else 0.0
    prompt = (
        f"You are a concise crypto market analyst. Write EXACTLY 3 bullet points (in Markdown, `- **Label:** text`) "
        f"for {symbol} using these live candle stats and recent headlines:\n"
        f"- Latest close: ${latest_price:,.2f} (window change: {pct_change:+.2f}%)\n"
        f"- Window high/low: ${high_price:,.2f} / ${low_price:,.2f} (spread: {range_pct:.2f}%)\n"
        f"- Total volume: {total_vol:,.2f} (avg/candle: {avg_vol:,.2f})\n"
        f"Recent headlines:\n{news_context}\n\n"
        f"Format the 3 bullets as:\n"
        f"- **Price Action:** ...\n"
        f"- **Volume & Volatility:** ...\n"
        f"- **Market News & Catalyst:** ...\n"
        f"Keep each bullet to 1 crisp sentence. Do not give financial advice or disclaimers."
    )
    client = genai.Client(api_key=api_key)
    response = None
    last_err = None
    for _model in ("gemini-3.5-flash-lite", "gemini-2.5-flash"):
        try:
            response = client.models.generate_content(
                model=_model,
                contents=prompt,
            )
            break
        except Exception as _e:
            last_err = _e
            if "503" in str(_e) or "UNAVAILABLE" in str(_e):
                continue
            raise
    if response is None:
        raise last_err or RuntimeError("Model temporarily unavailable")
    from datetime import datetime, timezone
    ts = datetime.now(timezone.utc).strftime("%H:%M UTC")
    return (response.text or "").strip(), sources, ts


@st.cache_resource
def get_bq_client() -> bigquery.Client:
    """Create a BigQuery client using Streamlit secrets when available, else ADC."""
    if "gcp_service_account" in st.secrets:
        creds = service_account.Credentials.from_service_account_info(
            st.secrets["gcp_service_account"]
        )
        return bigquery.Client(project=PROJECT_ID, credentials=creds)
    return bigquery.Client(project=PROJECT_ID)


@st.cache_data(ttl=60, show_spinner=False)
def load_candles_bq(product_id: str) -> pd.DataFrame:
    client = get_bq_client()
    query = f"""
        SELECT
            product_id,
            minute,
            open_price,
            high_price,
            low_price,
            close_price,
            volume,
            trade_count
        FROM `{TABLE_ID}`
        WHERE product_id = @product_id
        ORDER BY minute ASC
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("product_id", "STRING", product_id)
        ]
    )
    df = client.query(query, job_config=job_config).to_dataframe()
    if not df.empty:
        df["minute"] = pd.to_datetime(df["minute"], utc=True)
    return df


@st.cache_data(ttl=60, show_spinner=False)
def load_live_coinbase_candles(product_id: str, limit: int = 120) -> pd.DataFrame:
    """Fetch recent 1-minute candles directly from Coinbase Exchange API."""
    url = f"https://api.exchange.coinbase.com/products/{product_id}/candles?granularity=60"
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "anubhav-crypto-pipeline-dashboard/1.0"},
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        raw = json.loads(resp.read().decode("utf-8"))

    rows = []
    for ts, low, high, open_p, close_p, vol in raw[:limit]:
        rows.append(
            {
                "product_id": product_id,
                "minute": datetime.fromtimestamp(ts, tz=timezone.utc),
                "open_price": float(open_p),
                "high_price": float(high),
                "low_price": float(low),
                "close_price": float(close_p),
                "volume": float(vol),
                "trade_count": 0,
            }
        )

    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values("minute").reset_index(drop=True)
    return df


@st.cache_data(ttl=300, show_spinner=False)
def load_candles_history(product_id: str, period: str) -> pd.DataFrame:
    interval = "1d" if period in ("6mo", "1y", "2y") else "1wk"
    hist = yf.Ticker(product_id).history(period=period, interval=interval)
    if hist.empty:
        return pd.DataFrame()
    hist = hist.reset_index()
    date_col = "Date" if "Date" in hist.columns else "Datetime"
    df = pd.DataFrame(
        {
            "product_id": product_id,
            "minute": pd.to_datetime(hist[date_col], utc=True),
            "open_price": hist["Open"].astype(float),
            "high_price": hist["High"].astype(float),
            "low_price": hist["Low"].astype(float),
            "close_price": hist["Close"].astype(float),
            "volume": hist["Volume"].astype(float),
            "trade_count": 0,
        }
    )
    return df


# --- Session State for Auto-Refresh Counter ---
if "refresh_count" not in st.session_state:
    st.session_state.refresh_count = 0

# --- Sidebar Settings ---
with st.sidebar:
    st.header("Settings")
    selected_pair = st.selectbox("Select Trading Pair", TRADING_PAIRS, index=0)
    selected_period = st.selectbox("Select Period", PERIOD_OPTIONS, index=0)
    refresh_interval = st.slider("Refresh Interval (sec)", 15, 300, 60, step=15)

    if st.button("🔄 Refresh Now"):
        st.cache_data.clear()
        st.session_state.refresh_count += 1
        st.rerun()

# --- Header ---
st.title("Crypto Market Dashboard")
is_live_mode = selected_period == "Live"
st.caption(f"🔄 Auto-refresh count: {st.session_state.refresh_count}")

# --- Load Data ---
try:
    if is_live_mode:
        df = load_candles_bq(selected_pair)
    if is_live_mode:
        _is_stale = True
        if "df" in locals() and df is not None and not df.empty:
            _last_ts = pd.to_datetime(df["minute"], utc=True).max()
            _age_min = (datetime.now(timezone.utc) - _last_ts).total_seconds() / 60.0
            _is_stale = _age_min > 15
        if _is_stale:
            try:
                _live_df = load_live_coinbase_candles(selected_pair)
                if not _live_df.empty:
                    df = _live_df
            except Exception:
                pass
    else:
        df = load_candles_history(selected_pair, selected_period)
except Exception as e:
    st.error(f"Failed to load data for **{selected_pair}** ({selected_period}): {e}")
    st.stop()

if df.empty:
    st.warning(f"No candle data found for **{selected_pair}** ({selected_period}).")
    st.stop()

df = df.sort_values("minute").reset_index(drop=True)

# --- Live / Historical Status Banner ---
latest_ts = df["minute"].max()
now_utc = datetime.now(timezone.utc)
age_minutes = (now_utc - latest_ts.to_pydatetime()).total_seconds() / 60.0

if is_live_mode and age_minutes > 15:
    st.error("🔴 Market Closed / Feed Paused")
else:
    st.success("🟢 Market Open (24/7)")

# --- Key Metrics ---
st.subheader("📌 Key Metrics")
first_price = float(df["open_price"].iloc[0])
current_price = float(df["close_price"].iloc[-1])
price_change = current_price - first_price
price_change_pct = (price_change / first_price * 100) if first_price else 0.0
total_trades = int(df["trade_count"].sum())

m1, m2, m3, m4 = st.columns(4)
m1.metric("Current Price", f"${current_price:,.2f}")
m2.metric("Change", f"${price_change:,.2f}")
m3.metric("Change %", f"{price_change_pct:+.2f}%")
if is_live_mode:
    _total_trades = int(df["trade_count"].sum()) if "trade_count" in df.columns else 0
    if _total_trades > 0:
        m4.metric("Total Trades", f"{_total_trades:,}")
    else:
        _total_vol = float(df["volume"].sum()) if "volume" in df.columns else 0.0
        m4.metric("Volume", _fmt_vol(_total_vol))
else:
    m4.metric("Total Volume", _fmt_vol(df['volume'].sum()))

# --- Tabs ---
tab_charts, tab_analytics, tab_decision, tab_signals = st.tabs(
    ["📊 Charts", "🧠 Analytics", "⚖️ Decision", "📉 Signals"]
)

# --- Tab 1: Charts ---
with tab_charts:
    st.subheader("Candlestick Chart")
    df_sorted = df.sort_values("minute").copy()
    if selected_period == "Live":
        gaps = pd.to_datetime(df_sorted["minute"]).diff().dt.total_seconds().fillna(0) > 300
        session_ids = gaps.cumsum()
        df_chart = df_sorted[session_ids == session_ids.iloc[-1]]
        x_labels = pd.to_datetime(df_chart["minute"]).dt.strftime("%H:%M")
    else:
        df_chart = df_sorted
        x_labels = pd.to_datetime(df_chart["minute"]).dt.strftime("%b %d")
    fig = go.Figure(
        data=[
            go.Candlestick(
                x=x_labels,
                open=df_chart["open_price"],
                high=df_chart["high_price"],
                low=df_chart["low_price"],
                close=df_chart["close_price"],
                name=selected_pair,
            )
        ]
    )
    fig.update_layout(
        xaxis_rangeslider_visible=False,
        hovermode='x unified',
        template="plotly_dark",
        height=450,
        margin=dict(l=20, r=20, t=20, b=20),
    )
    fig.update_xaxes(
        type="category",
        nticks=10,
        tickangle=-30,
    )
    st.plotly_chart(fig, width="stretch", config={"scrollZoom": True, "displayModeBar": True})

# --- Tab 2: Analytics ---
with tab_analytics:
    st.subheader(f"Summary Analytics")
    a1, a2, a3, a4 = st.columns(4)
    a1.metric("Period High", f"${df['high_price'].max():,.2f}")
    a2.metric("Period Low", f"${df['low_price'].min():,.2f}")
    a3.metric("Total Volume", _fmt_vol(df['volume'].sum()))
    a4.metric("Candles Loaded", f"{len(df):,}")

    st.markdown("#### Volume (Last 60 Candles)")
    vol_chart = df.tail(60).set_index("minute")[["volume"]]
    vol_chart.columns = ["Volume"]
    st.bar_chart(vol_chart, width="stretch")

    st.markdown("#### Recent Candles")
    _rc_df = df.tail(20).sort_values('minute', ascending=False)
    _rc_df = _rc_df.rename(columns={
        'product_id': 'Product ID',
        'minute': 'Time',
        'open_price': 'Open Price',
        'high_price': 'High Price',
        'low_price': 'Low Price',
        'close_price': 'Close Price',
        'volume': 'Volume',
        'trade_count': 'Trade Count',
    })
    _rc_df = _rc_df.drop(columns=['trade_count', 'Trade Count'], errors='ignore')
    st.dataframe(
        _rc_df,
        width="stretch",
        hide_index=True,
    )

# --- Tab 3: Decision (Expanded) ---
with tab_decision:
    st.subheader("Momentum Signal")

    if len(df) < 16:
        st.info("Need at least 16 candles to compute SMA(5) vs SMA(15) signals.")
    else:
        sig_df = df.copy()
        sig_df["sma_5"] = sig_df["close_price"].rolling(5).mean()
        sig_df["sma_15"] = sig_df["close_price"].rolling(15).mean()
        sig_df["vol_sma_15"] = sig_df["volume"].rolling(15).mean()
        sig_df["spread"] = sig_df["sma_5"] - sig_df["sma_15"]
        sig_df["spread_pct"] = (sig_df["spread"] / sig_df["sma_15"]) * 100

        latest = sig_df.iloc[-1]
        close = float(latest["close_price"])
        sma5 = float(latest["sma_5"])
        sma15 = float(latest["sma_15"])
        spread = float(latest["spread"])
        spread_pct = float(latest["spread_pct"])
        dist_sma15 = close - sma15
        dist_sma15_pct = (dist_sma15 / sma15) * 100

        if spread_pct > 0.15:
            bias, banner_fn = "Strong Bullish Bias", st.success
        elif spread_pct > 0:
            bias, banner_fn = "Weak Bullish Bias", st.success
        elif spread_pct < -0.15:
            bias, banner_fn = "Strong Bearish Bias", st.error
        else:
            bias, banner_fn = "Weak Bearish Bias", st.error

        banner_fn(
            f"**{bias}** — SMA(5) (${sma5:,.2f}) is "
            f"{'above' if spread >= 0 else 'below'} SMA(15) (${sma15:,.2f}) "
            f"by ${abs(spread):,.2f} ({spread_pct:+.3f}%)."
        )

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("SMA Spread", f"${spread:,.2f}", f"{spread_pct:+.3f}%")
        c2.metric("Price vs SMA(15)", f"${dist_sma15:,.2f}", f"{dist_sma15_pct:+.2f}%")

        vol_latest = float(latest["volume"])
        vol_avg15 = float(latest["vol_sma_15"])
        vol_ratio = (vol_latest / vol_avg15) if vol_avg15 > 0 else 0.0
        c3.metric("Volume vs 15-Candle Avg", f"{vol_ratio:.2f}x", _fmt_vol(vol_latest))

        recent_15 = sig_df.tail(15)
        hi_15 = float(recent_15["high_price"].max())
        lo_15 = float(recent_15["low_price"].min())
        range_pos = (
            ((close - lo_15) / (hi_15 - lo_15) * 100) if hi_15 > lo_15 else 50.0
        )
        c4.metric(
            "15-Candle Range Position",
            f"{range_pos:.0f}%",
            f"${lo_15:,.2f} – ${hi_15:,.2f}",
        )

        st.markdown("#### Price vs Moving Averages (Last 60 Candles)")
        chart_df = sig_df.tail(60).set_index("minute")[
            ["close_price", "sma_5", "sma_15"]
        ]
        chart_df.columns = ["Close Price", "SMA(5)", "SMA(15)"]
        import altair as _alt_ma
        _ma_plot_df = chart_df.reset_index()
        _x_col = _ma_plot_df.columns[0]
        _ma_long = _ma_plot_df.melt(_x_col, var_name='Series', value_name='Value').dropna()
        st.altair_chart(
            _alt_ma.Chart(_ma_long).mark_line(strokeWidth=2).encode(
                x=_alt_ma.X(f'{_x_col}:T', title=None),
                y=_alt_ma.Y('Value:Q', scale=_alt_ma.Scale(zero=False), title=None),
                color=_alt_ma.Color('Series:N', legend=_alt_ma.Legend(orient='bottom', title=None)),
                tooltip=[_x_col, 'Series', _alt_ma.Tooltip('Value:Q', format=',.2f')],
            ).properties(height=300).interactive(),
            width='stretch',
        )

        st.markdown("#### Recent SMA Crossovers")
        cross_df = sig_df.dropna(subset=["sma_5", "sma_15"]).copy()
        cross_df["above"] = cross_df["sma_5"] > cross_df["sma_15"]
        cross_df["prev_above"] = cross_df["above"].shift(1)
        crossovers = cross_df[
            cross_df["prev_above"].notna()
            & (cross_df["above"] != cross_df["prev_above"])
        ].copy()

        if crossovers.empty:
            st.caption("No SMA(5) / SMA(15) crossovers found in the current window.")
        else:
            crossovers["Signal"] = crossovers["above"].map(
                {True: "Bullish Cross ↑", False: "Bearish Cross ↓"}
            )
            display_cross = (
                crossovers.tail(10)
                .sort_values("minute", ascending=False)[
                    ["minute", "Signal", "close_price", "sma_5", "sma_15", "spread_pct"]
                ]
                .rename(
                    columns={
                        "minute": "Time (UTC)",
                        "close_price": "Price ($)",
                        "sma_5": "SMA(5)",
                        "sma_15": "SMA(15)",
                        "spread_pct": "Spread %",
                    }
                )
            )
            st.dataframe(display_cross, width="stretch", hide_index=True)

# --- Tab 4: Signals ---
with tab_signals:
    st.subheader("Rolling Returns & Volatility")
    sig_ret = df.copy()
    sig_ret["return_pct"] = sig_ret["close_price"].pct_change() * 100
    sig_ret["volatility_15"] = sig_ret["return_pct"].rolling(15).std()


    if True:
        st.markdown("#### Return % (Last 60 Candles)")
        st.line_chart(
            sig_ret.tail(60).set_index("minute")[["return_pct"]],
            width="stretch",
        )
    if True:
        st.markdown("#### 15-Candle Rolling Volatility % (Last 60 Candles)")
        st.line_chart(
            sig_ret.tail(60).set_index("minute")[["volatility_15"]],
            width="stretch",
        )


with tab_signals:
    st.divider()
    st.subheader("🤖 Real-Time AI Anomaly Detection")
    _anom_df = detect_anomalies_iso(df) if "df" in locals() and isinstance(df, pd.DataFrame) else pd.DataFrame()
    if _anom_df.empty:
        st.info("Need at least 20 candles to run real-time anomaly detection.")
    else:
        _latest = _anom_df.iloc[-1]
        _flagged = _anom_df[_anom_df["is_anomaly"]].sort_values("minute", ascending=False)
        _a1, _a2, _a3 = st.columns(3)
        _a1.metric("Latest Candle Status", "🚨 Anomaly" if _latest["is_anomaly"] else "✅ Normal")
        _a2.metric("Anomalies Flagged", f"{len(_flagged)} / {len(_anom_df)}")
        _a3.metric("Latest Anomaly Score", f"{_latest['anomaly_score']:.3f}")

        if not _flagged.empty:
            _disp = _flagged[["minute", "close_price", "volume", "return_pct", "anomaly_score"]].head(5).copy()
            _disp.columns = ["Timestamp", "Close Price", "Volume", "Return %", "Score"]
            st.dataframe(_disp, width="stretch", hide_index=True)
        else:
            st.success("No unusual price or volume spikes detected in the current window.")


with tab_decision:
    st.divider()
    st.subheader("🧠 Short-Term Regime Classifier")
    _reg = predict_regime_rf(df) if "df" in locals() and isinstance(df, pd.DataFrame) else None
    if _reg is None:
        st.info("Need at least 40 candles with mixed price movement to train the regime classifier.")
    else:
        _badge = "🟢" if _reg["regime"] == "Trending Up" else ("🔴" if _reg["regime"] == "Trending Down" else "🟡")
        _r1, _r2, _r3 = st.columns(3)
        _r1.metric(f"Next {_reg['horizon']} Candles", f"{_badge} {_reg['regime']}")
        _r2.metric("Model Confidence", f"{_reg['confidence']:.1f}%")
        _r3.metric("Training Window", f"{len(df)} candles")
        st.caption(
            "Class probabilities: "
            + " · ".join(f"**{k}**: {v:.1f}%" for k, v in sorted(_reg["probs"].items(), key=lambda x: -x[1]))
        )


with tab_charts:
    st.divider()
    st.markdown(
        """
        <style>
        .ai-brief-card {
            background-color: #16171b;
            border: 1px solid #2e303a;
            border-radius: 10px;
            padding: 18px 20px;
            margin-top: 6px;
            margin-bottom: 12px;
        }
        .ai-brief-header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            flex-wrap: wrap;
            gap: 8px;
            margin-bottom: 14px;
        }
        .ai-brief-title {
            font-size: 1.15rem;
            font-weight: 600;
            color: #fafafa;
            margin: 0;
        }
        .ai-brief-badge {
            background-color: #262730;
            color: #c9cdd4;
            border: 1px solid #3a3d4a;
            padding: 3px 10px;
            border-radius: 999px;
            font-size: 0.74rem;
            font-weight: 500;
        }
        .ai-brief-pills {
            display: flex;
            flex-wrap: wrap;
            gap: 8px;
            margin-bottom: 14px;
        }
        .ai-pill {
            background-color: #262730;
            border: 1px solid #343742;
            border-radius: 6px;
            padding: 5px 11px;
            font-size: 0.83rem;
            color: #d6d9e0;
        }
        .ai-brief-body ul {
            margin: 0 0 10px 0;
            padding-left: 18px;
        }
        .ai-brief-body li {
            color: #e5e7eb;
            font-size: 0.92rem;
            line-height: 1.55;
            margin-bottom: 6px;
        }
        .ai-brief-sources {
            border-top: 1px solid #2e303a;
            padding-top: 10px;
            margin-top: 12px;
            font-size: 0.8rem;
            color: #9ca3af;
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 10px;
        }
        .ai-brief-sources a {
            color: #d6d9e0;
            background-color: #262730;
            border: 1px solid #3a3d4a;
            padding: 2px 8px;
            border-radius: 6px;
            text-decoration: none;
            font-size: 0.76rem;
        }
        .ai-brief-sources a:hover {
            border-color: #5c6173;
            color: #ffffff;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )

    if "df" in locals() and isinstance(df, pd.DataFrame) and len(df) >= 5:
        _sorted = df.sort_values("minute")
        _sym = (
            str(_sorted["symbol"].iloc[-1]) if "symbol" in _sorted.columns
            else (str(_sorted["product_id"].iloc[-1]) if "product_id" in _sorted.columns
            else (str(pair) if "pair" in locals() else "BTC-USD"))
        )
        _latest_p = float(_sorted["close_price"].iloc[-1])
        _start_p = float(_sorted["close_price"].iloc[0])
        _high_p = float(_sorted["high_price"].max())
        _low_p = float(_sorted["low_price"].min())
        _total_v = float(_sorted["volume"].sum())
        _avg_v = float(_sorted["volume"].mean())
        _pct_chg = ((_latest_p - _start_p) / _start_p * 100.0) if _start_p else 0.0
        _rng_pct = ((_high_p - _low_p) / _low_p * 100.0) if _low_p else 0.0
        _chg_color = "#26a69a" if _pct_chg >= 0 else "#ef5350"

        try:
            _btn_col1, _btn_col2 = st.columns([5, 1])
            with _btn_col2:
                if st.button("↻ Regenerate", key="regen_ai_brief", width="stretch"):
                    generate_market_brief.clear()
                    st.rerun()

            _brief_md, _sources, _gen_ts = generate_market_brief(
                _sym, _latest_p, _start_p, _high_p, _low_p, _total_v, _avg_v, _rng_pct, len(_sorted)
            )
            if _brief_md:
                import re
                _items = []
                for _line in _brief_md.splitlines():
                    _line = _line.strip()
                    if _line.startswith(("- ", "* ")):
                        _clean = _line[2:].strip()
                        _clean = re.sub(r"\*\*(.+?)\*\*", r"<strong style='color:#fafafa;'>\1</strong>", _clean)
                        _items.append(f"<li>{_clean}</li>")
                if not _items:
                    _items.append(f"<li>{_brief_md}</li>")
                _bullets_html = "<ul>" + "".join(_items) + "</ul>"

                if _sources:
                    _seen_src = set()
                    _unique_sources = []
                    for _s in _sources:
                        if _s["title"] not in _seen_src:
                            _seen_src.add(_s["title"])
                            _unique_sources.append(_s)
                    _links = "".join(
                        f'<a href="{s["uri"]}" target="_blank">{s["title"]}</a>'
                        for s in _unique_sources
                    )
                    _sources_html = f'<div class="ai-brief-sources"><strong>Sources:</strong> {_links}</div>'
                else:
                    _sources_html = '<div class="ai-brief-sources"><strong>Sources:</strong> <span>Candle data only</span></div>' 

                _card_html = f"""
                <div class="ai-brief-card">
                    <div class="ai-brief-header">
                        <div class="ai-brief-title">✨ Live AI Market Brief — {_sym}</div>
                        <div class="ai-brief-badge">● Live · Updated {_gen_ts}</div>
                    </div>
                    <div class="ai-brief-pills">
                        <div class="ai-pill">Close: <strong>${_latest_p:,.2f}</strong></div>
                        <div class="ai-pill">Window Change: <strong style="color:{_chg_color};">{_pct_chg:+.2f}%</strong></div>
                        <div class="ai-pill">Range: <strong>${_low_p:,.2f} – ${_high_p:,.2f}</strong></div>
                        <div class="ai-pill">Volume: <strong>{_fmt_vol(_total_v)}</strong></div>
                    </div>
                    <div class="ai-brief-body">
                        {_bullets_html}
                    </div>
                    {_sources_html}
                </div>
                """
                st.markdown(_card_html, unsafe_allow_html=True)
            else:
                st.caption("Add `GEMINI_API_KEY` in Streamlit Secrets to enable the Live AI Market Brief.")
        except Exception as _e:
            st.caption(f"Live AI brief temporarily unavailable: {_e}")


# --- Advanced Analytics Tabs (Charts, ML, Decision, Signals) ---
try:
    import numpy as _np
    import altair as _alt
    import plotly.graph_objects as _go
    from sklearn.linear_model import LinearRegression as _LR
    from sklearn.ensemble import RandomForestRegressor as _RF, GradientBoostingRegressor as _GB
    from sklearn.metrics import r2_score as _r2_score

    _adf = df.copy().sort_values("minute").reset_index(drop=True)
    if "close" not in _adf.columns and "close_price" in _adf.columns:
        _adf["close"] = _adf["close_price"].astype(float)

    if len(_adf) >= 30 and "close" in _adf.columns:
        st.markdown("---")
        st.subheader("📊 Advanced Market Analytics")

        # Technical Indicators
        _adf["MA20"] = _adf["close"].rolling(20).mean()
        _adf["MA50"] = _adf["close"].rolling(50).mean()

        _delta = _adf["close"].diff()
        _gain = _delta.clip(lower=0).rolling(14).mean()
        _loss = (-_delta.clip(upper=0)).rolling(14).mean()
        _rs = _gain / _loss.replace(0, _np.nan)
        _adf["RSI"] = 100 - (100 / (1 + _rs))

        _ema12 = _adf["close"].ewm(span=12, adjust=False).mean()
        _ema26 = _adf["close"].ewm(span=26, adjust=False).mean()
        _adf["MACD"] = _ema12 - _ema26
        _adf["Signal Line"] = _adf["MACD"].ewm(span=9, adjust=False).mean()

        _latest_ind = _adf[["minute", "RSI", "MACD", "Signal Line"]].tail(5).rename(columns={"minute": "Date"})

        def _autoscaled_line_chart(_df_wide, x_col, y_cols, height=300):
            _long = _df_wide[[x_col] + y_cols].melt(x_col, var_name="Series", value_name="Value").dropna()
            _chart = (
                _alt.Chart(_long)
                .mark_line(strokeWidth=2)
                .encode(
                    x=_alt.X(f"{x_col}:T", title=None),
                    y=_alt.Y("Value:Q", scale=_alt.Scale(zero=False), title=None),
                    color=_alt.Color("Series:N", legend=_alt.Legend(orient="bottom", title=None)),
                    tooltip=[x_col, "Series", _alt.Tooltip("Value:Q", format=",.2f")],
                )
                .properties(height=height)
                .interactive()
            )
            st.altair_chart(_chart, width="stretch")

        _tab_charts, _tab_ml, _tab_decision, _tab_signals = st.tabs(
            ["📈 Indicators", "🤖 ML Models", "🧠 Decision Engine", "🚦 Trading Signals"]
        )

        # --- TAB 1: Indicators ---
        with _tab_charts:
            st.subheader("Moving Averages")
            _autoscaled_line_chart(
                _adf.rename(columns={"close": "Close"}),
                "minute",
                ["Close", "MA20", "MA50"],
                height=320,
            )

            st.subheader("RSI Indicator")
            _autoscaled_line_chart(_adf, "minute", ["RSI"], height=240)

            st.subheader("MACD Indicator")
            _autoscaled_line_chart(
                _adf.rename(columns={"Signal Line": "Signal"}),
                "minute",
                ["MACD", "Signal"],
                height=240,
            )

            st.markdown("#### Latest Indicators")
            st.dataframe(_latest_ind, width="stretch", hide_index=True)

        # --- ML Training (shared between ML & Decision tabs) ---
        _mdf = _adf[["close"]].copy()
        _mdf["Target"] = _mdf["close"].shift(-1)
        _mdf["Lag1"] = _mdf["close"].shift(1)
        _mdf["Lag2"] = _mdf["close"].shift(2)
        _mdf["Lag3"] = _mdf["close"].shift(3)
        _mdf = _mdf.dropna().reset_index(drop=True)

        _best_model_name = "Linear Regression"
        _best_r2 = 0.0
        _pred_price = float(_adf["close"].iloc[-1])
        _ml_signal = "HOLD"

        if len(_mdf) >= 25:
            _features = ["close", "Lag1", "Lag2", "Lag3"]
            _X = _mdf[_features].values
            _y = _mdf["Target"].values
            _split = int(len(_mdf) * 0.8)
            _X_train, _X_test = _X[:_split], _X[_split:]
            _y_train, _y_test = _y[:_split], _y[_split:]

            _models = {
                "Linear Regression": _LR(),
                "Random Forest": _RF(n_estimators=100, random_state=42),
                "Gradient Boosting": _GB(n_estimators=100, random_state=42),
            }
            _scores = {}
            _preds_map = {}
            _latest_feat = _adf[["close"]].tail(4)["close"].values
            _latest_X = _np.array([[_latest_feat[-1], _latest_feat[-2], _latest_feat[-3], _latest_feat[-4]]])

            for _mname, _mobj in _models.items():
                _mobj.fit(_X_train, _y_train)
                _yp = _mobj.predict(_X_test)
                _scores[_mname] = float(_r2_score(_y_test, _yp))
                _preds_map[_mname] = _yp

            _best_model_name = max(_scores, key=_scores.get)
            _best_r2 = _scores[_best_model_name]
            _pred_price = float(_models[_best_model_name].predict(_latest_X)[0])
            _curr_p = float(_adf["close"].iloc[-1])
            _ml_signal = "BUY" if _pred_price > _curr_p * 1.0002 else ("SELL" if _pred_price < _curr_p * 0.9998 else "HOLD")

            # --- TAB 2: ML Models ---
            with _tab_ml:
                st.subheader("Model Performance")
                st.metric("Predicted Price", f"${_pred_price:,.2f}")
                st.write(f"Best Model: {_best_model_name}")
                st.write(f"R² Score: {_best_r2:.4f}")

                st.subheader("Model Comparison")
                _cmp_df = pd.DataFrame({"Model": list(_scores.keys()), "R2 Score": list(_scores.values())})
                _bar = (
                    _alt.Chart(_cmp_df)
                    .mark_bar(color="#60a5fa")
                    .encode(
                        x=_alt.X("Model:N", title=None),
                        y=_alt.Y("R2 Score:Q", title=None),
                        tooltip=["Model", _alt.Tooltip("R2 Score:Q", format=".4f")],
                    )
                    .properties(height=280)
                )
                st.altair_chart(_bar, width="stretch")

                st.subheader("Actual vs Predicted")
                _avp_df = pd.DataFrame({
                    "Index": range(len(_y_test)),
                    "Actual": _y_test,
                    "Predicted": _preds_map[_best_model_name],
                }).melt("Index", var_name="Series", value_name="Value")
                _avp_chart = (
                    _alt.Chart(_avp_df)
                    .mark_line(strokeWidth=2)
                    .encode(
                        x=_alt.X("Index:Q", title=None),
                        y=_alt.Y("Value:Q", scale=_alt.Scale(zero=False), title=None),
                        color=_alt.Color("Series:N", legend=_alt.Legend(orient="bottom", title=None)),
                        tooltip=["Index", "Series", _alt.Tooltip("Value:Q", format=",.2f")],
                    )
                    .properties(height=280)
                    .interactive()
                )
                st.altair_chart(_avp_chart, width="stretch")

                st.markdown("#### Latest Indicators")
                st.dataframe(_latest_ind, width="stretch", hide_index=True)
        else:
            with _tab_ml:
                st.info("Need at least 30 candles to train ML comparison models.")

        # --- TAB 3: Decision Engine ---
        with _tab_decision:
            _last_rsi = float(_adf["RSI"].iloc[-1]) if _np.isfinite(_adf["RSI"].iloc[-1]) else 50.0
            _last_macd = float(_adf["MACD"].iloc[-1])
            _last_sig = float(_adf["Signal Line"].iloc[-1])

            _score = 0
            if _ml_signal == "BUY":
                _score += 2
            elif _ml_signal == "SELL":
                _score -= 2
            if _last_rsi < 35:
                _score += 1
            elif _last_rsi > 65:
                _score -= 1
            if _last_macd > _last_sig:
                _score += 1
            else:
                _score -= 1

            _last_ma20 = _adf["MA20"].iloc[-1]
            _last_ma50 = _adf["MA50"].iloc[-1]
            if _np.isfinite(_last_ma20) and _np.isfinite(_last_ma50):
                if _last_ma20 > _last_ma50:
                    _score += 1
                elif _last_ma20 < _last_ma50:
                    _score -= 1

            _final_decision = "BUY" if _score >= 2 else ("SELL" if _score <= -2 else "HOLD")
            _confidence = min(100, int(50 + abs(_score) * 12))
            _dec_color = "#ef4444" if _final_decision == "SELL" else ("#22c55e" if _final_decision == "BUY" else "#eab308")

            st.subheader("🧠 Final Decision Engine")
            st.markdown(
                f"""
                <div style="background:#131722; border:1px solid #2a2e39; border-radius:12px; padding:24px; margin-bottom:20px;">
                    <div style="font-size:2rem; font-weight:700; margin-bottom:12px; color:#ffffff;">
                        Final Decision: <span style="color:{_dec_color};">{_final_decision}</span>
                    </div>
                    <div style="font-size:1.05rem; line-height:2; color:#b2b5be;">
                        Regression: <span style="font-weight:600; color:{_dec_color};">{_final_decision}</span><br>
                        ML Signal: <span style="font-weight:600; color:{_dec_color};">{_ml_signal}</span><br>
                        Confidence: <span style="font-weight:600; color:#ffffff;">{_confidence / 100:.2f}</span><br>
                        Score: <span style="font-weight:600; color:#ffffff;">{_score}</span>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

            _fig_gauge = _go.Figure(_go.Indicator(
                mode="gauge+number",
                value=_confidence,
                title={"text": "Confidence", "font": {"size": 18, "color": "#b2b5be"}},
                number={"font": {"size": 64, "color": "#ffffff"}},
                gauge={
                    "axis": {"range": [0, 100], "tickwidth": 1, "tickcolor": "#5d606b", "tickvals": [0, 20, 40, 60, 80, 100]},
                    "bar": {"color": _dec_color, "thickness": 0.3},
                    "bgcolor": "rgba(255,255,255,0.05)",
                    "borderwidth": 0,
                },
            ))
            _fig_gauge.update_layout(
                autosize=True, template="plotly_dark",
                paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                height=320, margin=dict(l=30, r=30, t=40, b=20),
            )
            st.plotly_chart(_fig_gauge, width="stretch", config={"displayModeBar": False})

            st.markdown("#### Latest Indicators")
            st.dataframe(_latest_ind, width="stretch", hide_index=True)

        # --- TAB 4: Trading Signals ---
        with _tab_signals:
            st.subheader("Trading Signals")
            _sdf = _adf[["minute", "close", "MA20", "MA50"]].copy()
            _sdf["Signal"] = _np.where(
                _sdf["MA20"] > _sdf["MA50"], "BUY",
                _np.where(_sdf["MA20"] < _sdf["MA50"], "SELL", "HOLD")
            )
            st.dataframe(
                _sdf.tail(10).rename(columns={"minute": "Date", "close": "Close"}),
                width="stretch",
                hide_index=True,
            )
            _latest_sig = str(_sdf["Signal"].iloc[-1])
            if _latest_sig == "BUY":
                _bg, _border, _color, _label = "rgba(16,185,129,0.10)", "#10b981", "#34d399", "BUY"
            elif _latest_sig == "SELL":
                _bg, _border, _color, _label = "rgba(239,68,68,0.10)", "#ef4444", "#f87171", "SELL"
            else:
                _bg, _border, _color, _label = "rgba(245,158,11,0.10)", "#f59e0b", "#fbbf24", "HOLD"

            st.markdown(
                f"""
                <style>
                @keyframes sigDotPulse {{
                    0%, 100% {{ opacity: 1; transform: scale(1); }}
                    50% {{ opacity: 0.45; transform: scale(0.85); }}
                }}
                .sig-mini {{
                    display: flex;
                    align-items: center;
                    gap: 10px;
                    background: {_bg};
                    border: 1px solid {_border}66;
                    border-radius: 8px;
                    padding: 12px 16px;
                    margin: 10px 0 16px 0;
                    font-size: 0.95rem;
                    font-weight: 600;
                    letter-spacing: 0.04em;
                    color: {_color};
                }}
                .sig-mini-dot {{
                    width: 8px;
                    height: 8px;
                    border-radius: 50%;
                    background: {_color};
                    animation: sigDotPulse 2s ease-in-out infinite;
                }}
                </style>
                <div class="sig-mini">
                    <div class="sig-mini-dot"></div>
                    <span>{_label}</span>
                </div>
                """,
                unsafe_allow_html=True,
            )

            st.markdown("#### Latest Indicators")
            st.dataframe(_latest_ind, width="stretch", hide_index=True)
except Exception as _adv_err:
    st.caption(f"Advanced analytics skipped: {_adv_err}")
