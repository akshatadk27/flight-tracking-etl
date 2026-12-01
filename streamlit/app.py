import os
import streamlit as st
import pandas as pd
import psycopg2
import plotly.express as px
from datetime import datetime


# ============================================================
# PAGE CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="Real-Time Flight Tracking",
    page_icon="✈️",
    layout="wide"
)


# ============================================================
# LIGHT BLUE / WHITE UI WITH DARK TEXT
# ============================================================

st.markdown("""
<style>

    /* Main application background */
    .stApp {
        background-color: #f4f9ff;
        color: #111827;
    }

    /* General text */
    p, span, div, label {
        color: #111827;
    }

    /* Main title */
    .main-title {
        font-size: 36px;
        font-weight: 700;
        color: #123b63 !important;
        margin-bottom: 5px;
    }

    /* Subtitle */
    .subtitle {
        font-size: 16px;
        color: #374151 !important;
        margin-bottom: 25px;
    }

    /* Section headings */
    .section-title {
        font-size: 24px;
        font-weight: 600;
        color: #123b63 !important;
        margin-top: 25px;
        margin-bottom: 15px;
    }

    /* Streamlit buttons */
    .stButton button {
        color: #111827 !important;
        background-color: white !important;
        border: 1px solid #b8cfe3 !important;
        font-weight: 600;
    }

    .stButton button:hover {
        color: #123b63 !important;
        border-color: #123b63 !important;
    }

    /* Metric cards */
    div[data-testid="stMetric"] {
        background-color: white;
        border: 1px solid #d7e8f7;
        border-radius: 12px;
        padding: 15px;
        box-shadow: 0px 2px 8px rgba(0,0,0,0.05);
    }

    /* Metric labels */
    div[data-testid="stMetricLabel"] {
        color: #374151 !important;
    }

    div[data-testid="stMetricLabel"] * {
        color: #374151 !important;
    }

    /* Metric values */
    div[data-testid="stMetricValue"] {
        color: #123b63 !important;
    }

    div[data-testid="stMetricValue"] * {
        color: #123b63 !important;
    }

    /* Captions */
    .stCaption,
    div[data-testid="stCaptionContainer"] {
        color: #374151 !important;
    }

    /* Normal Streamlit text */
    .stMarkdown,
    .stMarkdown p,
    .stMarkdown span {
        color: #111827 !important;
    }

    /* Dataframe text */
    div[data-testid="stDataFrame"] {
        color: #111827 !important;
    }

    /* Alert / information boxes */
    div[data-testid="stAlert"] {
        color: #111827 !important;
    }

    div[data-testid="stAlert"] p {
        color: #111827 !important;
    }

</style>
""", unsafe_allow_html=True)


# ============================================================
# DATABASE CONFIGURATION
# ============================================================


DB_CONFIG = {
    "host": os.environ["DB_HOST"],
    "database": os.environ["DB_NAME"],
    "user": os.environ["DB_USER"],
    "password": os.environ["DB_PASSWORD"]
}


# ============================================================
# DATABASE CONNECTION
# ============================================================

@st.cache_resource
def get_connection():

    return psycopg2.connect(**DB_CONFIG)


# ============================================================
# LOAD DATA FROM DATABASE
# ============================================================

@st.cache_data(ttl=30)
def load_flight_data():

    query = """
        SELECT
            id,
            icao24,
            callsign,
            origin_country,
            longitude,
            latitude,
            altitude,
            velocity,
            heading,
            vertical_rate,
            on_ground,
            observed_at
        FROM flight_data
        ORDER BY observed_at ASC;
    """

    connection = get_connection()

    df = pd.read_sql_query(query, connection)

    return df


@st.cache_data(ttl=30)
def load_etl_records():

    query = """
        SELECT
            id,
            run_id,
            stage,
            icao24,
            callsign,
            origin_country,
            longitude,
            latitude,
            altitude,
            velocity,
            heading,
            vertical_rate,
            on_ground,
            observed_at
        FROM etl_run_records
        ORDER BY id ASC;
    """

    connection = get_connection()

    df = pd.read_sql_query(query, connection)

    return df


# ============================================================
# HEADER
# ============================================================

st.markdown(
    '<div class="main-title">✈️ Real-Time Flight Tracking & Airspace Intelligence</div>',
    unsafe_allow_html=True
)

st.markdown(
    '<div class="subtitle">'
    'Live flight data collected from OpenSky Network using Apache Airflow and stored in PostgreSQL.'
    '</div>',
    unsafe_allow_html=True
)


# ============================================================
# REFRESH BUTTON
# ============================================================

col_refresh, col_time = st.columns([1, 5])

with col_refresh:

    if st.button("🔄 Refresh Data"):

        st.cache_data.clear()

        st.rerun()

with col_time:

    st.write(
        f"Last dashboard refresh: **{datetime.now().strftime('%d %b %Y, %I:%M:%S %p')}**"
    )


# ============================================================
# LOAD DATABASE DATA
# ============================================================

try:

    flight_df = load_flight_data()
    etl_df = load_etl_records()

except Exception as e:

    st.error("Unable to connect to PostgreSQL.")

    st.code(str(e))

    st.stop()


# ============================================================
# CHECK DATA
# ============================================================

if flight_df.empty:

    st.warning("No flight data is available in the database yet.")

    st.stop()


# ============================================================
# LATEST AIRFLOW RUN
# ============================================================

latest_run_df = pd.DataFrame()

latest_run_id = None

if not etl_df.empty:

    latest_run_id = etl_df.iloc[-1]["run_id"]

    latest_run_df = etl_df[
        etl_df["run_id"] == latest_run_id
    ].copy()


# ============================================================
# ETL PIPELINE SUMMARY
# ============================================================

st.markdown(
    '<div class="section-title">🔄 ETL Pipeline Summary</div>',
    unsafe_allow_html=True
)

extract_count = 0
transform_count = 0
load_count = 0

if not latest_run_df.empty:

    extract_count = len(
        latest_run_df[
            latest_run_df["stage"] == "EXTRACT"
        ]
    )

    transform_count = len(
        latest_run_df[
            latest_run_df["stage"] == "TRANSFORM"
        ]
    )

    load_count = len(
        latest_run_df[
            latest_run_df["stage"] == "LOAD"
        ]
    )


col1, col2, col3 = st.columns(3)

with col1:

    st.metric(
        "📥 Extracted Records",
        extract_count
    )

with col2:

    st.metric(
        "⚙️ Transformed Records",
        transform_count
    )

with col3:

    st.metric(
        "📤 Loaded Records",
        load_count
    )


if latest_run_id:

    st.caption(
        f"Latest Airflow Run: `{latest_run_id}`"
    )


# ============================================================
# LATEST FLIGHT SNAPSHOT
# ============================================================

st.markdown(
    '<div class="section-title">🛰️ Latest Flight Snapshot</div>',
    unsafe_allow_html=True
)

if not latest_run_df.empty:

    latest_loaded = latest_run_df[
        latest_run_df["stage"] == "LOAD"
    ].copy()

    if not latest_loaded.empty:

        snapshot_count = len(latest_loaded)

        airborne_count = len(
            latest_loaded[
                latest_loaded["on_ground"] == False
            ]
        )

        grounded_count = len(
            latest_loaded[
                latest_loaded["on_ground"] == True
            ]
        )

        avg_speed = latest_loaded["velocity"].mean()

        avg_altitude = latest_loaded["altitude"].mean()

        c1, c2, c3, c4 = st.columns(4)

        with c1:

            st.metric(
                "✈️ Flights",
                snapshot_count
            )

        with c2:

            st.metric(
                "🛫 Airborne",
                airborne_count
            )

        with c3:

            st.metric(
                "🛬 Grounded",
                grounded_count
            )

        with c4:

            if pd.notna(avg_speed):

                st.metric(
                    "⚡ Avg Speed",
                    f"{avg_speed:.1f} m/s"
                )

            else:

                st.metric(
                    "⚡ Avg Speed",
                    "N/A"
                )


# ============================================================
# FLIGHT COUNT OVER TIME
# ============================================================

st.markdown(
    '<div class="section-title">📈 Flight Count Over Time</div>',
    unsafe_allow_html=True
)

time_df = flight_df.copy()

time_df["observed_at"] = pd.to_datetime(
    time_df["observed_at"]
)

time_df["time"] = time_df["observed_at"].dt.floor("5min")

flight_count_time = (
    time_df
    .groupby("time")
    .size()
    .reset_index(name="flight_count")
)

if not flight_count_time.empty:

    fig_time = px.line(
        flight_count_time,
        x="time",
        y="flight_count",
        markers=True,
        title="Number of Flight Records Over Time"
    )

    fig_time.update_layout(
        xaxis_title="Observation Time",
        yaxis_title="Number of Flight Records",
        plot_bgcolor="white",
        paper_bgcolor="white",
        font=dict(
            color="#111827"
        ),
        title_font=dict(
            color="#123b63",
            size=20
        ),
        xaxis=dict(
            title_font=dict(color="#111827"),
            tickfont=dict(color="#111827")
        ),
        yaxis=dict(
            title_font=dict(color="#111827"),
            tickfont=dict(color="#111827")
        )
    )

    st.plotly_chart(
        fig_time,
        use_container_width=True
    )


# ============================================================
# SPEED ANALYSIS
# ============================================================

st.markdown(
    '<div class="section-title">⚡ Speed Analysis</div>',
    unsafe_allow_html=True
)

speed_df = flight_df[
    flight_df["velocity"].notna()
].copy()

if not speed_df.empty:

    speed_df = (
        speed_df
        .sort_values("observed_at")
        .tail(30)
    )

    fig_speed = px.bar(
        speed_df,
        x="callsign",
        y="velocity",
        hover_data=[
            "origin_country",
            "observed_at"
        ],
        title="Flight Speed"
    )

    fig_speed.update_layout(
        xaxis_title="Flight Callsign",
        yaxis_title="Speed (m/s)",
        plot_bgcolor="white",
        paper_bgcolor="white",
        font=dict(
            color="#111827"
        ),
        title_font=dict(
            color="#123b63",
            size=20
        ),
        xaxis=dict(
            title_font=dict(color="#111827"),
            tickfont=dict(color="#111827")
        ),
        yaxis=dict(
            title_font=dict(color="#111827"),
            tickfont=dict(color="#111827")
        )
    )

    st.plotly_chart(
        fig_speed,
        use_container_width=True
    )

else:

    st.info("No speed data available.")


# ============================================================
# ALTITUDE ANALYSIS
# ============================================================

st.markdown(
    '<div class="section-title">🛫 Altitude Analysis</div>',
    unsafe_allow_html=True
)

altitude_df = flight_df[
    flight_df["altitude"].notna()
].copy()

if not altitude_df.empty:

    altitude_df = (
        altitude_df
        .sort_values("observed_at")
        .tail(30)
    )

    altitude_df["flight_record"] = range(
        1,
        len(altitude_df) + 1
    )

    fig_altitude = px.bar(
        altitude_df,
        x="flight_record",
        y="altitude",
        hover_data=[
            "callsign",
            "origin_country",
            "observed_at"
        ],
        title="Flight Altitude"
    )

    fig_altitude.update_layout(
        xaxis_title="Flight Record",
        yaxis_title="Altitude (meters)",
        plot_bgcolor="white",
        paper_bgcolor="white",
        font=dict(
            color="#111827"
        ),
        title_font=dict(
            color="#123b63",
            size=20
        ),
        xaxis=dict(
            title_font=dict(color="#111827"),
            tickfont=dict(color="#111827")
        ),
        yaxis=dict(
            title_font=dict(color="#111827"),
            tickfont=dict(color="#111827")
        )
    )

    st.plotly_chart(
        fig_altitude,
        use_container_width=True
    )

else:

    st.info("No altitude data available.")

# ============================================================
# TRAFFIC DENSITY
# ============================================================

st.markdown(
    '<div class="section-title">🗺️ Traffic Density</div>',
    unsafe_allow_html=True
)

density_df = flight_df[
    flight_df["latitude"].notna()
    & flight_df["longitude"].notna()
].copy()

if not density_df.empty:

    # Convert coordinates to numeric values
    density_df["latitude"] = pd.to_numeric(
        density_df["latitude"],
        errors="coerce"
    )

    density_df["longitude"] = pd.to_numeric(
        density_df["longitude"],
        errors="coerce"
    )

    # Remove invalid coordinates
    density_df = density_df.dropna(
        subset=["latitude", "longitude"]
    )

    if not density_df.empty:

        # Get latest observation time
        latest_time = density_df["observed_at"].max()

        latest_density = density_df[
            density_df["observed_at"] == latest_time
        ].copy()

        # If no records are found, use latest 50 records
        if latest_density.empty:
            latest_density = density_df.tail(50)

        # ----------------------------------------------------
        # FLIGHT MAP
        # ----------------------------------------------------

        fig_map = px.scatter_map(
            latest_density,
            lat="latitude",
            lon="longitude",
            hover_name="callsign",
            hover_data={
                "origin_country": True,
                "altitude": True,
                "velocity": True,
                "latitude": False,
                "longitude": False
            },
            zoom=6,
            center={
                "lat": 19.0760,
                "lon": 72.8777
            },
            height=500,
            title="Current Flight Traffic Around Mumbai Region",
            map_style="open-street-map"
        )

        # Make flight markers clearly visible
        fig_map.update_traces(
            marker=dict(
                size=12
            )
        )

        # Map layout
        fig_map.update_layout(
            margin={
                "r": 0,
                "t": 55,
                "l": 0,
                "b": 0
            },

            paper_bgcolor="white",

            font=dict(
                color="#111827"
            ),

            title_font=dict(
                color="#123b63",
                size=20
            )
        )

        st.plotly_chart(
            fig_map,
            use_container_width=True
        )

    else:

        st.warning(
            "Flight records were found, but valid latitude/longitude "
            "coordinates are not available."
        )

else:

    st.info("No location data available.")

# ============================================================
# AIRBORNE VS GROUNDED
# ============================================================


st.markdown(
    '<div class="section-title">🛬 Airborne vs Grounded</div>',
    unsafe_allow_html=True
)

if not latest_run_df.empty:

    grounded_df = latest_run_df[
        latest_run_df["stage"] == "LOAD"
    ].copy()

    if not grounded_df.empty:

        grounded_df["status"] = grounded_df[
            "on_ground"
        ].apply(
            lambda x: "Grounded" if x else "Airborne"
        )

        status_df = (
            grounded_df["status"]
            .value_counts()
            .reset_index()
        )

        status_df.columns = [
            "status",
            "count"
        ]

        fig_status = px.pie(
            status_df,
            names="status",
            values="count",
            hole=0.45,
            title="Airborne vs Grounded Flights"
        )

        fig_status.update_layout(
            paper_bgcolor="white",
            font=dict(
                color="#111827"
            ),
            title_font=dict(
                color="#123b63",
                size=20
            ),
            legend=dict(
                font=dict(
                    color="#111827"
                )
            )
        )

        st.plotly_chart(
            fig_status,
            use_container_width=True
        )

    else:

        st.info("No latest loaded flight records available.")

else:

    st.info("No ETL run information available.")


# ============================================================
# CURRENT FLIGHT DATA TABLE
# ============================================================

st.markdown(
    '<div class="section-title">📋 Latest Flight Records</div>',
    unsafe_allow_html=True
)

if not latest_run_df.empty:

    latest_table = latest_run_df[
        latest_run_df["stage"] == "LOAD"
    ].copy()

    if not latest_table.empty:

        display_columns = [
            "icao24",
            "callsign",
            "origin_country",
            "longitude",
            "latitude",
            "altitude",
            "velocity",
            "heading",
            "on_ground",
            "observed_at"
        ]

        display_columns = [
            col for col in display_columns
            if col in latest_table.columns
        ]

        st.dataframe(
            latest_table[display_columns],
            use_container_width=True,
            hide_index=True
        )


# ============================================================
# PROJECT INFORMATION
# ============================================================

st.markdown("---")

st.markdown(
    """
    ### 🔧 How this system works

    **OpenSky Network REST API**  
    ↓  
    **Apache Airflow** – Extract → Transform → Load  
    ↓  
    **PostgreSQL Database**  
    ↓  
    **Streamlit Dashboard**

    The dashboard displays flight information collected from the
    OpenSky Network for the Mumbai-region airspace and provides
    basic analysis of flight speed, altitude, traffic density,
    and airborne/grounded status.
    """
)
