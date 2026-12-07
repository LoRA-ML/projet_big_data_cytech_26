"""
This module contains functions to fetch data from the database for the NYC TLC dashboard.
The data is fetched using SQLAlchemy and cached for performance.
"""
import pandas as pd
import streamlit as st
from sqlalchemy import text
from modules.db_connection import get_connection


def _build_filters(period: str, area: str, payment_type: str) -> tuple[str, dict]:
    clauses: list[str] = []
    params: dict = {}

    # Période : un mois "YYYY-MM" présent dans fact_trip, ou "All" (aucun filtre de date).
    # Filtre direct sur f.pickup_date_key (format YYYYMMDD, indexé) : plus rapide que via dim_date.
    if period and period != "All":
        year, month = (int(x) for x in period.split("-"))
        clauses.append("f.pickup_date_key BETWEEN :start_key AND :end_key")
        params["start_key"] = year * 10000 + month * 100 + 1
        params["end_key"] = year * 10000 + month * 100 + 31

    if area and area != "All":
        clauses.append("COALESCE(loc.zone_name, loc.borough, CAST(f.pickup_location_id AS CHAR)) = :area")
        params["area"] = area

    if payment_type and payment_type != "All":
        clauses.append("pt.payment_type_name = :payment_type")
        params["payment_type"] = payment_type

    # "1=1" évite un WHERE vide quand aucun filtre n'est actif
    return (" AND ".join(clauses) if clauses else "1=1"), params


def _base_joins() -> str:
    return """
        FROM fact_trip f
        JOIN dim_date d ON f.pickup_date_key = d.date_key
        LEFT JOIN dim_location loc ON f.pickup_location_id = loc.location_id
        JOIN dim_payment_type pt ON f.payment_type_key = pt.payment_type_key
    """

@st.cache_data(ttl=300)
def fetch_available_months() -> list[str]:
    """Returns the months present in fact_trip, formatted 'YYYY-MM'."""
    conn = get_connection()
    if conn is None:
        return []

    try:
        # pickup_date_key = YYYYMMDD -> division entière par 100 = YYYYMM
        months_df = pd.read_sql(
            text("""
                 SELECT DISTINCT f.pickup_date_key DIV 100 AS ym
                 FROM fact_trip f
                 ORDER BY ym ASC
                 """),
            conn,
        )
        return [f"{int(ym) // 100:04d}-{int(ym) % 100:02d}" for ym in months_df["ym"]]
    except Exception:
        return []
    finally:
        conn.close()

@st.cache_data(ttl=300)
def fetch_filter_options() -> dict[str, list[str]]:
    """Loads distinct zone names and payment type names from dimensions."""
    conn = get_connection()
    if conn is None:
        return {"areas": ["All"], "payment_types": ["All"]}

    try:
        zones_df = pd.read_sql(
            text("""
                SELECT DISTINCT COALESCE(zone_name, borough, CAST(location_id AS CHAR)) AS area_label
                FROM dim_location
                WHERE COALESCE(zone_name, borough, CAST(location_id AS CHAR)) IS NOT NULL
                ORDER BY area_label ASC
            """),
            conn,
        )
        payments_df = pd.read_sql(
            text("SELECT DISTINCT payment_type_name FROM dim_payment_type ORDER BY payment_type_name ASC"),
            conn,
        )

        areas = ["All"] + [str(x) for x in zones_df["area_label"].dropna().tolist()]
        payment_types = ["All"] + [str(x) for x in payments_df["payment_type_name"].dropna().tolist()]
        return {"areas": areas, "payment_types": payment_types}
    except Exception:
        return {"areas": ["All"], "payment_types": ["All"]}
    finally:
        conn.close()


@st.cache_data(ttl=300)
def fetch_kpis(period: str = "All", area: str = "All", payment_type: str = "All") -> dict:
    """Fetches summary KPIs from fact_trip matching the selected filters."""
    where_sql, params = _build_filters(period, area, payment_type)
    query = text(f"""
        SELECT
            COUNT(*) AS total_rides,
            COALESCE(AVG(f.fare_amount), 0) AS average_fare,
            COALESCE(SUM(f.total_amount), 0) AS total_revenue
        {_base_joins()}
        WHERE {where_sql}
    """)

    conn = get_connection()
    if conn is None:
        return {"total_rides": 0, "average_fare": 0.0, "total_revenue": 0.0}

    try:
        row = conn.execute(query, params).mappings().first()
        if not row:
            return {"total_rides": 0, "average_fare": 0.0, "total_revenue": 0.0}
        return {
            "total_rides": int(row["total_rides"] or 0),
            "average_fare": float(row["average_fare"] or 0.0),
            "total_revenue": float(row["total_revenue"] or 0.0),
        }
    finally:
        conn.close()


@st.cache_data(ttl=300)
def fetch_data(period: str = "All", area: str = "All", payment_type: str = "All") -> dict[str, pd.DataFrame]:
    """Fetches aggregated DataFrames from fact_trip for dashboard tables and charts."""
    where_sql, params = _build_filters(period, area, payment_type)

    by_area_query = text(f"""
        SELECT
            COALESCE(loc.zone_name, loc.borough, CAST(f.pickup_location_id AS CHAR)) AS area,
            COUNT(*) AS total_rides,
            AVG(f.fare_amount) AS average_fare,
            SUM(f.total_amount) AS total_revenue
        {_base_joins()}
        WHERE {where_sql}
        GROUP BY area
        ORDER BY total_rides DESC
        LIMIT 25
    """)

    over_time_query = text(f"""
        SELECT
            d.full_date AS trip_date,
            COUNT(*) AS total_rides,
            SUM(f.total_amount) AS total_revenue
        {_base_joins()}
        WHERE {where_sql}
        GROUP BY d.full_date
        ORDER BY d.full_date ASC
    """)

    by_payment_query = text(f"""
        SELECT
            pt.payment_type_name AS payment_type,
            COUNT(*) AS total_rides,
            SUM(f.total_amount) AS total_revenue
        {_base_joins()}
        WHERE {where_sql}
        GROUP BY pt.payment_type_name
        ORDER BY total_rides DESC
    """)

    conn = get_connection()
    if conn is None:
        empty = pd.DataFrame()
        return {"by_area": empty, "over_time": empty, "by_payment": empty}

    try:
        by_area = pd.read_sql(by_area_query, conn, params=params)
        over_time = pd.read_sql(over_time_query, conn, params=params)
        by_payment = pd.read_sql(by_payment_query, conn, params=params)
        return {
            "by_area": by_area,
            "over_time": over_time,
            "by_payment": by_payment,
        }
    finally:
        conn.close()