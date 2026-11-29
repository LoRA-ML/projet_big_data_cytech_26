import streamlit as st
from modules.db_connection import get_connection, close_connection
from modules.sql_queries import fetch_data, fetch_filter_options, fetch_kpis

st.set_page_config(page_title="NYC Taxi Dashboard", layout="wide")


def main():
    st.title("Data Visualization Dashboard")

    conn = get_connection()
    if conn is None:
        st.error("Failed to connect to the database. Check your .env MySQL settings.")
        return
    close_connection(conn)

    # Sidebar filters
    st.sidebar.header("Filters")
    period = st.sidebar.selectbox("Select Period", options=["All", "Last Month", "Last Quarter", "Last Year"])
    options = fetch_filter_options()
    area = st.sidebar.selectbox("Select Area", options=options["areas"])
    payment_type = st.sidebar.selectbox("Select Payment Type", options=options["payment_types"])
    
    # Key Performance Indicators
    kpis = fetch_kpis(period, area, payment_type)
    st.header("Key Performance Indicators")
    col1, col2, col3 = st.columns(3)
    col1.metric("Total Rides", f"{kpis['total_rides']:,}")
    col2.metric("Average Fare", f"${kpis['average_fare']:.2f}")
    col3.metric("Total Revenue", f"${kpis['total_revenue']:,.2f}")

    # Filtered Data Overview
    data = fetch_data(period, area, payment_type)
    st.header("Data Overview")
    st.dataframe(data["by_area"], use_container_width=True)


if __name__ == "__main__":
    main()