import streamlit as st
from modules.db_connection import get_connection, close_connection
from modules.sql_queries import fetch_available_months, fetch_data, fetch_filter_options, fetch_kpis

def main():
    st.title("Dashboard")

    conn = get_connection()
    if conn is None:
        st.error("Failed to connect to the database. Check your .env MySQL settings.")
        return
    close_connection(conn)

    # Sidebar filters
    st.sidebar.header("Filters")
    # Périodes construites à partir des mois réellement chargés dans le Data Warehouse
    selected_period = st.sidebar.selectbox("Select Period", options=["All"] + fetch_available_months())
    
    options = fetch_filter_options()
    selected_area = st.sidebar.selectbox("Select Area", options=options["areas"])
    selected_payment = st.sidebar.selectbox("Select Payment Type", options=options["payment_types"])

    # KPIs
    kpis = fetch_kpis(selected_period, selected_area, selected_payment)
    col1, col2, col3 = st.columns(3)
    col1.metric(label="Total Rides", value=f"{kpis['total_rides']:,}")
    col2.metric(label="Average Fare", value=f"${kpis['average_fare']:.2f}")
    col3.metric(label="Total Revenue", value=f"${kpis['total_revenue']:,.2f}")

    # Visualizations
    data = fetch_data(selected_period, selected_area, selected_payment)
    st.subheader("Data Visualizations")

    by_area = data["by_area"]
    if not by_area.empty:
        st.bar_chart(by_area.set_index("area")["total_revenue"])
    else:
        st.info("No area data available for the selected filters.")

    over_time = data["over_time"]
    if not over_time.empty:
        st.line_chart(over_time.set_index("trip_date")["total_rides"])
    else:
        st.info("No time-series data available for the selected filters.")


if __name__ == "__main__":
    main()