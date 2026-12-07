import streamlit as st
from modules.db_connection import get_connection, close_connection

st.set_page_config(page_title="NYC Taxi Dashboard", layout="wide")


def main():
    st.title("NYC Yellow Taxi – Data Warehouse")

    # Vérification de la connexion au Data Warehouse MySQL
    conn = get_connection()
    if conn is None:
        st.error("Failed to connect to the database. Check your .env MySQL settings.")
        return
    close_connection(conn)
    st.success("Connected to the MySQL Data Warehouse (nyc_taxi_dw).")

    st.markdown(
        """
        This dashboard explores the **NYC Yellow Taxi trip records** published monthly
        by the NYC Taxi & Limousine Commission (TLC).

        **Data pipeline**
        1. **Collection** – monthly Parquet files downloaded into the RustFS Data Lake
        2. **Validation** – Spark checks every trip against the TLC data dictionary
        3. **Integration** – valid trips are loaded into a MySQL star schema
        4. **Visualization** – this Streamlit app queries the Data Warehouse
        """
    )

    st.page_link("pages/dashboard.py", label="Open the dashboard", icon="📊")


if __name__ == "__main__":
    main()