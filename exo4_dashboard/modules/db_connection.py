"""
This module provides functions to establish and manage a connection to a MySQL database using SQLAlchemy. 
"""
import os
from pathlib import Path
from urllib.parse import quote_plus

import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.exc import SQLAlchemyError

# Load .env from project root (Projet-BigData-NYC-TLC/.env)
ROOT_ENV = Path(__file__).resolve().parents[2] / ".env"
if ROOT_ENV.exists():
    load_dotenv(ROOT_ENV)


def _build_db_url() -> str:
    db_url = os.getenv("DATABASE_URL")
    if db_url:
        return db_url

    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "3307")
    user = os.getenv("DB_ROOT_USER", "root")
    password = quote_plus(os.getenv("DB_ROOT_PASSWORD", ""))
    database = os.getenv("DB_DATABASE", "nyc_taxi_dw")
    return f"mysql+pymysql://{user}:{password}@{host}:{port}/{database}"


@st.cache_resource
def get_engine():
    """Creates and caches the SQLAlchemy engine for MySQL."""
    try:
        return create_engine(_build_db_url(), pool_pre_ping=True)
    except Exception as e:
        print(f"Error creating database engine: {e}")
        return None


def get_connection():
    """Establishes a connection to the MySQL database."""
    engine = get_engine()
    if engine is None:
        return None
    try:
        return engine.connect()
    except SQLAlchemyError as e:
        print(f"Error connecting to the database: {e}")
        return None


def close_connection(connection):
    """Closes the database connection."""
    if connection:
        connection.close()