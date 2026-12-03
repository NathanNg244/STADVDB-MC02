
import streamlit as st
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# Page configuration
st.set_page_config(
    page_title="Transactions Management - Node 0",
    page_icon="🗄️",
    layout="wide"
)

st.title("Transactions Management System")
st.subheader("Node 0 - Central Database")

# Database connection
@st.cache_resource
def connect_db():
    connection_url = URL.create(
        drivername="mysql+pymysql",
        username=st.secrets["mysql"]["user"],
        password=st.secrets["mysql"]["password"],
        host=st.secrets["mysql"]["host"],
        port=int(st.secrets["mysql"]["port"]),
        database=st.secrets["mysql"]["database"]
    )
    return create_engine(connection_url, pool_pre_ping=True)

try:
    engine = connect_db()

    with engine.connect() as connection:
        connection.execute(text("SELECT 1"))

    st.success("Connected to Node 0 database!")

    # Record count
    with engine.connect() as connection:
        total_records = connection.execute(
            text("SELECT COUNT(*) FROM `transaction`")
        ).scalar()

    st.metric("Total Transactions", f"{total_records:,}")

    st.divider()

    # Search transactions
    st.subheader("Search Transactions")

    search_type = st.selectbox(
        "Search by:",
        ["Transaction ID", "Account ID"]
    )

    search_value = st.number_input(
        "Enter ID",
        min_value=1,
        step=1
    )

    if st.button("Search"):
        column = "trans_id" if search_type == "Transaction ID" else "account_id"

        query = text(
            f"SELECT * FROM `transaction` WHERE {column} = :search_value LIMIT 100"
        )

        with engine.connect() as connection:
            results = pd.read_sql(
                query,
                connection,
                params={"search_value": int(search_value)}
            )

        if results.empty:
            st.warning("No matching transactions found.")
        else:
            st.dataframe(results, use_container_width=True)

    st.divider()

    # View transactions
    st.subheader("View Transactions")

    limit = st.selectbox("Number of records to display:", [10, 25, 50, 100])

    with engine.connect() as connection:
        records = pd.read_sql(
            text("SELECT * FROM `transaction` ORDER BY trans_id LIMIT :limit"),
            connection,
            params={"limit": limit}
        )

    st.dataframe(records, use_container_width=True)

except Exception as e:
    st.error("Unable to connect to Node 0 database.")
    st.code(str(e))
