
import streamlit as st
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from datetime import date

# Page configuration
st.set_page_config(
    page_title="Transactions Management - Node 0",
    page_icon="🗄️",
    layout="wide"
)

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

    # Record count
    with engine.connect() as connection:
        total_records = connection.execute(
            text("SELECT COUNT(*) FROM `transaction`")
        ).scalar()

    # Header row: title on the left, metric on the right
    header_left, header_right = st.columns([4, 1], vertical_alignment="bottom")

    with header_left:
        st.title("Transactions Management System")

    with header_right:
        st.metric("Total Transactions", f"{total_records:,}")

    # Green connection highlight
    st.success("Connected to Node 0 database!")

    # Show confirmation messages that survive a rerun
    if "flash" in st.session_state:
        st.success(st.session_state.pop("flash"))

    st.divider()

    # 50/50 layout: both halves mirror each other
    # (Streamlit automatically stacks the columns on narrow screens)
    read_col, manage_col = st.columns(2, gap="large")

    # ---------------------------------------------------------------
    # LEFT HALF: READ + SEARCH
    # ---------------------------------------------------------------
    with read_col:
        with st.container(height=620, border=True):
            st.subheader("📖 Read & Search Transactions")

            view_mode = st.segmented_control(
                "View mode:",
                ["View All", "Search"],
                default="View All"
            )
            if view_mode is None:
                view_mode = "View All"

            if view_mode == "View All":
                limit = st.selectbox(
                    "Number of records to display:",
                    [10, 25, 50, 100]
                )

                with engine.connect() as connection:
                    records = pd.read_sql(
                        text("SELECT * FROM `transaction` ORDER BY trans_id LIMIT :limit"),
                        connection,
                        params={"limit": limit}
                    )

                st.dataframe(
                    records,
                    width="stretch",
                    height=380,
                    hide_index=True
                )

            else:
                search_left, search_right = st.columns([1, 1])
                with search_left:
                    search_type = st.selectbox(
                        "Search by:",
                        ["Transaction ID", "Account ID"]
                    )
                with search_right:
                    search_value = st.number_input(
                        "Enter ID",
                        min_value=1,
                        step=1
                    )

                if st.button("Search", width="stretch"):
                    column = "trans_id" if search_type == "Transaction ID" else "account_id"

                    query = text(
                        f"SELECT * FROM `transaction` WHERE {column} = :search_value LIMIT 100"
                    )

                    with engine.connect() as connection:
                        st.session_state["search_results"] = pd.read_sql(
                            query,
                            connection,
                            params={"search_value": int(search_value)}
                        )
                    st.session_state["search_label"] = (
                        f"{search_type} = {int(search_value)}"
                    )

                if "search_results" in st.session_state:
                    results = st.session_state["search_results"]

                    if results.empty:
                        st.warning("No matching transactions found.")
                    else:
                        st.caption(f"Results for {st.session_state['search_label']}")
                        st.dataframe(
                            results,
                            width="stretch",
                            height=340,
                            hide_index=True
                        )
                else:
                    st.info("Enter an ID and click Search.")

    # ---------------------------------------------------------------
    # RIGHT HALF: CREATE / UPDATE / DELETE
    # ---------------------------------------------------------------
    with manage_col:
        with st.container(height=620, border=True):
            st.subheader("🛠️ Manage Transactions")

            action = st.segmented_control(
                "Action:",
                ["➕ Create", "✏️ Update", "🗑️ Delete"],
                default="➕ Create"
            )
            # Fall back to Create if the user deselects everything
            if action is None:
                action = "➕ Create"

            # ---------------- CREATE ----------------
            if action == "➕ Create":
                with engine.connect() as connection:
                    max_trans_id = connection.execute(
                        text("SELECT MAX(trans_id) FROM `transaction`")
                    ).scalar()
                next_trans_id = int(max_trans_id) + 1 if max_trans_id is not None else 1

                with st.form("create_transaction_form", clear_on_submit=True):
                    id_left, id_right = st.columns(2)
                    with id_left:
                        create_trans_id = st.number_input(
                            "Transaction ID",
                            min_value=1,
                            step=1,
                            value=next_trans_id
                        )
                    with id_right:
                        create_account_id = st.number_input(
                            "Account ID",
                            min_value=1,
                            step=1,
                            value=1
                        )

                    create_date = st.date_input(
                        "Transaction Date",
                        value=date.today()
                    )

                    amount_left, amount_right = st.columns(2)
                    with amount_left:
                        create_amount = st.number_input(
                            "Amount",
                            step=0.01,
                            format="%.2f"
                        )
                    with amount_right:
                        create_balance = st.number_input(
                            "Balance",
                            step=0.01,
                            format="%.2f"
                        )

                    create_submitted = st.form_submit_button(
                        "Create Transaction",
                        width="stretch"
                    )

                if create_submitted:
                    with engine.connect() as connection:
                        existing = connection.execute(
                            text("SELECT 1 FROM `transaction` WHERE trans_id = :trans_id"),
                            {"trans_id": int(create_trans_id)}
                        ).fetchone()

                    if existing is not None:
                        st.error(f"Transaction ID {int(create_trans_id)} already exists.")
                    else:
                        try:
                            with engine.begin() as connection:
                                connection.execute(
                                    text("""
                                        INSERT INTO `transaction`
                                            (trans_id, account_id, newdate, amount, balance)
                                        VALUES
                                            (:trans_id, :account_id, :newdate, :amount, :balance)
                                    """),
                                    {
                                        "trans_id": int(create_trans_id),
                                        "account_id": int(create_account_id),
                                        "newdate": create_date,
                                        "amount": float(create_amount),
                                        "balance": float(create_balance)
                                    }
                                )
                            st.session_state["flash"] = (
                                f"Transaction {int(create_trans_id)} created successfully."
                            )
                            st.rerun()
                        except Exception as e:
                            st.error("Failed to create transaction.")
                            st.code(str(e))

            # ---------------- UPDATE ----------------
            elif action == "✏️ Update":
                update_id = st.number_input(
                    "Transaction ID to update",
                    min_value=1,
                    step=1,
                    key="update_search_id"
                )

                if st.button("Load Transaction", width="stretch"):
                    with engine.connect() as connection:
                        loaded = pd.read_sql(
                            text("SELECT * FROM `transaction` WHERE trans_id = :trans_id"),
                            connection,
                            params={"trans_id": int(update_id)}
                        )

                    if loaded.empty:
                        st.session_state.pop("edit_record", None)
                        st.warning(f"Transaction {int(update_id)} not found.")
                    else:
                        st.session_state["edit_record"] = loaded.iloc[0].to_dict()

                edit_record = st.session_state.get("edit_record")

                if edit_record is not None:
                    edit_trans_id = int(edit_record["trans_id"])
                    st.caption(f"Editing transaction {edit_trans_id}")

                    with st.form(f"update_transaction_form_{edit_trans_id}"):
                        update_account_id = st.number_input(
                            "Account ID",
                            min_value=1,
                            step=1,
                            value=int(edit_record["account_id"])
                        )

                        edit_date = edit_record["newdate"]
                        update_date = st.date_input(
                            "Transaction Date",
                            value=edit_date if edit_date is not None else date.today()
                        )

                        amount_left, amount_right = st.columns(2)
                        with amount_left:
                            update_amount = st.number_input(
                                "Amount",
                                step=0.01,
                                format="%.2f",
                                value=float(edit_record["amount"])
                            )
                        with amount_right:
                            update_balance = st.number_input(
                                "Balance",
                                step=0.01,
                                format="%.2f",
                                value=float(edit_record["balance"])
                            )

                        update_submitted = st.form_submit_button(
                            "Save Changes",
                            width="stretch"
                        )

                    if update_submitted:
                        try:
                            with engine.begin() as connection:
                                connection.execute(
                                    text("""
                                        UPDATE `transaction`
                                        SET account_id = :account_id,
                                            newdate = :newdate,
                                            amount = :amount,
                                            balance = :balance
                                        WHERE trans_id = :trans_id
                                    """),
                                    {
                                        "account_id": int(update_account_id),
                                        "newdate": update_date,
                                        "amount": float(update_amount),
                                        "balance": float(update_balance),
                                        "trans_id": edit_trans_id
                                    }
                                )
                            st.session_state["flash"] = (
                                f"Transaction {edit_trans_id} updated successfully."
                            )
                            st.session_state.pop("edit_record", None)
                            st.rerun()
                        except Exception as e:
                            st.error("Failed to update transaction.")
                            st.code(str(e))

            # ---------------- DELETE ----------------
            else:
                delete_id = st.number_input(
                    "Transaction ID to delete",
                    min_value=1,
                    step=1,
                    key="delete_search_id"
                )

                with engine.connect() as connection:
                    delete_record = pd.read_sql(
                        text("SELECT * FROM `transaction` WHERE trans_id = :trans_id"),
                        connection,
                        params={"trans_id": int(delete_id)}
                    )

                if delete_record.empty:
                    st.warning(f"Transaction {int(delete_id)} not found.")
                else:
                    st.dataframe(
                        delete_record,
                        width="stretch",
                        height=90,
                        hide_index=True
                    )

                    confirm_delete = st.checkbox(
                        f"Confirm permanent delete of transaction {int(delete_id)}."
                    )

                    if st.button(
                        "Delete Transaction",
                        width="stretch",
                        disabled=not confirm_delete
                    ):
                        try:
                            with engine.begin() as connection:
                                connection.execute(
                                    text("DELETE FROM `transaction` WHERE trans_id = :trans_id"),
                                    {"trans_id": int(delete_id)}
                                )
                            st.session_state["flash"] = (
                                f"Transaction {int(delete_id)} deleted successfully."
                            )
                            st.rerun()
                        except Exception as e:
                            st.error("Failed to delete transaction.")
                            st.code(str(e))

except Exception as e:
    st.error("Unable to connect to Node 0 database.")
    st.code(str(e))
