
import sys
import tomllib
from pathlib import Path

import streamlit as st
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from datetime import date

# Shared helpers live at the repository root.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.replication import (  # noqa: E402
    NODE_LABELS,
    join_labels,
    replicate_write,
    transaction_lock,
)

# The node this app is centered on. Node 0 is the full copy, so its app reads
# Node 0 directly. Node 1 and Node 2 own one parity fragment each, so their
# apps read their own fragment plus the sibling fragment for the other half.
HOME_NODE = "node1"

# Page configuration
st.set_page_config(
    page_title=f"Transactions Management - {NODE_LABELS[HOME_NODE]}",
    page_icon="🗄️",
    layout="wide"
)

# Node 0 is the origin/full copy. Node 1 holds even trans_ids, Node 2 odd.
NODE_ORDER = ["node0", "node1", "node2"]

# Set to False to hide the node status banner
SHOW_NODE_BANNER = True

# Re-check node health automatically every N seconds (set to None to disable)
NODE_STATUS_REFRESH_SECONDS = 5

# Allowed transaction date range. The dataset spans 1993-2016, so the forms use
# explicit Year/Month/Day selects: Streamlit's calendar only lists a 20-year
# window around the selected date, which hides years outside that window.
MIN_TRANSACTION_DATE = date(1993, 1, 1)
MAX_TRANSACTION_DATE = date.today()

MONTH_NAMES = [
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
]


def render_date_selector(label, default_date, key_prefix):
    """Year/Month/Day selects covering the full allowed date range."""
    if default_date is None:
        default_date = date.today()

    years = list(range(MIN_TRANSACTION_DATE.year, MAX_TRANSACTION_DATE.year + 1))
    default_year = default_date.year if default_date.year in years else years[-1]

    st.markdown(f"**{label}**")
    year_col, month_col, day_col = st.columns([1.1, 1.7, 0.9])
    with year_col:
        year = st.selectbox(
            "Year",
            years,
            index=years.index(default_year),
            key=f"{key_prefix}_year"
        )
    with month_col:
        month = st.selectbox(
            "Month",
            list(range(1, 13)),
            index=default_date.month - 1,
            format_func=lambda m: MONTH_NAMES[m - 1],
            key=f"{key_prefix}_month"
        )
    with day_col:
        day = st.selectbox(
            "Day",
            list(range(1, 32)),
            index=min(default_date.day, 31) - 1,
            key=f"{key_prefix}_day"
        )
    return year, month, day


def build_transaction_date(year, month, day):
    """Combine the selects into a date, returning (date, error)."""
    try:
        selected = date(int(year), int(month), int(day))
    except ValueError:
        return None, (
            "Invalid date: that day does not exist in the selected month."
        )

    if selected < MIN_TRANSACTION_DATE or selected > MAX_TRANSACTION_DATE:
        return None, (
            f"Date must be between {MIN_TRANSACTION_DATE.isoformat()} "
            f"and {MAX_TRANSACTION_DATE.isoformat()}."
        )
    return selected, None


@st.cache_resource(show_spinner=False)
def build_engine(host, port, user, password, database):
    connection_url = URL.create(
        drivername="mysql+pymysql",
        username=user,
        password=password,
        host=host,
        port=int(port),
        database=database
    )
    return create_engine(
        connection_url,
        pool_pre_ping=True,
        pool_size=10,
        max_overflow=20,
        pool_timeout=30,
        connect_args={"connect_timeout": 5}
    )


def load_node_configs():
    # Read this app folder's secrets directly so the app works regardless of
    # the shell's current directory.
    secrets_path = (
        Path(__file__).resolve().parent / ".streamlit" / "secrets.toml"
    )
    if secrets_path.exists():
        with secrets_path.open("rb") as handle:
            data = tomllib.load(handle)
    else:
        data = st.secrets

    configs = {}
    for name in NODE_ORDER:
        if name in data:
            node = data[name]
            configs[name] = {
                "host": node["host"],
                "port": int(node["port"]),
                "user": node["user"],
                "password": node["password"],
                "database": node["database"]
            }
    return configs


def check_nodes():
    """Ping every configured node and keep the engines that respond."""
    configs = load_node_configs()
    status = {}
    engines = {}

    for name in NODE_ORDER:
        if name not in configs:
            status[name] = {"online": False, "error": "Not configured"}
            continue

        cfg = configs[name]
        try:
            engine = build_engine(
                cfg["host"],
                cfg["port"],
                cfg["user"],
                cfg["password"],
                cfg["database"]
            )
            with engine.connect() as connection:
                connection.execute(text("SELECT 1"))
            status[name] = {"online": True, "error": None}
            engines[name] = engine
        except Exception as e:
            status[name] = {"online": False, "error": str(e)}

    return status, engines


def render_node_banner(status, active_nodes):
    badges = []
    for name in NODE_ORDER:
        online = status[name]["online"]
        is_active = name in active_nodes

        if is_active and online:
            border = "2px solid #2e7d32"
            background = "rgba(46, 125, 50, 0.10)"
        elif is_active:
            # Highlighted node that is currently offline (for example, a
            # Node 1 app while Node 1 itself is down).
            border = "2px solid #c62828"
            background = "rgba(198, 40, 40, 0.08)"
        else:
            border = "1px solid rgba(128, 128, 128, 0.35)"
            background = "rgba(128, 128, 128, 0.08)"
        label = NODE_LABELS[name]

        color = "#2e7d32" if online else "#c62828"
        state = "ONLINE" if online else "OFFLINE"

        badges.append(
            f'<div style="flex:1 1 180px; display:flex; justify-content:space-between; '
            f'align-items:center; gap:10px; padding:10px 14px; border-radius:10px; '
            f'border:{border}; background:{background};">'
            f'<span style="font-weight:600;">{label}</span>'
            f'<span style="color:{color}; font-weight:700; font-size:0.78rem; '
            f'letter-spacing:0.04em;">● {state}</span>'
            f'</div>'
        )

    st.markdown(
        '<div style="display:flex; flex-wrap:wrap; gap:10px; margin:2px 0 10px;">'
        + "".join(badges)
        + "</div>",
        unsafe_allow_html=True
    )


def select_read_sources(node_status):
    """Choose the read sources for this app's home node.

    Returns ``(primary, fragments)``. When ``primary`` is set, it is the full
    copy to read from. Otherwise ``fragments`` are merged to form the full
    dataset.

    - Node 0 app: read Node 0 when online, else merge the fragments.
    - Node 1/Node 2 app: read both fragments (home first), because the home
      node only owns half the rows. If a fragment is down, fall back to the
      full copy on Node 0.
    """
    fragments = [
        name for name in ("node1", "node2") if node_status[name]["online"]
    ]

    if HOME_NODE == "node0":
        primary = "node0" if node_status["node0"]["online"] else None
    else:
        primary = (
            "node0"
            if node_status["node0"]["online"] and len(fragments) < 2
            else None
        )

    return primary, fragments


def active_nodes_for(node_status):
    """Nodes this app is currently reading from."""
    primary, fragments = select_read_sources(node_status)
    return ["node0"] if primary else fragments


def highlight_nodes_for(node_status):
    """Node(s) to highlight in the banner to identify this app.

    Node 0's app highlights its active read sources. The Node 1 and Node 2
    apps highlight only their central/home node so the three apps look
    different even when they read the same fragments.
    """
    if HOME_NODE == "node0":
        return active_nodes_for(node_status)
    return [HOME_NODE]


@st.fragment(
    run_every=f"{NODE_STATUS_REFRESH_SECONDS}s" if NODE_STATUS_REFRESH_SECONDS else None
)
def node_status_monitor():
    """Re-check every node and refresh the page when the active set changes."""
    latest_status, _ = check_nodes()
    latest_active = active_nodes_for(latest_status)
    latest_highlight = highlight_nodes_for(latest_status)

    if SHOW_NODE_BANNER:
        render_node_banner(latest_status, latest_highlight)

    # The active read set changed (a node came back or dropped out): rerun
    # with the new source.
    if st.session_state.get("active_nodes") != latest_active:
        st.session_state["active_nodes"] = latest_active
        st.rerun()


def scalar(engine, sql):
    with engine.connect() as connection:
        return connection.execute(text(sql)).scalar()


def read_df(engine, sql, params=None):
    with engine.connect() as connection:
        return pd.read_sql(text(sql), connection, params=params or {})


def fetch_all(limit):
    if primary:
        return read_df(
            engines["node0"],
            "SELECT * FROM `transaction` ORDER BY trans_id LIMIT :limit",
            {"limit": limit}
        )

    frames = [
        read_df(
            engines[name],
            "SELECT * FROM `transaction` ORDER BY trans_id LIMIT :limit",
            {"limit": limit}
        )
        for name in fragments
    ]
    if not frames:
        return pd.DataFrame()

    merged = pd.concat(frames, ignore_index=True)
    return merged.sort_values("trans_id").head(limit).reset_index(drop=True)


def fetch_search(column, value):
    sql = f"SELECT * FROM `transaction` WHERE {column} = :search_value LIMIT 100"
    params = {"search_value": value}

    if primary:
        return read_df(engines["node0"], sql, params)

    frames = [read_df(engines[name], sql, params) for name in fragments]
    if not frames:
        return pd.DataFrame()

    merged = pd.concat(frames, ignore_index=True)
    return merged.sort_values("trans_id").head(100).reset_index(drop=True)


def target_for(trans_id):
    """Where a transaction lives: Node 1 for even IDs, Node 2 for odd."""
    if primary:
        return "node0"
    return "node1" if int(trans_id) % 2 == 0 else "node2"


def get_write_engine(trans_id):
    target = target_for(trans_id)
    if not status[target]["online"]:
        raise RuntimeError(
            f"Transaction {int(trans_id)} belongs to {NODE_LABELS[target]}, "
            "which is currently offline."
        )
    return engines[target], NODE_LABELS[target]


def fetch_transaction(trans_id):
    engine, _ = get_write_engine(trans_id)
    return read_df(
        engine,
        "SELECT * FROM `transaction` WHERE trans_id = :trans_id",
        {"trans_id": int(trans_id)}
    )


def get_next_trans_id():
    if primary:
        max_id = scalar(engines["node0"], "SELECT MAX(trans_id) FROM `transaction`")
    else:
        values = [
            scalar(engines[name], "SELECT MAX(trans_id) FROM `transaction`")
            for name in fragments
        ]
        values = [value for value in values if value is not None]
        max_id = max(values) if values else None

    return int(max_id) + 1 if max_id is not None else 1


# ---------------------------------------------------------------------
# Check every node before rendering the page
# ---------------------------------------------------------------------
status, engines = check_nodes()
online_nodes = [name for name in NODE_ORDER if status[name]["online"]]

# Node 0 is the full copy; Node 1/Node 2 own one parity fragment each.
primary, fragments = select_read_sources(status)

header_left, header_right = st.columns([4, 1], vertical_alignment="bottom")

with header_left:
    st.title("Transactions Management System")
    st.caption(f"Home node: {NODE_LABELS[HOME_NODE]}")

if online_nodes:
    if primary:
        total_records = scalar(engines["node0"], "SELECT COUNT(*) FROM `transaction`")
    else:
        total_records = sum(
            scalar(engines[name], "SELECT COUNT(*) FROM `transaction`")
            for name in fragments
        )

    with header_right:
        st.metric("Total Transactions", f"{total_records:,}")
        if not primary and len(fragments) < 2:
            st.caption("Partial data")

# Banner with all three nodes; the central node is highlighted so the
# Node 0/1/2 apps are visually distinct.
highlighted_nodes = highlight_nodes_for(status)

if SHOW_NODE_BANNER:
    render_node_banner(status, highlighted_nodes)

if not online_nodes:
    st.error("Unable to connect to any node. All configured databases are offline.")
    with st.expander("Connection details"):
        for name in NODE_ORDER:
            st.code(f"{NODE_LABELS[name]}: {status[name]['error']}")
    st.stop()

if primary and HOME_NODE != "node0":
    offline = [
        NODE_LABELS[name]
        for name in ("node1", "node2")
        if not status[name]["online"]
    ]
    verb = "is" if len(offline) == 1 else "are"
    st.warning(
        f"{join_labels(offline)} {verb} offline — using the full copy on Node 0."
    )
elif not primary and not status["node0"]["online"]:
    used = " + ".join(NODE_LABELS[name] for name in fragments)
    if len(fragments) == 2:
        st.warning(
            f"Node 0 is offline — reads are merged from {used} "
            "(Node 1 = even IDs, Node 2 = odd IDs)."
        )
    else:
        st.warning(
            f"Node 0 and one fragment are offline — showing partial data "
            f"from {used} only."
        )

# Show confirmation messages that survive a rerun
if "flash" in st.session_state:
    st.success(st.session_state.pop("flash"))

st.divider()

# 50/50 layout: both halves mirror each other
read_col, manage_col = st.columns(2, gap="large")

# ---------------------------------------------------------------------
# LEFT HALF: READ + SEARCH
# ---------------------------------------------------------------------
with read_col:
    with st.container(height=620, border=True):
        st.subheader("Read & Search Transactions")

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

            records = fetch_all(limit)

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
                st.session_state["search_results"] = fetch_search(
                    column, int(search_value)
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

# ---------------------------------------------------------------------
# RIGHT HALF: CREATE / UPDATE / DELETE
# ---------------------------------------------------------------------
with manage_col:
    with st.container(height=620, border=True):
        st.subheader("Manage Transactions")

        action = st.segmented_control(
            "Action:",
            ["Create", "Update", "Delete"],
            default="Create"
        )
        if action is None:
            action = "Create"

        # ---------------- CREATE ----------------
        if action == "Create":
            next_trans_id = get_next_trans_id()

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

                create_year, create_month, create_day = render_date_selector(
                    "Transaction Date",
                    date.today(),
                    "create_date"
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
                create_date, create_date_error = build_transaction_date(
                    create_year, create_month, create_day
                )

                if create_date_error is not None:
                    st.error(create_date_error)
                else:
                    try:
                        write_engine, _ = get_write_engine(
                            int(create_trans_id)
                        )
                        with transaction_lock(
                            int(create_trans_id), status, engines
                        ):
                            existing = read_df(
                                write_engine,
                                "SELECT 1 FROM `transaction` WHERE trans_id = :trans_id",
                                {"trans_id": int(create_trans_id)}
                            )

                            if not existing.empty:
                                st.error(
                                    f"Transaction ID {int(create_trans_id)} "
                                    "already exists."
                                )
                            else:
                                applied = replicate_write(
                                    int(create_trans_id),
                                    """
                                        INSERT INTO `transaction`
                                            (trans_id, account_id, newdate, amount, balance)
                                        VALUES
                                            (:trans_id, :account_id, :newdate, :amount, :balance)
                                    """,
                                    {
                                        "trans_id": int(create_trans_id),
                                        "account_id": int(create_account_id),
                                        "newdate": create_date,
                                        "amount": float(create_amount),
                                        "balance": float(create_balance)
                                    },
                                    status,
                                    engines,
                                )
                                st.session_state["flash"] = (
                                    f"Transaction {int(create_trans_id)} created on "
                                    f"{join_labels(applied)}."
                                )
                                st.rerun()
                    except RuntimeError as e:
                        st.error(str(e))
                    except Exception as e:
                        st.error("Failed to create transaction.")
                        st.code(str(e))

        # ---------------- UPDATE ----------------
        elif action == "Update":
            update_id = st.number_input(
                "Transaction ID to update",
                min_value=1,
                step=1,
                key="update_search_id"
            )

            if st.button("Load Transaction", width="stretch"):
                try:
                    loaded = fetch_transaction(int(update_id))

                    if loaded.empty:
                        st.session_state.pop("edit_record", None)
                        st.warning(f"Transaction {int(update_id)} not found.")
                    else:
                        st.session_state["edit_record"] = loaded.iloc[0].to_dict()
                except RuntimeError as e:
                    st.session_state.pop("edit_record", None)
                    st.error(str(e))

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
                    update_year, update_month, update_day = render_date_selector(
                        "Transaction Date",
                        edit_date if edit_date is not None else date.today(),
                        f"update_date_{edit_trans_id}"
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
                    update_date, update_date_error = build_transaction_date(
                        update_year, update_month, update_day
                    )

                    if update_date_error is not None:
                        st.error(update_date_error)
                    else:
                        try:
                            with transaction_lock(
                                int(edit_trans_id), status, engines
                            ):
                                applied = replicate_write(
                                    edit_trans_id,
                                    """
                                        UPDATE `transaction`
                                        SET account_id = :account_id,
                                            newdate = :newdate,
                                            amount = :amount,
                                            balance = :balance
                                        WHERE trans_id = :trans_id
                                    """,
                                    {
                                        "account_id": int(update_account_id),
                                        "newdate": update_date,
                                        "amount": float(update_amount),
                                        "balance": float(update_balance),
                                        "trans_id": edit_trans_id
                                    },
                                    status,
                                    engines,
                                    lock_row=True,
                                )
                                st.session_state["flash"] = (
                                    f"Transaction {edit_trans_id} updated on "
                                    f"{join_labels(applied)}."
                                )
                                st.session_state.pop("edit_record", None)
                                st.rerun()
                        except RuntimeError as e:
                            st.error(str(e))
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

            try:
                delete_record = fetch_transaction(int(delete_id))
                delete_error = None
            except RuntimeError as e:
                delete_record = None
                delete_error = str(e)

            if delete_error is not None:
                st.error(delete_error)
            elif delete_record.empty:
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
                        with transaction_lock(int(delete_id), status, engines):
                            applied = replicate_write(
                                int(delete_id),
                                "DELETE FROM `transaction` WHERE trans_id = :trans_id",
                                {"trans_id": int(delete_id)},
                                status,
                                engines,
                                lock_row=True,
                            )
                            st.session_state["flash"] = (
                                f"Transaction {int(delete_id)} deleted from "
                                f"{join_labels(applied)}."
                            )
                            st.rerun()
                    except RuntimeError as e:
                        st.error(str(e))
                    except Exception as e:
                        st.error("Failed to delete transaction.")
                        st.code(str(e))
