# =====================================================================
# Outlet Matching Regional — Manual Review
# PM-parity structure (see openspec add-hk-outlet-matching Decision 8):
#   1. imports + set_page_config (MUST be first — Snowpark runtime)
#   2. DB constants via env_config
#   3. session / username helpers
#   4. LOADERS
#   5. refresh_data
#   6. FILTER helpers
#   7. WRITE helpers
#   8. UI helpers
#   9. main()
# =====================================================================

# === 1. IMPORTS ===
import json
from datetime import datetime

import pandas as pd
import streamlit as st

st.set_page_config(page_title="Outlet Matching Regional", layout="wide")

from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import current_timestamp, lit

from env_config import get_db_refs

# === 2. DB CONSTANTS ===
class _SafeJsonEncoder(json.JSONEncoder):
    def default(self, o):
        if hasattr(o, "isoformat"):
            return o.isoformat()
        return super().default(o)


DB = get_db_refs()
QUEUE_VIEW = f"{DB.APPS}.OUTLET_MATCHING.MANUAL_REVIEW_QUEUE_VW"
MASTER_VIEW = f"{DB.APPS}.OUTLET_MATCHING.OUTLETS_VW"
MASTER_TABLE = f"{DB.APPS}.OUTLET_MATCHING.MASTER_INOVA_ID"
MATCH_TABLE = f"{DB.APPS}.OUTLET_MATCHING.MATCHED_OUTLETS_DISTRIBUTORS"
AUDIT_TABLE = f"{DB.APPS}.OUTLET_MATCHING.MANUAL_REVIEW_AUDIT"

# === 3. SESSION / USERNAME HELPERS ===
def get_session():
    session = get_active_session()
    try:
        session.sql("USE WAREHOUSE SNOWPARK_OPT_WH").collect()
    except Exception:
        pass
    return session


def _snowflake_current_user() -> str:
    df = get_session().sql("SELECT CURRENT_USER() AS U").to_pandas()
    return str(df["U"].iloc[0]) if not df.empty else "UNKNOWN_USER"


@st.cache_data(ttl=600)
def _cached_snowflake_current_user() -> str:
    try:
        return _snowflake_current_user()
    except Exception:
        return "UNKNOWN_USER"


def load_current_username():
    try:
        email = getattr(st.user, "email", None)
        if email:
            return email
    except Exception:
        pass
    try:
        exp_user = getattr(st, "experimental_user", None)
        email = getattr(exp_user, "email", None) if exp_user else None
        if email:
            return email
    except Exception:
        pass
    return _cached_snowflake_current_user()


def _flash(level: str, message: str) -> None:
    st.session_state["flash"] = {"level": level, "message": message}
    getattr(st, level)(message)

# === 4. LOADERS ===
def load_queue(country: str) -> pd.DataFrame:
    """Review queue for country, cached in session state under queue_<country>."""
    key = f"queue_{country}"
    if key not in st.session_state:
        q = f"""SELECT * FROM {QUEUE_VIEW}
WHERE UPPER(SOURCE_COUNTRY_CODE) = '{country.upper()}'
ORDER BY REVIEW_STATUS, COALESCE(BEST_SCORE, -1) DESC, SOURCE_ACCOUNT_VOD"""
        st.session_state[key] = get_session().sql(q).to_pandas()
    return st.session_state[key]


@st.cache_data(ttl=300)
def load_countries() -> list[str]:
    q = f"""SELECT DISTINCT UPPER(COALESCE(SOURCE_COUNTRY_CODE, '')) AS C
FROM {QUEUE_VIEW} WHERE COALESCE(SOURCE_COUNTRY_CODE, '') <> '' ORDER BY C"""
    return get_session().sql(q).to_pandas()["C"].tolist()


def _get_master_source(country: str) -> str:
    """Return FQN of master outlet reference table for the given country."""
    return f"{DB.APPS}.OUTLET_MATCHING.OUTLETS_VW"


def load_masters(country: str, search: str) -> pd.DataFrame:
    source = _get_master_source(country)
    cols = "MASTER_INOVA_ID, INOVA_ID_CUSTOMER_CODE, INOVA_ID_CUSTOMER_NAME, INOVA_ID_CUSTOMER_ADDRESS, CITY, CHANNEL_LEVEL_1, CHANNEL_LEVEL_2, CHANNEL_LEVEL_3, COUNTRY"
    filters = [f"UPPER(COUNTRY) = '{country.upper()}'"]
    if search:
        s = search.replace("'", "''")
        filters.append(
            f"(MASTER_INOVA_ID ILIKE '%{s}%' OR "
            f"COALESCE(INOVA_ID_CUSTOMER_NAME, '') ILIKE '%{s}%' OR "
            f"COALESCE(INOVA_ID_CUSTOMER_ADDRESS, '') ILIKE '%{s}%')"
        )
    q = f"""SELECT {cols} FROM {source} WHERE {' AND '.join(filters)}
ORDER BY INOVA_ID_CUSTOMER_NAME, MASTER_INOVA_ID LIMIT 200"""
    return get_session().sql(q).to_pandas()


def load_matched(country: str) -> pd.DataFrame:
    """Read-only matched outlets for country (tab 2)."""
    q = f"""SELECT DISTRIBUTOR_CUSTOMER_ID, DISTRIBUTOR_CUSTOMER_NAME,
                   MASTER_INOVA_ID, INOVA_ID_CUSTOMER_NAME, INOVA_ID_CUSTOMER_ADDRESS,
                   CITY, CREATED_AT, CREATED_BY
FROM {MATCH_TABLE}
WHERE UPPER(COUNTRY) = '{country.upper()}' AND IS_DELETE = FALSE
ORDER BY DISTRIBUTOR_CUSTOMER_NAME"""
    return get_session().sql(q).to_pandas()


def load_summary(country: str) -> dict:
    """Reconciliation counts for country (tab 3)."""
    q = f"""SELECT
        COUNT(*) AS TOTAL,
        COUNT_IF(REVIEW_STATUS = 'PENDING') AS PENDING,
        COUNT_IF(REVIEW_STATUS = 'REVIEWED') AS REVIEWED,
        COUNT_IF(MATCH_TIER = 'POOR') AS POOR
    FROM {QUEUE_VIEW}
    WHERE UPPER(SOURCE_COUNTRY_CODE) = '{country.upper()}'"""
    r = get_session().sql(q).to_pandas().iloc[0]
    qm = f"""SELECT COUNT(*) AS C FROM {MATCH_TABLE}
WHERE UPPER(COUNTRY) = '{country.upper()}' AND IS_DELETE = FALSE"""
    matched = int(get_session().sql(qm).to_pandas().iloc[0]["C"])
    qa = f"""SELECT
        COUNT_IF(SOURCE_HK_ADDRESS_LINE_1 IS NOT NULL) AS ENRICHED,
        COUNT(*) AS TOTAL
    FROM {QUEUE_VIEW}
    WHERE UPPER(SOURCE_COUNTRY_CODE) = 'HK'"""
    a = get_session().sql(qa).to_pandas().iloc[0]
    return {
        "total": int(r["TOTAL"]), "pending": int(r["PENDING"]),
        "reviewed": int(r["REVIEWED"]), "poor": int(r["POOR"]),
        "matched": matched, "hk_enriched": int(a["ENRICHED"]),
    }

# === 5. REFRESH DATA ===
def refresh_data():
    """Clear stale per-country queue cache + country list so next render reloads."""
    for k in list(st.session_state.keys()):
        if k.startswith("queue_"):
            del st.session_state[k]
    load_countries.clear()

# === 6. FILTER HELPERS ===
def get_filtered_queue(df: pd.DataFrame, review_status: str, decision: str, match_tier: str, search: str) -> pd.DataFrame:
    filtered = df.copy()
    if review_status != "All":
        filtered = filtered[filtered["REVIEW_STATUS"] == review_status]
    if decision != "All":
        filtered = filtered[filtered["DECISION"] == decision]
    if match_tier != "All" and "MATCH_TIER" in filtered.columns:
        filtered = filtered[filtered["MATCH_TIER"] == match_tier]
    if search:
        s = search.lower()
        filtered = filtered[filtered.apply(lambda r: s in str(r.get("SOURCE_ACCOUNT_VOD", "")).lower()
                                                 or s in str(r.get("SOURCE_ACCOUNT_NAME", "")).lower()
                                                 or s in str(r.get("SOURCE_SHIP_TO_NAME", "")).lower()
                                                 or s in str(r.get("SOURCE_FULL_ADDRESS", "")).lower()
                                                 or s in str(r.get("CLOSEST_MASTER_INOVA_ID", "")).lower(), axis=1)]
    return filtered

# === 7. WRITE HELPERS ===
def _mapping_exists(account_vod: str, country: str) -> bool:
    q = f"""SELECT COUNT(*) FROM {MATCH_TABLE}
WHERE DISTRIBUTOR_CUSTOMER_ID = '{account_vod.replace(chr(39), chr(39)*2)}'
  AND UPPER(COUNTRY) = '{country.upper()}' AND IS_DELETE = FALSE"""
    return get_session().sql(q).collect()[0][0] > 0


def _next_master_id(country: str) -> str:
    prefix = country.upper()
    q = f"""WITH ids AS (
  SELECT TRY_TO_NUMBER(REGEXP_SUBSTR(MASTER_INOVA_ID, '[0-9]+$')) AS N
  FROM {MASTER_TABLE} WHERE UPPER(MASTER_INOVA_ID) LIKE '{prefix}%'
  UNION ALL
  SELECT TRY_TO_NUMBER(REGEXP_SUBSTR(MASTER_INOVA_ID, '[0-9]+$')) AS N
  FROM {MATCH_TABLE} WHERE UPPER(MASTER_INOVA_ID) LIKE '{prefix}%'
)
SELECT COALESCE(MAX(N), 0) + 1 FROM ids"""
    n = int(get_session().sql(q).collect()[0][0])
    return f"{prefix}{n:06d}"


def _build_match_row(country: str, row: dict, master: dict) -> dict:
    name = row.get("SOURCE_ACCOUNT_NAME") or row.get("SOURCE_SHIP_TO_NAME") or row["SOURCE_ACCOUNT_VOD"]
    return {
        "DISTRIBUTOR": f"MANUAL_FAISS_{country.upper()}",
        "MASTER_INOVA_ID": master["MASTER_INOVA_ID"],
        "INOVA_ID_CUSTOMER_CODE": master.get("INOVA_ID_CUSTOMER_CODE"),
        "INOVA_ID_CUSTOMER_NAME": master.get("INOVA_ID_CUSTOMER_NAME"),
        "INOVA_ID_CUSTOMER_ADDRESS": master.get("INOVA_ID_CUSTOMER_ADDRESS"),
        "DISTRIBUTOR_CUSTOMER_ID": row["SOURCE_ACCOUNT_VOD"],
        "DISTRIBUTOR_CUSTOMER_NAME": name,
        "DISTRIBUTOR_CUSTOMER_ADDRESS": row.get("SOURCE_FULL_ADDRESS"),
        "PROVINCE": "", "CITY": row.get("SOURCE_CITY"),
        "CHANNEL_LEVEL_1": master.get("CHANNEL_LEVEL_1"),
        "CHANNEL_LEVEL_2": master.get("CHANNEL_LEVEL_2"),
        "CHANNEL_LEVEL_3": master.get("CHANNEL_LEVEL_3"),
        "MASTER_FLAG": False, "IS_DELETE": False,
        "COUNTRY": country.upper(), "SHIPTOCODE": row["SOURCE_ACCOUNT_VOD"],
    }


def _insert_dict(session, table: str, row: dict, variant_cols: set = None):
    """Named-column INSERT via session.sql — avoids Snowpark type inference bugs."""
    cols = list(row.keys())
    cl = ", ".join(f'"{c}"' for c in cols)
    variant_cols = variant_cols or set()
    has_variant = any(c in variant_cols for c in cols)
    params = []
    projections = []
    for c in cols:
        v = row[c]
        if c in variant_cols:
            escaped = json.dumps(v, cls=_SafeJsonEncoder).replace("'", "''")
            projections.append(f"PARSE_JSON('{escaped}')")
        else:
            projections.append("?")
            params.append(v.isoformat() if isinstance(v, datetime) else v)
    template = f"INSERT INTO {table} ({cl}) SELECT {', '.join(projections)}" if has_variant else f"INSERT INTO {table} ({cl}) VALUES ({', '.join(projections)})"
    session.sql(template, params=params).collect()


def _insert_match(session, row: dict):
    username = load_current_username()
    row["CREATED_AT"] = datetime.utcnow()
    row["CREATED_BY"] = username
    _insert_dict(session, MATCH_TABLE, row)


def _audit(country: str, action: str, row: dict, sel_id: str, cre_id: str, payload: dict):
    session = get_session()
    record = {
        "REVIEW_ACTION": action,
        "SOURCE_OUTLET_KEY": row["SOURCE_OUTLET_KEY"],
        "SOURCE_ACCOUNT_VOD": row["SOURCE_ACCOUNT_VOD"],
        "SOURCE_ACCOUNT_NAME": row.get("SOURCE_ACCOUNT_NAME"),
        "SOURCE_FULL_ADDRESS": row.get("SOURCE_FULL_ADDRESS"),
        "SELECTED_MASTER_INOVA_ID": sel_id,
        "CREATED_MASTER_INOVA_ID": cre_id,
        "BEST_SCORE": row.get("BEST_SCORE"),
        "COUNTRY": country.upper(),
        "CREATED_AT": datetime.utcnow(),
        "CREATED_BY": load_current_username(),
        "REVIEW_PAYLOAD": payload,
    }
    _insert_dict(session, AUDIT_TABLE, record, variant_cols={"REVIEW_PAYLOAD"})


def accept_match(country: str, row: dict, master: dict, action: str):
    if _mapping_exists(row["SOURCE_ACCOUNT_VOD"], country):
        _flash("warning", "Already mapped.")
        return
    match = _build_match_row(country, row, master)
    s = get_session()
    _insert_match(s, match)
    _audit(country, action, row, master["MASTER_INOVA_ID"], None,
           {"selected_master": master, "match_row": match})
    _flash("success", f"Saved {master['MASTER_INOVA_ID']} for {row['SOURCE_ACCOUNT_VOD']} ({action})")
    refresh_data()


def create_master(country: str, row: dict):
    if _mapping_exists(row["SOURCE_ACCOUNT_VOD"], country):
        _flash("warning", "Already mapped.")
        return
    new_id = _next_master_id(country)
    s = get_session(); u = load_current_username()
    name = row.get("SOURCE_ACCOUNT_NAME") or row.get("SOURCE_SHIP_TO_NAME") or row["SOURCE_ACCOUNT_VOD"]
    addr = row.get("SOURCE_FULL_ADDRESS") or "NO ADDRESS"

    seed = {
        "MASTER_INOVA_ID": new_id, "DISTRIBUTOR_CUSTOMER_ID": row["SOURCE_ACCOUNT_VOD"],
        "DISTRIBUTOR_CUSTOMER_NAME": name, "DISTRIBUTOR_CUSTOMER_ADDRESS": addr,
        "COUNTRY": country.upper(),
        "CREATED_AT": datetime.utcnow(),
        "CREATED_BY": u,
    }
    _insert_dict(s, MASTER_TABLE, seed)

    match = _build_match_row(country, row, {
        "MASTER_INOVA_ID": new_id,
        "INOVA_ID_CUSTOMER_CODE": row["SOURCE_ACCOUNT_VOD"],
        "INOVA_ID_CUSTOMER_NAME": name, "INOVA_ID_CUSTOMER_ADDRESS": addr,
        "CHANNEL_LEVEL_1": None, "CHANNEL_LEVEL_2": None, "CHANNEL_LEVEL_3": None,
    })
    match["MASTER_FLAG"] = True
    _insert_match(s, match)

    _audit(country, "CREATE_NEW_MASTER", row, new_id, new_id,
           {"master_seed_row": seed, "match_row": match})
    _flash("success", f"Created {country.upper()} master {new_id} for {row['SOURCE_ACCOUNT_VOD']}")
    refresh_data()

# === 8. UI HELPERS ===
def render_master_search(country: str, review_row: dict):
    st.subheader("Search Existing Master Outlets")
    default_search = review_row.get("SOURCE_ACCOUNT_NAME") or review_row.get("SOURCE_SHIP_TO_NAME") or ""
    search_text = st.text_input(
        "Search by Master ID, name, or address",
        value=default_search,
        key="manual_master_search",
        label_visibility="visible",
        placeholder="Type to search existing master outlets...",
    )
    master_df = load_masters(country, search_text)

    if master_df.empty:
        st.info(f"No {country.upper()} master outlets found for current search.")
        return None, master_df

    master_df = master_df.copy()
    master_df["DISPLAY"] = master_df.apply(
        lambda r: f"{r['MASTER_INOVA_ID']} | {r['INOVA_ID_CUSTOMER_NAME']} | {r['INOVA_ID_CUSTOMER_ADDRESS']}",
        axis=1,
    )

    selected_display = st.selectbox("Select a master outlet", master_df["DISPLAY"].tolist())
    selected_master = master_df.loc[master_df["DISPLAY"] == selected_display].iloc[0].to_dict()

    display_df = master_df[[
        "MASTER_INOVA_ID",
        "INOVA_ID_CUSTOMER_NAME",
        "INOVA_ID_CUSTOMER_ADDRESS",
        "CITY",
        "CHANNEL_LEVEL_1",
    ]].reset_index(drop=True)

    table_event = st.dataframe(
        display_df,
        selection_mode="single-row",
        on_select="rerun",
        use_container_width=True,
        height=min(len(display_df) * 35 + 40, 400),
    )

    if hasattr(table_event, "selection") and table_event.selection.get("rows"):
        selected_master = master_df.iloc[table_event.selection["rows"][0]].to_dict()

    _master_id = selected_master.get("MASTER_INOVA_ID", "")
    if _master_id != st.session_state.get("_last_master_id"):
        st.session_state["_last_master_id"] = _master_id
        st.session_state["manual_master_id"] = _master_id
        st.session_state["manual_master_name"] = selected_master.get("INOVA_ID_CUSTOMER_NAME", "")
        st.session_state["manual_master_address"] = selected_master.get("INOVA_ID_CUSTOMER_ADDRESS", "")

    c1, c2, c3 = st.columns(3)
    with c1:
        st.text_input("Master ID", key="manual_master_id")
    with c2:
        st.text_input("Master Name", key="manual_master_name")
    with c3:
        st.text_input("Master Address", key="manual_master_address")
    return selected_master, master_df


def _pct(val):
    """Format a 0-100 score as percentage string. Old FAISS was 0-1 scale; Veeva MATCH_WEIGHTED_PCT is 0-100."""
    return f"{val:.1f}%" if val is not None else "N/A"


def _detail_table(data: dict):
    rows = [{"Field": k, "Value": v} for k, v in data.items()]
    st.data_editor(rows, hide_index=True, use_container_width=True, disabled=True)


def _render_flash() -> None:
    flash = st.session_state.pop("flash", None)
    if not flash:
        return
    level = flash.get("level", "info")
    message = flash.get("message", "")
    container = st.container()
    if level == "success":
        container.success(message)
    elif level == "warning":
        container.warning(message)
    elif level == "error":
        container.error(message)
    else:
        container.info(message)

# === 9. MAIN ===
def main():
    # ponytail: queue data stays lazy per-country (load_queue), no eager bulk load
    if "flash" not in st.session_state:
        st.session_state["flash"] = None
    if "_last_master_id" not in st.session_state:
        st.session_state["_last_master_id"] = None

    st.title("Outlet Matching Regional")
    st.caption("Source queue is surfaced through APPS.OUTLET_MATCHING.MANUAL_REVIEW_QUEUE_VW")

    _render_flash()

    available_countries = load_countries()
    if not available_countries:
        st.warning("No country values are currently available in the manual-review queue view.")
        return

    selected_country = st.sidebar.selectbox("Country", available_countries, index=0)
    st.sidebar.button("Refresh Data", on_click=refresh_data, use_container_width=True)

    top_col1, top_col2, top_col3 = st.columns([1, 1, 2])
    with top_col1:
        review_status = st.selectbox("Review Status", ["All", "PENDING", "REVIEWED"], index=1)
    with top_col2:
        decision = st.selectbox("Decision", ["All", "auto_match", "review_queue", "manual_required"])
    with top_col3:
        search_text = st.text_input("Search queue", placeholder="Account, outlet, address, suggested master")

    match_tier = st.sidebar.selectbox("Match Tier", ["All", "STRONG", "AVERAGE", "POOR"])

    tabs = st.tabs(["Unmatched & Review", "Matched Outlets", "Reconciliation Summary"])

    with tabs[1]:
        matched_df = load_matched(selected_country)
        if matched_df.empty:
            st.info(f"No matched outlets found for {selected_country.upper()}.")
        else:
            ms = st.text_input("Search matched outlets", placeholder="Distributor ID, name, or master ID")
            mdf = matched_df.copy()
            if ms:
                s = ms.lower()
                mdf = mdf[mdf.apply(lambda r: s in str(r.get("DISTRIBUTOR_CUSTOMER_ID", "")).lower()
                                            or s in str(r.get("DISTRIBUTOR_CUSTOMER_NAME", "")).lower()
                                            or s in str(r.get("MASTER_INOVA_ID", "")).lower(), axis=1)]
            st.caption(f"{len(mdf)} of {len(matched_df)} matched outlets (read-only)")

            def _f_ts(v):
                return v.isoformat() if hasattr(v, "isoformat") else v

            view = mdf[["DISTRIBUTOR_CUSTOMER_ID", "DISTRIBUTOR_CUSTOMER_NAME",
                        "MASTER_INOVA_ID", "INOVA_ID_CUSTOMER_NAME",
                        "INOVA_ID_CUSTOMER_ADDRESS", "CITY", "CREATED_AT", "CREATED_BY"]].copy()
            view["CREATED_AT"] = view["CREATED_AT"].apply(_f_ts)
            st.dataframe(view.reset_index(drop=True), use_container_width=True)

    with tabs[2]:
        s = load_summary(selected_country)
        row, row2 = st.columns(4), st.columns(4)
        row[0].metric("Total Queue", f"{s['total']:,}")
        row[1].metric("Pending", f"{s['pending']:,}")
        row[2].metric("Reviewed", f"{s['reviewed']:,}")
        row[3].metric("Poor / Manual", f"{s['poor']:,}")
        row2[0].metric("Matched", f"{s['matched']:,}")
        row2[1].metric("HK Addr Enriched", f"{s['hk_enriched']:,}")
        st.caption("Reconciliation: queue rows + MATCHED_OUTLETS_DISTRIBUTORS (IS_DELETE=FALSE).")

    with tabs[0]:
        all_queue = load_queue(selected_country)
        if all_queue.empty:
            st.info(f"No review rows found for {selected_country.upper()} with current filters.")
            return

        df = get_filtered_queue(all_queue, review_status, decision, match_tier, search_text)

        if df.empty:
            st.info(f"No review rows found for {selected_country.upper()} with current filters.")
            return

        display_cols = [c for c in [
            "SOURCE_ACCOUNT_VOD", "SOURCE_ACCOUNT_NAME", "SOURCE_SHIP_TO_NAME",
            "SOURCE_CITY", "SOURCE_HK_ADDRESS_LINE_1", "SOURCE_HK_DISTRICT",
            "CLOSEST_MASTER_INOVA_ID", "BEST_SCORE",
            "DECISION", "REVIEW_STATUS", "DISTINCT_SUGGESTED_MASTER_COUNT",
            "EXACT_DUPLICATE_COUNT", "MATCH_TIER",
        ] if c in df.columns]
        display_df = df[display_cols].copy()
        if "BEST_SCORE" in display_df.columns:
            display_df["BEST_SCORE"] = display_df["BEST_SCORE"].apply(_pct)
        st.dataframe(display_df.reset_index(drop=True), use_container_width=True)

        queue_options = df.apply(
            lambda r: f"{r['SOURCE_ACCOUNT_VOD']} | {r['SOURCE_ACCOUNT_NAME'] or r['SOURCE_SHIP_TO_NAME']} | {r['REVIEW_STATUS']}",
            axis=1,
        ).tolist()
        selected_label = st.selectbox("Select outlet for review", queue_options)
        selected_row = df.iloc[queue_options.index(selected_label)].to_dict()
        create_disabled = selected_row.get("REVIEW_STATUS") == "REVIEWED"
        if st.button("Create New Master", disabled=create_disabled):
            create_master(selected_country, selected_row)

        def v(r, k, d=None):
            return r.get(k, d)

        left_col, right_col = st.columns([1, 1])

        with left_col:
            st.subheader("Source Outlet")
            _detail_table({
                "Country": v(selected_row, "SOURCE_COUNTRY_CODE"),
                "Account VOD": v(selected_row, "SOURCE_ACCOUNT_VOD"),
                "Account Name": v(selected_row, "SOURCE_ACCOUNT_NAME"),
                "Ship-To Name": v(selected_row, "SOURCE_SHIP_TO_NAME"),
                "Full Address": v(selected_row, "SOURCE_FULL_ADDRESS"),
                "City": v(selected_row, "SOURCE_CITY"),
                "Decision": v(selected_row, "DECISION"),
                "Best Score": _pct(v(selected_row, "BEST_SCORE")),
                "Review Status": v(selected_row, "REVIEW_STATUS"),
                "Exact Duplicates": v(selected_row, "EXACT_DUPLICATE_COUNT"),
                "Suggested Masters": v(selected_row, "DISTINCT_SUGGESTED_MASTER_COUNT"),
            })

            is_poor = selected_row.get("MATCH_TIER") == "POOR"

            closest_master = None
            if selected_row.get("CLOSEST_MASTER_INOVA_ID"):
                closest_master = {
                    "MASTER_INOVA_ID": v(selected_row, "CLOSEST_MASTER_INOVA_ID"),
                    "INOVA_ID_CUSTOMER_CODE": v(selected_row, "CLOSEST_MASTER_CUSTOMER_CODE"),
                    "INOVA_ID_CUSTOMER_NAME": v(selected_row, "CLOSEST_MASTER_NAME_CURRENT") or v(selected_row, "CLOSEST_MATCH_NAME"),
                    "INOVA_ID_CUSTOMER_ADDRESS": v(selected_row, "CLOSEST_MASTER_ADDRESS_CURRENT") or v(selected_row, "CLOSEST_MATCH_ADDRESS"),
                    "CHANNEL_LEVEL_1": v(selected_row, "CLOSEST_MASTER_CHANNEL_LEVEL_1"),
                    "CHANNEL_LEVEL_2": v(selected_row, "CLOSEST_MASTER_CHANNEL_LEVEL_2"),
                    "CHANNEL_LEVEL_3": v(selected_row, "CLOSEST_MASTER_CHANNEL_LEVEL_3"),
                }

            if is_poor:
                with st.expander("Show closest match anyway", expanded=False):
                    st.subheader("Closest Match")
                    _detail_table({
                        "Master Inova ID": v(selected_row, "CLOSEST_MASTER_INOVA_ID"),
                        "Match Name": v(selected_row, "CLOSEST_MATCH_NAME"),
                        "Match Address": v(selected_row, "CLOSEST_MATCH_ADDRESS"),
                        "Current Master Name": v(selected_row, "CLOSEST_MASTER_NAME_CURRENT"),
                        "Current Master Address": v(selected_row, "CLOSEST_MASTER_ADDRESS_CURRENT"),
                    })
                st.caption("Closest match hidden for POOR-tier rows — use manual search instead.")
            else:
                st.subheader("Closest Match")
                _detail_table({
                    "Master Inova ID": v(selected_row, "CLOSEST_MASTER_INOVA_ID"),
                    "Match Name": v(selected_row, "CLOSEST_MATCH_NAME"),
                    "Match Address": v(selected_row, "CLOSEST_MATCH_ADDRESS"),
                    "Current Master Name": v(selected_row, "CLOSEST_MASTER_NAME_CURRENT"),
                    "Current Master Address": v(selected_row, "CLOSEST_MASTER_ADDRESS_CURRENT"),
                })

            accept_disabled = closest_master is None or selected_row.get("REVIEW_STATUS") == "REVIEWED" or is_poor
            if st.button("Accept Closest Match", type="primary", disabled=accept_disabled):
                accept_match(selected_country, selected_row, closest_master, "ACCEPT_CLOSEST")

            if selected_row.get("ACTIVE_MASTER_INOVA_ID"):
                st.info(f"Already mapped to {selected_row['ACTIVE_MASTER_INOVA_ID']}")

        with right_col:
            selected_master, _ = render_master_search(selected_country, selected_row)
            manual_disabled = selected_master is None or selected_row.get("REVIEW_STATUS") == "REVIEWED"
            if st.button("Save Manual Match", disabled=manual_disabled):
                m = {**selected_master}
                if st.session_state.get("manual_master_name"):
                    m["INOVA_ID_CUSTOMER_NAME"] = st.session_state["manual_master_name"]
                if st.session_state.get("manual_master_address"):
                    m["INOVA_ID_CUSTOMER_ADDRESS"] = st.session_state["manual_master_address"]
                accept_match(selected_country, selected_row, m, "SAVE_MANUAL_MATCH")


if __name__ == "__main__":
    main()