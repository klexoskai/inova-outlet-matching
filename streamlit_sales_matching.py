import pandas as pd
import streamlit as st

from snowflake.snowpark.context import get_active_session

st.set_page_config(page_title="Sales Outlet Matching", layout="wide")

SALES_TABLE = "APPS.OUTLET_MATCHING.FACT_DISTRIBUTOR_SALES_HK_ENRICHED"
QUEUE_TABLE = "APPS.OUTLET_MATCHING.QUEUED_OUTLETS"
MATCH_TABLE = "APPS.OUTLET_MATCHING.MATCHED_OUTLETS_DISTRIBUTORS2"
MASTER_TABLE = "APPS.OUTLET_MATCHING.INOVA_MASTER"
TOP_MATCHES = 5


def get_session():
    return get_active_session()


def query_df(sql: str) -> pd.DataFrame:
    return get_session().sql(sql).to_pandas()


def execute(sql: str):
    get_session().sql(sql).collect()


def sql_text(value) -> str:
    if value is None or pd.isna(value):
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


@st.cache_data(ttl=60, show_spinner=False)
def load_queue_outlets() -> pd.DataFrame:
    return query_df(f"""
        SELECT
            SOURCE_OUTLET_KEY,
            SOURCE_ACCOUNT_VOD,
            SOURCE_ACCOUNT_NAME,
            SOURCE_FULL_ADDRESS
        FROM {QUEUE_TABLE}
        ORDER BY SOURCE_ACCOUNT_NAME, SOURCE_OUTLET_KEY
    """)


def load_queue_matches(source_outlet_key: str) -> pd.DataFrame:
    source_key = sql_text(source_outlet_key)
    return query_df(f"""
        WITH source AS (
            SELECT
                q.SOURCE_OUTLET_KEY,
                q.SOURCE_ACCOUNT_VOD,
                q.SOURCE_ACCOUNT_NAME,
                q.SOURCE_FULL_ADDRESS,
                s.NAME_VECTOR AS NAME_VEC,
                s.ADDRESS_VECTOR AS ADDRESS_VEC
            FROM {QUEUE_TABLE} q
            JOIN {SALES_TABLE} s
              ON TRIM(s.SHIP_TO_CODE) = TRIM(q.SOURCE_OUTLET_KEY)
            WHERE q.SOURCE_OUTLET_KEY = {source_key}
              AND s.NAME_VECTOR IS NOT NULL
              AND s.ADDRESS_VECTOR IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1
                  FROM {MATCH_TABLE} m
                  WHERE m.DISTRIBUTOR_CUSTOMER_ID = q.SOURCE_ACCOUNT_VOD
                    AND COALESCE(m.IS_DELETE, FALSE) = FALSE
              )
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY q.SOURCE_OUTLET_KEY
                ORDER BY s.SHIP_TO_NAME, s.SHIP_TO_ADDRESS_FULL
            ) = 1
        ), scored AS (
            SELECT
                s.SOURCE_OUTLET_KEY,
                s.SOURCE_ACCOUNT_VOD,
                s.SOURCE_ACCOUNT_NAME,
                s.SOURCE_FULL_ADDRESS,
                m.MASTER_INOVA_ID,
                m."ShipTo Name" AS INOVA_ID_CUSTOMER_NAME,
                m."ShipTo Combined" AS INOVA_ID_CUSTOMER_ADDRESS,
                VECTOR_COSINE_SIMILARITY(s.NAME_VEC, m.NAME_VECTOR) AS NAME_SCORE,
                VECTOR_COSINE_SIMILARITY(s.ADDRESS_VEC, m.ADDRESS_VECTOR) AS ADDRESS_SCORE
            FROM source s
            CROSS JOIN {MASTER_TABLE} m
            WHERE m.NAME_VECTOR IS NOT NULL
              AND m.ADDRESS_VECTOR IS NOT NULL
        ), ranked AS (
            SELECT
                scored.*,
                0.5 * NAME_SCORE + 0.5 * ADDRESS_SCORE AS MATCH_SCORE,
                ROW_NUMBER() OVER (
                    PARTITION BY SOURCE_OUTLET_KEY
                    ORDER BY 0.5 * NAME_SCORE + 0.5 * ADDRESS_SCORE DESC
                ) AS RN
            FROM scored
        )
        SELECT *
        FROM ranked
        WHERE RN <= {TOP_MATCHES}
        ORDER BY RN
    """)


def insert_sales_match(row: dict):
    execute(f"""
        INSERT INTO {MATCH_TABLE} (
            DISTRIBUTOR,
            MASTER_INOVA_ID,
            DISTRIBUTOR_CUSTOMER_ID,
            DISTRIBUTOR_CUSTOMER_NAME,
            DISTRIBUTOR_CUSTOMER_ADDRESS,
            COUNTRY,
            SHIPTOCODE,
            IS_DELETE,
            CREATED_AT,
            CREATED_BY
        ) SELECT
            'FACT_DISTRIBUTOR_SALES',
            {sql_text(row['MASTER_INOVA_ID'])},
            {sql_text(row['SOURCE_ACCOUNT_VOD'])},
            {sql_text(row['SOURCE_ACCOUNT_NAME'])},
            {sql_text(row['SOURCE_FULL_ADDRESS'])},
            'HK',
            {sql_text(row['SOURCE_ACCOUNT_VOD'])},
            FALSE,
            CURRENT_TIMESTAMP(),
            CURRENT_USER()
    """)


def create_new_master(row: dict):
    source_id = sql_text(row["SOURCE_ACCOUNT_VOD"])
    name = row.get("SOURCE_ACCOUNT_NAME") or row["SOURCE_ACCOUNT_VOD"]
    address = row.get("SOURCE_FULL_ADDRESS") or ""
    next_id = query_df(f"""
        SELECT COALESCE(
            MAX(TRY_TO_NUMBER(REGEXP_SUBSTR(MASTER_INOVA_ID, '[0-9]+$'))),
            0
        ) + 1 AS NEXT_ID
        FROM {MASTER_TABLE}
        WHERE UPPER(MASTER_INOVA_ID) LIKE 'HK%'
    """).iloc[0]["NEXT_ID"]
    master_id = f"HK{int(next_id):06d}"

    execute(f"""
        INSERT INTO {MASTER_TABLE} (
            MASTER_INOVA_ID,
            "ShipTo Name",
            "ShipTo Combined"
        ) VALUES (
            {sql_text(master_id)},
            {sql_text(name)},
            {sql_text(address)}
        )
    """)
    execute(f"""
        INSERT INTO {MATCH_TABLE} (
            DISTRIBUTOR,
            MASTER_INOVA_ID,
            DISTRIBUTOR_CUSTOMER_ID,
            DISTRIBUTOR_CUSTOMER_NAME,
            DISTRIBUTOR_CUSTOMER_ADDRESS,
            COUNTRY,
            SHIPTOCODE,
            MASTER_FLAG,
            IS_DELETE,
            CREATED_AT,
            CREATED_BY
        ) VALUES (
            'MANUAL_HK',
            {sql_text(master_id)},
            {source_id},
            {sql_text(name)},
            {sql_text(address)},
            'HK',
            {source_id},
            TRUE,
            FALSE,
            CURRENT_TIMESTAMP(),
            CURRENT_USER()
        )
    """)
    execute(f"""
        DELETE FROM {QUEUE_TABLE}
        WHERE SOURCE_OUTLET_KEY = {source_id}
    """)
    load_queue_outlets.clear()


def show_matches(matches: pd.DataFrame, selected_outlet: dict):
    if matches.empty:
        st.warning("No stored vectors or master candidates are available for this outlet.")
        return

    display = matches.drop(
        columns=["RN", "NAME_VEC", "ADDRESS_VEC"],
        errors="ignore",
    ).copy()
    for column in ["NAME_SCORE", "ADDRESS_SCORE", "MATCH_SCORE"]:
        if column in display:
            display[column] = (display[column] * 100).round(1)
    st.dataframe(display, use_container_width=True, hide_index=True)

    labels = matches.apply(
        lambda row: (
            f"{row['MASTER_INOVA_ID']} | "
            f"{row['INOVA_ID_CUSTOMER_NAME'] or ''} | "
            f"score: {row['MATCH_SCORE'] * 100:.1f}%"
        ),
        axis=1,
    ).tolist()
    selected_label = st.selectbox(
        "Select a suggested master outlet",
        labels,
        key=f"master_selection_{selected_outlet['SOURCE_OUTLET_KEY']}",
    )
    selected_row = matches.iloc[labels.index(selected_label)].to_dict()

    confirm_col, create_col = st.columns(2)
    with confirm_col:
        if st.button("Confirm match", key="confirm_sales_match", type="primary"):
            insert_sales_match(selected_row)
            load_queue_outlets.clear()
            st.success("Match saved.")
            st.rerun()
    with create_col:
        if st.button("Create new Inova master", key="create_sales_master"):
            create_new_master(selected_outlet)
            st.success("New Inova master created and outlet mapped.")
            st.rerun()


def main():
    st.title("Sales Outlet Matching")
    st.caption("Match incoming Hong Kong sales outlets to the Inova master outlet list")

    queue_outlets = load_queue_outlets()
    if queue_outlets.empty:
        st.info("No unmatched sales outlets are available.")
        return

    outlet_options = [None] + queue_outlets["SOURCE_OUTLET_KEY"].tolist()
    outlet_labels = {
        None: "Select an outlet...",
        **{
            row.SOURCE_OUTLET_KEY: (
                f"{row.SOURCE_OUTLET_KEY} | "
                f"{row.SOURCE_ACCOUNT_NAME or ''} | "
                f"{row.SOURCE_FULL_ADDRESS or ''}"
            )
            for row in queue_outlets.itertuples()
        },
    }
    selected_key = st.sidebar.selectbox(
        "Sales outlet",
        outlet_options,
        format_func=lambda key: outlet_labels[key],
        key="sales_outlet_selector",
    )

    if selected_key is None:
        st.info("Select an outlet in the sidebar to calculate its top five matches.")
        return

    selected_outlet = queue_outlets[
        queue_outlets["SOURCE_OUTLET_KEY"] == selected_key
    ].iloc[0].to_dict()
    with st.spinner("Calculating master matches..."):
        matches = load_queue_matches(selected_key)
    show_matches(matches, selected_outlet)


if __name__ == "__main__":
    main()
