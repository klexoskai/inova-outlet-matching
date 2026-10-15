import json
from datetime import datetime

import pandas as pd
import streamlit as st

st.set_page_config(page_title="Outlet Matching", layout="wide")

from snowflake.snowpark.context import get_active_session


# Change only these names if the deployed objects use a different schema.
SALES_TABLE = "APPS.OUTLET_MATCHING.FACT_DISTRIBUTOR_SALES_HK_ENRICHED"
QUEUE_TABLE = "APPS.OUTLET_MATCHING.QUEUED_OUTLETS"
MATCH_TABLE = "APPS.OUTLET_MATCHING.MATCHED_OUTLETS_DISTRIBUTORS2"
MASTER_TABLE = "APPS.OUTLET_MATCHING.INOVA_MASTER"
VEEVA_TABLE = "APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_HK_SF" #dev owned 
VEEVA_MATCH_TABLE = "APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_HK_MATCHED" #dev owned
VEEVA_ACCOUNT_INSERT_TABLE = "APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_INSERT_SF"
VEEVA_ACCOUNT_INSERT_LOG_TABLE = "APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_INSERT_SF_LOG"
VEEVA_ACCOUNT_INSERT_PROCEDURE = "APPS.OUTLET_MATCHING.SP_INSERT_VEEVA_ACCOUNT_TEST"
VEEVA_ACCOUNT_RECORD_TYPE_ID = "0127F000000tFU2"
TOP_MATCHES = 5


def get_session():
    return get_active_session()


def query_df(sql: str) -> pd.DataFrame:
    return get_session().sql(sql).to_pandas()


def execute(sql: str):
    get_session().sql(sql).collect()


def sql_text(value) -> str:
    return "NULL" if value is None or pd.isna(value) else "'" + str(value).replace("'", "''") + "'"


def load_queue_outlets() -> pd.DataFrame:
    return query_df(f"""
        SELECT DISTINCT
            q.SOURCE_OUTLET_KEY,
            q.SOURCE_ACCOUNT_VOD,
            q.SOURCE_ACCOUNT_NAME,
            q.SOURCE_FULL_ADDRESS
        FROM {QUEUE_TABLE} q
        WHERE NOT EXISTS (
            SELECT 1
            FROM {MATCH_TABLE} m
            WHERE m.DISTRIBUTOR_CUSTOMER_ID = q.SOURCE_ACCOUNT_VOD
              AND COALESCE(m.IS_DELETE, FALSE) = FALSE
        )
          AND EXISTS (
              SELECT 1
              FROM {SALES_TABLE} s
              WHERE UPPER(s.DISTRIBUTOR_COUNTRY_CODE) = 'HK'
                AND TRIM(s.SHIP_TO_CODE) = TRIM(q.SOURCE_OUTLET_KEY)
                AND s.NAME_VECTOR IS NOT NULL
                AND s.ADDRESS_VECTOR IS NOT NULL
          )
          AND EXISTS (
              SELECT 1
              FROM {MASTER_TABLE} m
              WHERE m.NAME_VECTOR IS NOT NULL
                AND m.ADDRESS_VECTOR IS NOT NULL
          )
        ORDER BY SOURCE_ACCOUNT_NAME, SOURCE_OUTLET_KEY
    """)


def load_queue_matches(source_outlet_key: str) -> pd.DataFrame:
    source_key = sql_text(source_outlet_key)
    return query_df(f"""
        WITH sales_source AS (
            SELECT
                SHIP_TO_CODE,
                NAME_VECTOR,
                ADDRESS_VECTOR
            FROM {SALES_TABLE}
            WHERE UPPER(DISTRIBUTOR_COUNTRY_CODE) = 'HK'
              AND NAME_VECTOR IS NOT NULL
              AND ADDRESS_VECTOR IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY SHIP_TO_CODE
                ORDER BY SHIP_TO_NAME, SHIP_TO_ADDRESS_FULL
            ) = 1
        ), source AS (
            SELECT
                q.SOURCE_OUTLET_KEY, q.SOURCE_ACCOUNT_VOD,
                q.SOURCE_ACCOUNT_NAME, q.SOURCE_FULL_ADDRESS,
                s.NAME_VECTOR AS NAME_VEC,
                s.ADDRESS_VECTOR AS ADDRESS_VEC
            FROM {QUEUE_TABLE} q
            JOIN sales_source s
              ON TRIM(q.SOURCE_OUTLET_KEY) = TRIM(s.SHIP_TO_CODE)
                        WHERE TRIM(q.SOURCE_OUTLET_KEY) = TRIM({source_key})
                            AND NOT EXISTS (
                SELECT 1 FROM {MATCH_TABLE} m
                WHERE m.DISTRIBUTOR_CUSTOMER_ID = q.SOURCE_ACCOUNT_VOD
                  AND COALESCE(m.IS_DELETE, FALSE) = FALSE
            )
        ), masters AS (
            SELECT
                MASTER_INOVA_ID,
                "ShipTo Name" AS INOVA_ID_CUSTOMER_NAME,
                "ShipTo Combined" AS INOVA_ID_CUSTOMER_ADDRESS,
                NAME_VECTOR AS NAME_VEC,
                ADDRESS_VECTOR AS ADDRESS_VEC
            FROM {MASTER_TABLE}
            WHERE NAME_VECTOR IS NOT NULL
              AND ADDRESS_VECTOR IS NOT NULL
        ), scored AS (
            SELECT
                s.SOURCE_OUTLET_KEY, s.SOURCE_ACCOUNT_VOD,
                s.SOURCE_ACCOUNT_NAME, s.SOURCE_FULL_ADDRESS,
                m.MASTER_INOVA_ID, m.INOVA_ID_CUSTOMER_NAME,
                m.INOVA_ID_CUSTOMER_ADDRESS,
                VECTOR_COSINE_SIMILARITY(s.NAME_VEC, m.NAME_VEC) AS NAME_SCORE,
                VECTOR_COSINE_SIMILARITY(s.ADDRESS_VEC, m.ADDRESS_VEC) AS ADDRESS_SCORE,
                0.5 * VECTOR_COSINE_SIMILARITY(s.NAME_VEC, m.NAME_VEC)
                  + 0.5 * VECTOR_COSINE_SIMILARITY(s.ADDRESS_VEC, m.ADDRESS_VEC) AS MATCH_SCORE,
                ROW_NUMBER() OVER (
                    PARTITION BY s.SOURCE_OUTLET_KEY
                    ORDER BY 0.5 * VECTOR_COSINE_SIMILARITY(s.NAME_VEC, m.NAME_VEC)
                           + 0.5 * VECTOR_COSINE_SIMILARITY(s.ADDRESS_VEC, m.ADDRESS_VEC) DESC
                ) AS RN
            FROM source s
            CROSS JOIN masters m
        )
        SELECT * FROM scored WHERE RN <= {TOP_MATCHES}
        ORDER BY SOURCE_ACCOUNT_NAME, SOURCE_OUTLET_KEY, RN
    """)


def load_veeva_outlets() -> pd.DataFrame:
    return query_df(f"""
        SELECT DISTINCT
            INO_INOVA_MASTER_ID__C,
            NAME,
            ADDRESS_NAME,
            ADDRESS_LINE_2_VOD__C
                FROM {VEEVA_TABLE} v
                WHERE v.NAME_VECTOR IS NOT NULL
                    AND v.ADDRESS_VECTOR IS NOT NULL
                    AND v.INO_INOVA_MASTER_ID__C IS NOT NULL
                    AND NOT EXISTS (
                            SELECT 1
                            FROM {VEEVA_MATCH_TABLE} vm
                            WHERE vm.INO_INOVA_MASTER_ID__C IS NOT DISTINCT FROM v.INO_INOVA_MASTER_ID__C
                                AND vm.NAME IS NOT DISTINCT FROM v.NAME
                    )
                    AND EXISTS (
                        SELECT 1
                        FROM {MASTER_TABLE} m
                        WHERE m.NAME_VECTOR IS NOT NULL
                          AND m.ADDRESS_VECTOR IS NOT NULL
                    )
                ORDER BY v.NAME, v.INO_INOVA_MASTER_ID__C
    """)


def load_veeva_matches(master_id: str, name: str) -> pd.DataFrame:
    master_id_text = sql_text(master_id)
    name_text = sql_text(name)
    return query_df(f"""
        WITH source AS (
            SELECT
                NAME, RECORDTYPEID, INO_INOVA_MASTER_ID__C, ACCOUNT_VOD__C,
                ADDRESS_NAME, ADDRESS_LINE_2_VOD__C,
                TRIM(CONCAT_WS(' ', ADDRESS_NAME, ADDRESS_LINE_2_VOD__C)) AS SOURCE_FULL_ADDRESS,
                                v.NAME_VECTOR AS NAME_VEC,
                                v.ADDRESS_VECTOR AS ADDRESS_VEC
                        FROM {VEEVA_TABLE} v
                        WHERE v.NAME_VECTOR IS NOT NULL
                            AND v.ADDRESS_VECTOR IS NOT NULL
                            AND v.INO_INOVA_MASTER_ID__C = {master_id_text}
                            AND v.NAME IS NOT DISTINCT FROM {name_text}
                            AND NOT EXISTS (
                SELECT 1 FROM {VEEVA_MATCH_TABLE} vm
                WHERE vm.INO_INOVA_MASTER_ID__C IS NOT DISTINCT FROM v.INO_INOVA_MASTER_ID__C
                  AND vm.NAME IS NOT DISTINCT FROM v.NAME
            )
        ), masters AS (
            SELECT
                MASTER_INOVA_ID,
                "ShipTo Name" AS INOVA_ID_CUSTOMER_NAME,
                "ShipTo Combined" AS INOVA_ID_CUSTOMER_ADDRESS,
                NAME_VECTOR AS NAME_VEC,
                ADDRESS_VECTOR AS ADDRESS_VEC
            FROM {MASTER_TABLE}
                        WHERE NAME_VECTOR IS NOT NULL
                            AND ADDRESS_VECTOR IS NOT NULL
        ), scored AS (
            SELECT
                s.NAME, s.RECORDTYPEID, s.INO_INOVA_MASTER_ID__C, s.ACCOUNT_VOD__C,
                s.ADDRESS_NAME, s.ADDRESS_LINE_2_VOD__C,
                s.SOURCE_FULL_ADDRESS, m.MASTER_INOVA_ID,
                m.INOVA_ID_CUSTOMER_NAME, m.INOVA_ID_CUSTOMER_ADDRESS,
                VECTOR_COSINE_SIMILARITY(s.NAME_VEC, m.NAME_VEC) AS NAME_SCORE,
                VECTOR_COSINE_SIMILARITY(s.ADDRESS_VEC, m.ADDRESS_VEC) AS ADDRESS_SCORE,
                0.5 * VECTOR_COSINE_SIMILARITY(s.NAME_VEC, m.NAME_VEC)
                  + 0.5 * VECTOR_COSINE_SIMILARITY(s.ADDRESS_VEC, m.ADDRESS_VEC) AS MATCH_SCORE,
                ROW_NUMBER() OVER (
                    PARTITION BY s.INO_INOVA_MASTER_ID__C, s.NAME
                    ORDER BY 0.5 * VECTOR_COSINE_SIMILARITY(s.NAME_VEC, m.NAME_VEC)
                           + 0.5 * VECTOR_COSINE_SIMILARITY(s.ADDRESS_VEC, m.ADDRESS_VEC) DESC
                ) AS RN
            FROM source s
            CROSS JOIN masters m
        )
        SELECT * FROM scored WHERE RN <= {TOP_MATCHES} ORDER BY NAME, RN
    """)


def insert_sales_match(row: dict):
    execute(f"""
        INSERT INTO {MATCH_TABLE} (
            DISTRIBUTOR, MASTER_INOVA_ID, DISTRIBUTOR_CUSTOMER_ID,
            DISTRIBUTOR_CUSTOMER_NAME, DISTRIBUTOR_CUSTOMER_ADDRESS,
            COUNTRY, SHIPTOCODE, IS_DELETE, CREATED_AT, CREATED_BY
        ) SELECT
            'FACT_DISTRIBUTOR_SALES', {sql_text(row['MASTER_INOVA_ID'])},
            {sql_text(row['SOURCE_ACCOUNT_VOD'])}, {sql_text(row['SOURCE_ACCOUNT_NAME'])},
            {sql_text(row['SOURCE_FULL_ADDRESS'])}, 'HK',
            {sql_text(row['SOURCE_ACCOUNT_VOD'])}, FALSE, CURRENT_TIMESTAMP(), CURRENT_USER()
    """)


def insert_veeva_match(row: dict):
    execute(f"""
        INSERT INTO {VEEVA_MATCH_TABLE} (
            NAME, RECORDTYPEID, INO_INOVA_MASTER_ID__C, MASTER_INOVA_ID,
            SOURCE_FULL_ADDRESS, MATCH_SCORE, MATCHED_AT, MATCHED_BY
        ) SELECT
            {sql_text(row['NAME'])}, {sql_text(row['RECORDTYPEID'])},
            {sql_text(row['INO_INOVA_MASTER_ID__C'])}, {sql_text(row['MASTER_INOVA_ID'])},
            {sql_text(row['SOURCE_FULL_ADDRESS'])}, {row['MATCH_SCORE']},
            CURRENT_TIMESTAMP(), CURRENT_USER()
    """)


def insert_veeva_account(master_id: str, name: str, address: str):
    execute(f"""
        INSERT INTO {VEEVA_ACCOUNT_INSERT_TABLE} (
            INO_INOVA_MASTER_ID__C, NAME, RECORD_TYPE_ID, SHIP_TO_COMBINED
        ) VALUES (
            {sql_text(master_id)}, {sql_text(name)},
            {sql_text(VEEVA_ACCOUNT_RECORD_TYPE_ID)}, {sql_text(address)}
        )
    """)
    query_df(f"CALL {VEEVA_ACCOUNT_INSERT_PROCEDURE}()")
    result = query_df(f"""
        SELECT STATUS_CODE, RESPONSE_MESSAGE,
               ADDRESS_STATUS_CODE, ADDRESS_RESPONSE_MESSAGE
        FROM {VEEVA_ACCOUNT_INSERT_LOG_TABLE}
        WHERE INO_INOVA_MASTER_ID__C = {sql_text(master_id)}
          AND NAME = {sql_text(name)}
          AND RECORD_TYPE_ID = {sql_text(VEEVA_ACCOUNT_RECORD_TYPE_ID)}
        ORDER BY SUBMITTED_AT DESC
        LIMIT 1
    """)
    if result.empty:
        raise RuntimeError(
            "VEEVA Account insert did not produce a result in the Salesforce log."
        )
    status_code = result.iloc[0]["STATUS_CODE"]
    if status_code not in (200, 201):
        response_message = result.iloc[0]["RESPONSE_MESSAGE"]
        raise RuntimeError(
            f"VEEVA Account insert failed with status {status_code}: "
            f"{response_message}"
        )
    address_status_code = result.iloc[0]["ADDRESS_STATUS_CODE"]
    if address_status_code not in (200, 201):
        response_message = result.iloc[0]["ADDRESS_RESPONSE_MESSAGE"]
        raise RuntimeError(
            f"VEEVA Address insert failed with status {address_status_code}: "
            f"{response_message}"
        )


def create_new_master(row: dict):
    source_id = sql_text(row["SOURCE_ACCOUNT_VOD"])
    name = row.get("SOURCE_ACCOUNT_NAME") or row["SOURCE_ACCOUNT_VOD"]
    address = row.get("SOURCE_FULL_ADDRESS") or ""
    next_id = query_df(f"""
        SELECT COALESCE(MAX(TRY_TO_NUMBER(REGEXP_SUBSTR(MASTER_INOVA_ID, '[0-9]+$'))), 0) + 1 AS NEXT_ID
        FROM {MASTER_TABLE}
        WHERE UPPER(MASTER_INOVA_ID) LIKE 'HK%'
    """).iloc[0]["NEXT_ID"]
    master_id = f"HK{int(next_id):06d}"

    execute(f"""
        INSERT INTO {MASTER_TABLE} (
            MASTER_INOVA_ID, "ShipTo Name", "ShipTo Combined"
        ) VALUES (
            {sql_text(master_id)}, {sql_text(name)}, {sql_text(address)}
        )
    """)
    insert_veeva_account(master_id, name, address)
    execute(f"""
        INSERT INTO {MATCH_TABLE} (
            DISTRIBUTOR, MASTER_INOVA_ID, DISTRIBUTOR_CUSTOMER_ID,
            DISTRIBUTOR_CUSTOMER_NAME, DISTRIBUTOR_CUSTOMER_ADDRESS,
            COUNTRY, SHIPTOCODE, MASTER_FLAG, IS_DELETE, CREATED_AT, CREATED_BY
        ) VALUES (
            'MANUAL_HK', {sql_text(master_id)}, {source_id},
            {sql_text(name)}, {sql_text(address)}, 'HK', {source_id},
            TRUE, FALSE, CURRENT_TIMESTAMP(), CURRENT_USER()
        )
    """)
    execute(f"""
        DELETE FROM {QUEUE_TABLE}
        WHERE SOURCE_OUTLET_KEY = {source_id}
    """)


def show_matches(df: pd.DataFrame, key_prefix: str, on_match, on_create=None):
    if df.empty:
        st.info("No unmatched outlets are available.")
        return
    display = df.drop(columns=[c for c in ["RN", "NAME_VEC", "ADDRESS_VEC"] if c in df], errors="ignore").copy()
    for col in ["NAME_SCORE", "ADDRESS_SCORE", "MATCH_SCORE"]:
        if col in display:
            display[col] = (display[col] * 100).round(1)
    st.dataframe(display, use_container_width=True, hide_index=True)
    labels = df.apply(
        lambda r: f"{r.get('SOURCE_ACCOUNT_VOD', r.get('INO_INOVA_MASTER_ID__C'))} | "
                  f"{r.get('SOURCE_ACCOUNT_NAME', r.get('NAME'))} | "
                  f"{r['MASTER_INOVA_ID']}", axis=1).tolist()
    selected = st.selectbox("Select a suggested match", labels, key=f"{key_prefix}_select")
    selected_row = df.iloc[labels.index(selected)].to_dict()
    if st.button("Confirm match", key=f"{key_prefix}_confirm", type="primary"):
        on_match(selected_row)
        st.success("Match saved.")
        st.rerun()
    if on_create is not None and st.button("Create new Inova master", key=f"{key_prefix}_create"):
        on_create(selected_row)
        st.success("New Inova master created and outlet mapped.")
        st.rerun()


def main():
    st.title("Outlet Matching")
    st.caption("Name and address vector matching against the Inova master outlet list")

    selected_source = st.sidebar.radio(
        "Matching source",
        ["Incoming Sales", "VEEVA Accounts"],
        index=None,
        key="matching_source_selector",
    )

    if selected_source == "Incoming Sales":
        st.subheader("Incoming sales to Inova master")
        queue_outlets = load_queue_outlets()
        if queue_outlets.empty:
            st.info("No unmatched sales outlets are available.")
        else:
            outlet_options = [None] + queue_outlets["SOURCE_OUTLET_KEY"].tolist()
            outlet_labels = {
                None: "Select an outlet...",
                **{
                    row.SOURCE_OUTLET_KEY: (
                        f"{row.SOURCE_OUTLET_KEY} | {row.SOURCE_ACCOUNT_NAME or ''} | "
                        f"{row.SOURCE_FULL_ADDRESS or ''}"
                    )
                    for row in queue_outlets.itertuples()
                }
            }
            selected_key = st.sidebar.selectbox(
                "Sales outlet",
                outlet_options,
                format_func=lambda key: outlet_labels[key],
                key="sales_outlet_selector",
            )
            if selected_key is None:
                st.info("Select an outlet in the sidebar to calculate its top five matches.")
            else:
                show_matches(
                    load_queue_matches(selected_key),
                    "sales",
                    insert_sales_match,
                    create_new_master,
                )

    elif selected_source == "VEEVA Accounts":
        st.subheader("VEEVA accounts to Inova master")
        st.write("Confirmed matches are written to the VEEVA matched staging table.")
        veeva_outlets = load_veeva_outlets()
        if veeva_outlets.empty:
            st.info("No unmatched VEEVA outlets are available.")
        else:
            veeva_options = [None] + list(
                veeva_outlets[["INO_INOVA_MASTER_ID__C", "NAME"]].itertuples(index=False, name=None)
            )
            veeva_labels = {
                None: "Select an outlet...",
                **{
                    option: f"{option[1] or ''} | {option[0] or ''}"
                    for option in veeva_options[1:]
                },
            }
            selected_veeva = st.sidebar.selectbox(
                "VEEVA outlet",
                veeva_options,
                format_func=lambda option: veeva_labels[option],
                key="veeva_outlet_selector",
            )
            if selected_veeva is None:
                st.info("Select a VEEVA outlet to calculate its top five matches.")
            else:
                show_matches(
                    load_veeva_matches(*selected_veeva),
                    "veeva",
                    insert_veeva_match,
                )


if __name__ == "__main__":
    main()
