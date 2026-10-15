import pandas as pd
import streamlit as st

from snowflake.snowpark.context import get_active_session

st.set_page_config(page_title="Sales Outlet Selection", layout="wide")

QUEUE_TABLE = "APPS.OUTLET_MATCHING.QUEUED_OUTLETS"


def load_queue_outlets() -> pd.DataFrame:
    session = get_active_session()
    return session.sql(f"""
        SELECT
            SOURCE_OUTLET_KEY,
            SOURCE_ACCOUNT_VOD,
            SOURCE_ACCOUNT_NAME,
            SOURCE_FULL_ADDRESS,
            SOURCE_COUNTRY_CODE
        FROM {QUEUE_TABLE}
        ORDER BY SOURCE_ACCOUNT_NAME, SOURCE_OUTLET_KEY
    """).to_pandas()


def main():
    st.title("Sales Outlet Selection")
    st.caption("Select a queued Hong Kong sales outlet")

    queue_outlets = load_queue_outlets()
    if queue_outlets.empty:
        st.info("No queued sales outlets are available.")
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
        index=0,
        key="sales_outlet_selector",
    )

    if selected_key is None:
        st.info("Select an outlet in the sidebar.")
        return

    selected_outlet = queue_outlets[
        queue_outlets["SOURCE_OUTLET_KEY"] == selected_key
    ].iloc[0]
    st.subheader("Selected outlet")
    st.dataframe(
        selected_outlet.to_frame().T,
        use_container_width=True,
        hide_index=True,
    )


if __name__ == "__main__":
    main()
