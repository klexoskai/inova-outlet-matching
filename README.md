# Outlet Matching

Snowflake and Streamlit tooling for matching Hong Kong distributor sales outlets
to the Inova master outlet list. The workflow enriches source outlets, creates
name/address embeddings, ranks likely matches, supports manual review, and
stores confirmed mappings. Separate scripts support loading and creating Veeva
accounts and addresses.

## Directory

### Streamlit applications

| File | Purpose |
| --- | --- |
| `streamlit_sales_matching_reduced.py` | Regional manual-review app with filtering, candidate review, match decisions, audit data, and reconciliation summaries. |
| `streamlit_sales_matching.py` | Focused sales-outlet matching app using vector similarity and manual master creation. |
| `streamlit_vector_matching.py` | Combined sales and Veeva matching app; confirms mappings, creates masters, and queues Veeva account/address writes. |
| `streamlit_sample.py` | Minimal queue-selection UI used as a simple app/prototype. |
| `vector_matching_sample.py` | Earlier exploratory vector-matching SQL/app prototype. |

### Snowflake setup and pipeline

| File | Purpose |
| --- | --- |
| `create_matching_tables.sql` | Creates the queue, match, Veeva download, and Veeva-match tables used by the apps. |
| `create_sales_enriched_table.sql` | Builds the Hong Kong sales enrichment table with Zuellig names, addresses, and vectors. |
| `refresh_sales_and_queue_task.sql` | Scheduled task that rebuilds sales enrichment and the unmatched-outlet queue. |
| `refresh_queued_outlets_task.sql` | Older queue-only scheduled task retained for comparison or targeted deployment. |
| `precompute_inova_master_embeddings.sql` | Scheduled generation of missing Inova master name/address embeddings. |
| `precompute_address_embeddings.sql` | Scheduled generation of missing Veeva address embeddings. |
| `precompute_veeva_embeddings.sql` | Batch-based Veeva name/address embedding cache for large initial loads. |
| `download_accounts.sql` | Snowflake Python procedure that downloads Hong Kong Veeva addresses/accounts through the Salesforce API. |
| `write_matches.sql` | Adds Veeva write-log fields and defines the procedure that creates Salesforce Accounts and Veeva addresses, with status logging. |

### Utilities and source data

| File | Purpose |
| --- | --- |
| `split_outlets.py` | Splits an outlet CSV into first-incidence and later-incidence rows by `master_inova_id`. |
| `sql.ipynb` | Exploratory SQL and matching development notebook. |
| `manually_maintained_outlets_hk.csv` | Main manually maintained Hong Kong outlet/master mapping source. |
| `manually_maintained_outlets_hk_first_incidence.csv` | First occurrence of each master outlet, produced for deduplicated use. |
| `manually_maintained_outlets_hk_later_incidence.csv` | Subsequent occurrences of each master outlet, retained separately for review. |
| `manually_maintained_outlets_hk_first_incidence - Copy.csv` | Copy of the first-incidence source data. |
| `manually_maintained_outlets_hk_later_incidence - Copy.csv` | Copy of the later-incidence source data. |

## Typical deployment order

1. Create the Snowflake tables with `create_matching_tables.sql`.
2. Build or refresh enriched sales data with `create_sales_enriched_table.sql`
   or `refresh_sales_and_queue_task.sql`.
3. Populate vectors with the relevant precompute script/task.
4. Run a Streamlit app for review and confirmation.
5. Use `write_matches.sql` only when Salesforce/Veeva writes are required.

The SQL references `APPS.OUTLET_MATCHING` objects, Snowflake Cortex
`AI_EMBED`, and configured Salesforce external-access integrations and secrets.
