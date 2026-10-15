CREATE OR REPLACE PROCEDURE APPS.OUTLET_MATCHING.SP_DOWNLOAD_VEEVA_ACCOUNTS_HK()
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python','requests')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (BRENDA_VEEVA_CRM_EAI_DEV)
SECRETS = ('consumer_key'=APPS.BRENDA.VEEVA_CONSUMER_KEY,'consumer_secret'=APPS.BRENDA.VEEVA_CONSUMER_SECRET)
EXECUTE AS OWNER
AS '
import requests
import _snowflake
from snowflake.snowpark import Session

TOKEN_URL = "https://inovapharma--full.sandbox.my.salesforce.com/services/oauth2/token"
API_VERSION = "v60.0"
TABLE_NAME = "APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_HK_SF"
SOQL = (
    "SELECT Name, Address_line_2_vod__c, INO_Country_Code__c, "
    "Primary_vod__c, Account_vod__c, "
    "Account_vod__r.Name, Account_vod__r.RecordTypeId, "
    "Account_vod__r.INO_INOVA_MASTER_ID__C, Account_vod__r.BillingStreet, "
    "Account_vod__r.BillingCity, Account_vod__r.BillingState, "
    "Account_vod__r.BillingPostalCode, Account_vod__r.BillingCountry "
    "FROM Address_vod__c WHERE INO_Country_Code__c = ''HK''"
)

def get_oauth_token():
    consumer_key = _snowflake.get_generic_secret_string(''consumer_key'')
    consumer_secret = _snowflake.get_generic_secret_string(''consumer_secret'')
    response = requests.post(
        TOKEN_URL,
        data={
            "grant_type": "client_credentials",
            "client_id": consumer_key,
            "client_secret": consumer_secret,
        },
    )
    response.raise_for_status()
    data = response.json()
    return data["access_token"], data["instance_url"]

def run(session: Session):
    access_token, instance_url = get_oauth_token()
    query_url = f"{instance_url}/services/data/{API_VERSION}/query"
    headers = {"Authorization": f"Bearer {access_token}"}

    response = requests.get(query_url, headers=headers, params={"q": SOQL})
    response.raise_for_status()
    data = response.json()

    rows = []
    while True:
        for record in data.get("records", []):
            account = record.get("Account_vod__r") or {}
            rows.append(
                (
                    record.get("Name"),
                    record.get("Address_line_2_vod__c"),
                    record.get("INO_Country_Code__c"),
                    record.get("Primary_vod__c"),
                    record.get("Account_vod__c"),
                    account.get("Name"),
                    account.get("RecordTypeId"),
                    account.get("INO_INOVA_MASTER_ID__C"),
                    account.get("BillingStreet"),
                    account.get("BillingCity"),
                    account.get("BillingState"),
                    account.get("BillingPostalCode"),
                    account.get("BillingCountry"),
                )
            )

        next_records_url = data.get("nextRecordsUrl")
        if not next_records_url:
            break

        response = requests.get(
            f"{instance_url}{next_records_url}",
            headers=headers,
        )
        response.raise_for_status()
        data = response.json()

    session.sql(f"""
        CREATE OR REPLACE TABLE {TABLE_NAME} (
            ADDRESS_NAME VARCHAR,
            ADDRESS_LINE_2_VOD__C VARCHAR,
            INO_COUNTRY_CODE__C VARCHAR,
            PRIMARY_VOD__C BOOLEAN,
            ACCOUNT_VOD__C VARCHAR
            ,NAME VARCHAR
            ,RECORDTYPEID VARCHAR
            ,INO_INOVA_MASTER_ID__C VARCHAR
            ,BILLING_STREET VARCHAR
            ,BILLING_CITY VARCHAR
            ,BILLING_STATE VARCHAR
            ,BILLING_POSTAL_CODE VARCHAR
            ,BILLING_COUNTRY VARCHAR
            ,NAME_VECTOR VECTOR(FLOAT, 768)
            ,ADDRESS_VECTOR VECTOR(FLOAT, 768)
        )
    """).collect()

    if rows:
        session.create_dataframe(
            rows,
            schema=[
                "ADDRESS_NAME",
                "ADDRESS_LINE_2_VOD__C",
                "INO_COUNTRY_CODE__C",
                "PRIMARY_VOD__C",
                "ACCOUNT_VOD__C",
                "NAME",
                "RECORDTYPEID",
                "INO_INOVA_MASTER_ID__C",
                "BILLING_STREET",
                "BILLING_CITY",
                "BILLING_STATE",
                "BILLING_POSTAL_CODE",
                "BILLING_COUNTRY",
            ],
        ).write.mode("append").save_as_table(TABLE_NAME)

    return f"Downloaded {len(rows)} Hong Kong Address rows to {TABLE_NAME}."
';