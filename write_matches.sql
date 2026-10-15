-- Add the address and Salesforce-result fields required by the Account procedure.
ALTER TABLE APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_INSERT_SF
    ADD COLUMN IF NOT EXISTS SHIP_TO_COMBINED VARCHAR;

ALTER TABLE APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_INSERT_SF_LOG
    ADD COLUMN IF NOT EXISTS SALESFORCE_ACCOUNT_ID VARCHAR;

ALTER TABLE APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_INSERT_SF_LOG
    ADD COLUMN IF NOT EXISTS ADDRESS_STATUS_CODE NUMBER;

ALTER TABLE APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_INSERT_SF_LOG
    ADD COLUMN IF NOT EXISTS ADDRESS_RESPONSE_MESSAGE VARCHAR;

CREATE OR REPLACE PROCEDURE APPS.OUTLET_MATCHING.SP_INSERT_VEEVA_ACCOUNT_TEST()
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
import json
import _snowflake
from snowflake.snowpark import Session

TOKEN_URL = "https://inovapharma--full.sandbox.my.salesforce.com/services/oauth2/token"
API_VERSION = "v60.0"

def get_oauth_token():
    consumer_key = _snowflake.get_generic_secret_string(''consumer_key'')
    consumer_secret = _snowflake.get_generic_secret_string(''consumer_secret'')
    resp = requests.post(
        TOKEN_URL,
        data={
            "grant_type": "client_credentials",
            "client_id": consumer_key,
            "client_secret": consumer_secret
        }
    )
    resp.raise_for_status()
    data = resp.json()
    return data["access_token"], data["instance_url"]

def run(session: Session):
    pending = session.sql("""
        SELECT
            s.INO_INOVA_MASTER_ID__C,
            s.NAME,
            s.RECORD_TYPE_ID,
            s.SHIP_TO_COMBINED,
            l.STATUS_CODE AS LAST_ACCOUNT_STATUS_CODE,
            l.SALESFORCE_ACCOUNT_ID AS LAST_ACCOUNT_ID,
            l.ADDRESS_STATUS_CODE AS LAST_ADDRESS_STATUS_CODE
        FROM APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_INSERT_SF s
        LEFT JOIN (
            SELECT
                INO_INOVA_MASTER_ID__C,
                NAME,
                RECORD_TYPE_ID,
                STATUS_CODE,
                SALESFORCE_ACCOUNT_ID,
                ADDRESS_STATUS_CODE,
                ROW_NUMBER() OVER (
                    PARTITION BY INO_INOVA_MASTER_ID__C, NAME, RECORD_TYPE_ID
                    ORDER BY SUBMITTED_AT DESC
                ) AS RN
            FROM APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_INSERT_SF_LOG
        ) l
          ON l.INO_INOVA_MASTER_ID__C = s.INO_INOVA_MASTER_ID__C
         AND l.NAME IS NOT DISTINCT FROM s.NAME
         AND l.RECORD_TYPE_ID = s.RECORD_TYPE_ID
         AND l.RN = 1
        WHERE l.ADDRESS_STATUS_CODE IS DISTINCT FROM 201
    """).collect()

    if not pending:
        return "No pending rows to process."

    access_token = None
    instance_url = None
    insert_sql = """
        INSERT INTO APPS.OUTLET_MATCHING.VEEVA_ACCOUNT_INSERT_SF_LOG
            (
                INO_INOVA_MASTER_ID__C, NAME, RECORD_TYPE_ID, SUBMITTED_AT,
                STATUS_CODE, RESPONSE_MESSAGE, PAYLOAD,
                SALESFORCE_ACCOUNT_ID, ADDRESS_STATUS_CODE,
                ADDRESS_RESPONSE_MESSAGE
            )
        SELECT ?, ?, ?, CONVERT_TIMEZONE(''Australia/Sydney'', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ,
               ?, ?, PARSE_JSON(?), ?, ?, ?
    """

    account_success_count = 0
    address_success_count = 0
    fail_count = 0
    skipped_count = 0
    last_error = ""

    def log_result(master_id, name, record_type_id, account_status,
                   account_message, account_payload, account_id,
                   address_status, address_message):
        session.sql(
            insert_sql,
            params=[
                master_id or "",
                name or "",
                record_type_id or "MISSING",
                account_status,
                account_message,
                json.dumps(account_payload),
                account_id or "",
                address_status,
                address_message,
            ],
        ).collect()

    for row in pending:
        master_id = row["INO_INOVA_MASTER_ID__C"]
        name = row["NAME"]
        record_type_id = row["RECORD_TYPE_ID"]
        ship_to_combined = row["SHIP_TO_COMBINED"] or ""
        account_id = row["LAST_ACCOUNT_ID"]
        account_status = row["LAST_ACCOUNT_STATUS_CODE"]
        account_message = ""
        address_status = row["LAST_ADDRESS_STATUS_CODE"]
        address_message = ""
        account_payload = {
            "Name": name,
            "RecordTypeId": record_type_id,
            "INO_INOVA_MASTER_ID__c": master_id,
        }

        if not master_id or not name or not record_type_id or not ship_to_combined:
            account_status = -2
            address_status = -2
            account_message = (
                "Missing required value: "
                f"INO_INOVA_MASTER_ID__C={master_id!r}, NAME={name!r}, "
                f"RECORD_TYPE_ID={record_type_id!r}, "
                f"SHIP_TO_COMBINED={ship_to_combined!r}"
            )
            address_message = account_message
            skipped_count += 1
            last_error = account_message
            log_result(
                master_id, name, record_type_id, account_status,
                account_message, account_payload, account_id,
                address_status, address_message
            )
            continue

        if account_status != 201 or not account_id:
            if access_token is None:
                access_token, instance_url = get_oauth_token()
            account_url = f"{instance_url}/services/data/{API_VERSION}/sobjects/Account/"
            try:
                response = requests.post(
                    account_url,
                    headers={
                        "Authorization": f"Bearer {access_token}",
                        "Content-Type": "application/json",
                    },
                    json=account_payload,
                )
                account_status = response.status_code
                account_message = (
                    "" if account_status in (200, 201) else response.text
                )
                if account_status in (200, 201):
                    account_id = response.json().get("id")
                    if not account_id:
                        account_status = -1
                        account_message = "Salesforce Account response did not contain an id."
            except Exception as exc:
                account_status = -1
                account_message = str(exc)

        if account_status in (200, 201) and account_id:
            account_success_count += 1
            if access_token is None:
                access_token, instance_url = get_oauth_token()
            address_payload = {
                "Name": ship_to_combined,
                "City_vod__c": "",
                "INO_Country_Code__c": "HK",
                "Primary_vod__c": True,
                "Account_vod__c": account_id,
            }
            address_url = (
                f"{instance_url}/services/data/{API_VERSION}/"
                "sobjects/Address_vod__c/"
            )
            try:
                response = requests.post(
                    address_url,
                    headers={
                        "Authorization": f"Bearer {access_token}",
                        "Content-Type": "application/json",
                    },
                    json=address_payload,
                )
                address_status = response.status_code
                address_message = (
                    "" if address_status in (200, 201) else response.text
                )
            except Exception as exc:
                address_status = -1
                address_message = str(exc)
        else:
            address_status = -1
            address_message = "Address was not created because Account creation failed."

        if address_status in (200, 201):
            address_success_count += 1
        else:
            fail_count += 1
            last_error = (address_message or account_message)[:500]

        log_result(
            master_id, name, record_type_id, account_status,
            account_message, account_payload, account_id,
            address_status, address_message
        )

    summary = (
        f"Processed {len(pending)} rows: "
        f"{account_success_count} accounts succeeded, "
        f"{address_success_count} addresses succeeded, "
        f"{fail_count} failed, {skipped_count} skipped."
    )
    if last_error:
        summary += f" Last error: {last_error}"
    return summary
';