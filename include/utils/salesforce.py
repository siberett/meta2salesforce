"""
Script: salesforce.py

Summary:
    This module manages Salesforce integration tasks for the lead automation MVP.
    It connects to Salesforce, enriches leads with Account information, and inserts
    new Accounts and Opportunities when needed. It is designed to be used as part
    of an Airflow pipeline that automates the ingestion and synchronization of 
    Facebook leads into Salesforce.

Main Components:
    1. salesforce_conn():
       Establishes a connection to Salesforce using credentials stored in Airflow 
       Variables. Returns an authenticated Salesforce client.

    2. check_account_bulk(path):
       Enriches a leads CSV by checking whether the leads already have a corresponding 
       Salesforce Account. Matches are performed by email and phone number, and matched 
       Account IDs are added to the CSV.

    3. insert_new_accounts(source):
       Inserts new Accounts into Salesforce for leads that do not already have one. 
       Updates the leads CSV with the new Salesforce Account IDs.

    4. insert_new_opportunities(source):
       Inserts new Opportunities in Salesforce for leads that already have an associated 
       Account. Updates the leads CSV with the Salesforce Opportunity IDs.

Inputs:
    - Airflow Variables: salesforce_username, salesforce_password, 
      salesforce_security_token
    - CSV files with leads data.

Outputs:
    - Enriched CSV files with new columns:
        - account_sf_id (Salesforce Account ID)
        - opportunity_sf_id (Salesforce Opportunity ID)

Notes:
    - Salesforce queries are chunked (100 records at a time) to avoid query limits.
    - Emails take precedence over phone matches when both exist.
    - Uses Salesforce Bulk API for account and opportunity inserts.
    - Designed for development with `domain='test'`; must be switched to 'login' for production.
    - Integrated with Airflow (raises AirflowSkipException when no data is found).        

"""


import os
import logging

import pandas as pd
import numpy as np

from airflow.exceptions import AirflowSkipException
from simple_salesforce import Salesforce, SalesforceAuthenticationFailed
from airflow.models import Variable


def salesforce_conn():
    try:
        sf = Salesforce(
            username=Variable.get('salesforce_username'),
            password=Variable.get('salesforce_password'),
            security_token=Variable.get('salesforce_security_token'),
            domain='test'  # Cambiar a 'login' para producción
        )
        logging.info("Salesforce connection successful.")
        return sf

    except SalesforceAuthenticationFailed as auth_err:
        logging.error("Salesforce authentication failed: %s", auth_err)
        raise

    except Exception as e:
        logging.error("Failed to connect to Salesforce: %s", e)
        raise



def check_account_bulk(path: str) -> str:
    """
    Enrich a leads DataFrame with the corresponding Salesforce Account ID (`Account.Id`)
    by matching leads based on Email or Phone.

    Steps:
    1. Load the leads CSV from `path`.
    2. Extract all unique emails and phone numbers from the leads.
    3. Query Salesforce to retrieve accounts whose `PersonEmail` or `Phone` matches
       any of the extracted values.
    4. Build a mapping {email/phone -> account_id}.
    5. Add a new column `account_sf_id` to the DataFrame with the matched Salesforce IDs.
    6. Overwrite the same CSV with the enriched data.

    Args:
        path (str): Path to the CSV file containing leads.
                    The file must include at least the columns: 'Email' and 'Teléfono'.

    Returns:
        str: Path to the updated CSV with the new column `account_sf_id`.

    Notes:
        - If there are no valid emails or phone numbers, the file is returned unchanged.
        - If a lead matches both by email and phone, the email match takes precedence.
        - Logs warnings when no records are found or when Salesforce queries fail.
    """
    try:
        leads_df = pd.read_csv(path)
    except FileNotFoundError:
        logging.error("Leads file not found: %s", path)
        raise
    except Exception as e:
        logging.error("Error reading leads file %s: %s", path, e)
        raise

    # Extract unique identifiers
    emails = leads_df['Email'].dropna().astype(str).unique()
    phones = leads_df['Phone'].dropna().astype(str).unique()

    emails = list(emails)
    phones = list(phones)

    if len(emails) == 0 and len(phones) == 0:
        logging.warning("No valid emails or phones found in leads. Returning unchanged.")
        return path

    # Build Salesforce connection
    try:
        sf = Salesforce(
            username=Variable.get('salesforce_username'),
            password=Variable.get('salesforce_password'),
            security_token=Variable.get('salesforce_security_token'),
            domain='test'
        )
    except Exception as e:
        logging.error("Failed to connect to Salesforce: %s", e)
        raise

        # Construct the query with OR
    records = []

    try:
        # Emails en chunks
        chunk_size = 100
        for i in range(0, len(emails), chunk_size):
            chunk = emails[i:i + chunk_size]
            if not chunk:
                continue
            query = f"""
                SELECT Id, Email, Phone
                FROM Account
                WHERE Email IN ('{"','".join(chunk)}')
            """
            result = sf.query_all(query)
            records.extend(result.get("records", []))

        # Phones en chunks
        for i in range(0, len(phones), chunk_size):
            chunk = phones[i:i + chunk_size]
            if not chunk:
                continue
            query = f"""
                SELECT Id, Email, Phone
                FROM Account
                WHERE Phone IN ('{"','".join(chunk)}')
            """
            result = sf.query_all(query)
            records.extend(result.get("records", []))

    except Exception as e:
        logging.error("Salesforce query failed: %s", e)
        raise

    if not records:
        logging.info("No matching Accounts found in Salesforce.")
    else:
        logging.info("Found %d matching Accounts in Salesforce.", len(records))

    # Build mapping {email or phone -> account_id}
    mapping = {}
    for record in records:
        if record.get("Email"):
            mapping[record["Email"]] = record["Id"]
        if record.get("Phone"):
            mapping[record["Phone"]] = record["Id"]

    # Apply mapping to DataFrame
    leads_df["account_sf_id"] = leads_df["Email"].map(mapping)
    leads_df["account_sf_id"] = leads_df["account_sf_id"].fillna(
        leads_df["Teléfono"].map(mapping)
    )

    leads_df["opportunity_sf_id"] = None

    # Save back to same file
    try:
        leads_df.to_csv(path, index=False)
    except Exception as e:
        logging.error("Error writing enriched leads file: %s", e)
        raise

    return path

def insert_new_accounts(source):
    """
    Inserts new Accounts into Salesforce for leads without an account.
    Enriches the original DataFrame with Salesforce IDs of successfully inserted accounts.
    """
    if isinstance(source, str):
        path = source
    elif isinstance(source, dict):
        path = source.get("without_account")  # 👈 ajusta según tu flujo
    else:
        raise TypeError(f"Unexpected type for source: {type(source)}")

    if not path or not os.path.exists(path):
        raise FileNotFoundError(f"Path could not be resolved: {path}")

    leads = pd.read_csv(path)

    data_to_insert = pd.DataFrame({
        "OwnerID": leads["OwnerID"],
        "FirstName": leads["FirstName"],
        "LastName": leads["LastName"],
        "PersonEmail": leads["Email"],
        "Phone": leads["Phone"]
    })

    data_to_insert = data_to_insert.replace({np.nan: None})
    records = data_to_insert.where(pd.notnull(data_to_insert), None).astype(object).to_dict(orient="records")

    if not records:
        logging.warning("No records found to insert.")
        # terminar aqui el task?

    try:
        sf = salesforce_conn()
        new_records = sf.bulk.Account.insert(records)

        # Enrich original DataFrame with returned Salesforce IDs
        account_ids = []
        for idx, record in enumerate(new_records):
            if record.get("success"):
                account_ids.append(record.get("id"))
            else:
                account_ids.append(None)  # keep placeholder for failed ones

        leads["account_sf_id"] = account_ids

        # Logging success/failures
        success_count = sum(1 for r in new_records if r.get("success"))
        fail_count = len(new_records) - success_count

        logging.info("Inserted %d new accounts into Salesforce.", success_count)
        if fail_count:
            logging.error("%d accounts failed to insert.", fail_count)

    except Exception as e:
        logging.exception("Error inserting records into Salesforce")
        raise

    # Save updated DataFrame with Salesforce IDs
    leads.to_csv(path, index=False)
    return path

def insert_new_opportunities(source) -> str:
    """
    Inserts new Opportunities into Salesforce for leads that already have an Account.
    Handles both cases where `source` is:
      - a string (CSV path), or
      - a dict (like the output of `split_leads` task).

    Args:
        source (str | dict): Path to leads CSV, or dict with keys -> paths.

    Returns:
        str: Path to the CSV that was updated.
    """
    # --- 1. Resolve path ---
    if isinstance(source, str):
        path = source
    elif isinstance(source, dict):
        path = source.get("with_account")  # 👈 ajusta según tu flujo
    else:
        raise TypeError(f"Unexpected type for source: {type(source)}")

    if not path or not os.path.exists(path):
        raise FileNotFoundError(f"Path could not be resolved: {path}")

    # --- 2. Load leads ---
    leads = pd.read_csv(path)

    if leads.empty:
        logging.warning("No leads found in %s, skipping opportunity insert.", path)
        raise AirflowSkipException("No leads found")

    # --- 3. Ensure account column exists ---
    if "account_sf_id" in leads.columns:
        pass
    elif "AccountId" in leads.columns:
        pass
    else:
        raise KeyError("Leads DataFrame missing account id column")

    leads = leads[leads['opportunity_sf_id'].isnull()]

    # --- 4. Prepare DataFrame for insertion ---
    df_ops = pd.DataFrame({
        "Course_name__c": leads["CourseID"],
        "OwnerId": leads["OwnerID"],
        "AccountId": leads["account_sf_id"],
        "StageName": 'Asignado'
    })

    df_ops = df_ops.replace({np.nan: None})
    records = df_ops.where(pd.notnull(df_ops), None).astype(object).to_dict(orient="records")

    if not records:
        logging.info("No valid opportunity records to insert from %s", path)
        return path

    # --- 5. Insert into Salesforce ---
    try: 
        sf = salesforce_conn()
        new_records = sf.bulk.Opportunity.insert(records)

    except Exception:
        logging.exception("Error inserting opportunities into Salesforce")
        raise

    # --- 6. Enrich DataFrame with opportunity IDs ---
    inserted_ids = [rec.get("id") if rec.get("success") else None for rec in new_records]
    leads["opportunity_sf_id"] = inserted_ids

    # --- 7. Log summary ---
    success = sum(1 for r in new_records if r.get("success"))
    fail = len(new_records) - success
    logging.info("Inserted %d opportunities, %d failed.", success, fail)

    # --- 8. Save updated leads ---
    leads.to_csv(path, index=False)
    return path
