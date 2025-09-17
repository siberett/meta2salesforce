"""
DAG: meta_leads

Summary:
    This Airflow DAG orchestrates the end-to-end automation of extracting leads 
    from Facebook Ads, processing and cleaning them, enriching with Salesforce 
    data, and inserting new Accounts and Opportunities into Salesforce. It is 
    the central pipeline of the MVP for automating lead ingestion and CRM 
    integration.

Workflow Steps:
    1. check_facebook_token_task:
       Refreshes the Facebook access token if it is close to expiring.

    2. get_pgo_leads & get_latam_leads:
       Extracts raw leads from the PGO and LATAM ad accounts in Facebook Ads.

    3. concat_leads:
       Concatenates leads from multiple ad accounts into a single CSV.

    4. filter_recent_leads:
       Filters leads to only include those created in the last 24 hours.

    5. flatten_lead_fields:
       Expands nested lead "raw_data" fields into flat tabular columns.

    6. data_cleaning:
       Cleans and standardizes lead data:
         - Deduplicates on (CourseID, Email)
         - Normalizes email, name, and date fields.

    7. enrich_leads_with_account_id:
       Queries Salesforce to check if leads already have associated Accounts 
       (matched by email or phone). Adds `account_sf_id` where found.

    8. data_quality_check:
       Validates schema, completeness, and uniqueness of lead data. Skips 
       pipeline execution if critical issues are found.

    9. split_leads:
       Splits the dataset into leads with existing Accounts vs. leads without 
       Accounts.

    10. create_new_accounts:
        Inserts new Salesforce Accounts for leads without existing Accounts.

    11. opportunities_for_new_accounts:
        Inserts Salesforce Opportunities for leads that just received new 
        Accounts.

    12. opportunities_for_existing_accounts:
        Inserts Salesforce Opportunities for leads that already had Accounts.

Inputs:
    - Facebook Ad Account IDs (stored in Airflow Variables: meta_ad_account_pgo_id, meta_ad_account_latam_id)
    - Salesforce credentials (stored in Airflow Variables)
    - Leads extracted via the Facebook Graph API

Outputs:
    - CSV files containing raw, cleaned, enriched, and split leads
    - Inserted Accounts and Opportunities in Salesforce

Notes:
    - DAG is scheduled daily (`@daily`).
    - Retries are configured for API calls to handle transient failures.
    - AirflowSkipException is used for controlled skipping when no data is available.
    - Currently configured for Salesforce sandbox (`domain='test'`).    
"""

from airflow.decorators import dag, task

from airflow.exceptions import AirflowSkipException
from airflow.hooks.base import BaseHook
from airflow.models import Variable

from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import get_current_context

import os
import logging
import ast
from datetime import datetime, timedelta, timezone
import pandas as pd

from include.utils.meta import check_facebook_token, get_leads
from include.utils.salesforce import check_account_bulk, insert_new_accounts, insert_new_opportunities
from include.utils.functions import normalize_closedate


default_args = {
    'retries': 1,
    'retry_delay': timedelta(seconds=5),
    'execution_timeout': timedelta(seconds=5),
}

@dag(
    start_date=datetime(2023, 1, 1),
    schedule='@daily',
    default_args=default_args,
    catchup=False, # we dont want to run any non triggered past dagruns
    tags=['catalog', 'pgoges'] # categorize and filter dags
)

def meta_leads():

    @task
    def check_facebook_token_task():
        check_facebook_token()

    @task(retries=3, retry_delay=timedelta(minutes=1), execution_timeout=timedelta(minutes=10))
    def get_leads_account1():
        return get_leads(Variable.get('meta_ad_account_1_id'), 'leads_account1')

    @task(retries=3, retry_delay=timedelta(minutes=1), execution_timeout=timedelta(minutes=10))
    def get_leads_account2():
        return get_leads(Variable.get('meta_ad_account_2_id'), 'leads_account2')
    
    @task
    def concat_leads(*file_paths: str) -> str:

        dfs = []
        for path in file_paths:
            try:
                df = pd.read_csv(path)
                if not df.empty:
                    dfs.append(df)
            except FileNotFoundError:
                logging.warning("File not found: %s. Skipping.", path)
                continue

        if not dfs:
            logging.warning("No valid files to concatenate.")
            raise AirflowSkipException("No leads")

        concatenated_df = pd.concat(dfs, ignore_index=True)
        path = '/usr/local/airflow/include/tmp/leads.csv'
        concatenated_df.to_csv(path, index=False)
        logging.info("Concatenated %d files into %s", len(dfs), path)
        return path
    
    @task
    def filter_recent_leads(leads_path: str, days: int = 1) -> str:
        if not os.path.exists(leads_path):
            logging.warning("Leads file not found: %s", leads_path)
            raise AirflowSkipException("No leads file to filter.")

        leads = pd.read_csv(leads_path)
        if leads.empty:
            logging.warning("Leads file is empty: %s", leads_path)
            raise AirflowSkipException("No leads to filter.")

        # Convert created_time to datetime
        leads['date'] = pd.to_datetime(leads['created_time'], errors='coerce')
        if leads['date'].isna().all():
            logging.warning("All created_time values are invalid in %s", leads_path)
            raise AirflowSkipException("No valid dates to filter.")

        # Get DAG execution date from context
        context = get_current_context()
        execution_date = context.get("execution_date", datetime.now(timezone.utc))

        # Compute the threshold datetime
        threshold_date = execution_date - timedelta(days=days)

        # Filter leads
        recent_leads = leads[leads['date'] >= threshold_date].copy()

        if recent_leads.empty:
            logging.info("No recent leads found since %s", threshold_date)
            raise AirflowSkipException("No recent leads to process.")

        # Save filtered leads
        output_dir = '/usr/local/airflow/include/tmp'
        os.makedirs(output_dir, exist_ok=True)
        recent_leads_path = os.path.join(output_dir, 'recent_leads.csv')
        recent_leads.to_csv(recent_leads_path, index=False)
        logging.info("Saved %d recent leads to %s", len(recent_leads), recent_leads_path)

        return recent_leads_path
    
    @task
    def flatten_lead_fields(path):
        leads = pd.read_csv(path)

        rows = []
        for _, row in leads.iterrows():
            base = row.drop('raw_data').to_dict()
            raw_list = row.get('raw_data') or []

            # Si raw_list es string, convertir a lista
            if isinstance(raw_list, str):
                try:
                    raw_list = ast.literal_eval(raw_list)
                except Exception:
                    raw_list = []

            # Mantener la fila original + flatten
            new_row = base.copy()
            for item in raw_list:
                new_row[item["name"]] = item.get("values", [None])[0]

            rows.append(new_row)

        flattened_leads = pd.DataFrame(rows)
        flattened_leads.to_csv(path, index=False)
        return path

    @task
    def data_cleaning(leads_path):
        leads = pd.read_csv(leads_path)

        # deduplication
        leads = leads.drop_duplicates(subset=['CourseID', 'Email'])

        # string format

        leads['Email'] = leads['Email'].str.lower().str.strip()
        leads['FirstName'] = leads['FirstName'].str.title().str.strip()
        leads['LastName'] = leads['LastName'].str.title().str.strip()

        # date format
        leads['DateClose'] = normalize_closedate(leads, 'DateClose')

        leads.to_csv(leads_path, index='False')
        return leads_path

    @task
    def enrich_leads_with_account_id(leads_path):
        return check_account_bulk(leads_path)
    
    @task
    def data_quality_check(leads_path):
        leads = pd.read_csv(leads_path)

        errors = []
        # 1. column presence
        required_colums = ['CourseID', 'OwnerID']
        for col in required_colums:
            if col not in leads.columns:
                errors.append(f"Missing required column: {col}")

        if errors:
            raise AirflowSkipException(f"Schema errors: {errors}")
        
        # 2. completness
        for col in ['CourseID', 'OwnerID', 'Email', 'Phone']:
            null_count = leads[col].isnull().sum()
            if null_count > 0:
                errors.append(f"Column {col} has {null_count} null values")

        # 3. uniqueness
        dup_ids = leads["id"].duplicated().sum()
        if dup_ids > 0:
            errors.append(f"lead_id has {dup_ids} duplicates")

        # 4. validity
   
        # 5. consistency checks

        logging.warning(errors)
        return leads_path

    @task
    def split_leads(leads_path: str) -> dict:

        if not os.path.exists(leads_path):
            logging.error("Leads file not found: %s", leads_path)
            raise FileNotFoundError(f"{leads_path} does not exist")
        
        leads = pd.read_csv(leads_path)

        if leads.empty:
            logging.warning("Leads file is empty: %s", leads_path)
            raise AirflowSkipException("No leads to process")
        
        if 'account_sf_id' not in leads.columns:
            logging.error("Column 'account_sf_id' not found in leads DataFrame")
            raise KeyError("'account_sf_id' column is required")
        
        leads_with_account = leads[leads['account_sf_id'].notnull()].copy()
        leads_without_account = leads[leads['account_sf_id'].isnull()].copy()

        output_dir = '/usr/local/airflow/include/tmp'

        path_with = os.path.join(output_dir, 'leads_with_account.csv')
        path_without = os.path.join(output_dir, 'leads_without_account.csv')

        leads_with_account.to_csv(path_with, index=False)
        leads_without_account.to_csv(path_without, index=False) 
        
        logging.info("Leads split completed: %d with account, %d without account",
                    len(leads_with_account), len(leads_without_account))

        return {
            "with_account": path_with,
            "without_account": path_without
        }
    
    @task(execution_timeout=timedelta(minutes=10))
    def create_new_accounts(leads_path):
        return insert_new_accounts(leads_path)
    
    @task(execution_timeout=timedelta(minutes=10))
    def opportunities_for_existing_accounts(leads_path):
        return insert_new_opportunities(leads_path)

    @task(execution_timeout=timedelta(minutes=10))
    def opportunities_for_new_accounts(leads_path):
        return insert_new_opportunities(leads_path)

    # extract leads
    leads1 = get_leads_account1()
    leads2 = get_leads_account2()

    # concatenate leads from different accounts for processing
    leads = concat_leads(leads1, leads2)

    # filter leads from the last 24 hours
    recent_leads = filter_recent_leads(leads)

    # flatten the raw data of each lead
    flatten_leads = flatten_lead_fields(recent_leads)

    # data cleaning
    cleant_data = data_cleaning('/usr/local/airflow/include/tmp/recent_leads.csv')
    
    # identify if the leads already have an account in the CRM
    enriched_leads = enrich_leads_with_account_id(cleant_data)

    data_check = data_quality_check(enriched_leads)

    # split leads into those with and without accounts for different processing
    split = split_leads(data_check)

    # create accounts and  opportunities for leads that did not have an accoun
    new_accounts = create_new_accounts(split['without_account'])
    new_accounts_opportunities = opportunities_for_new_accounts(new_accounts)

    # create opportunities for leads that already had an account
    existing_accounts_opportunities = opportunities_for_existing_accounts(split['with_account'])

    check_facebook_token_task() >> [leads1, leads2] >> leads >> recent_leads >> flatten_leads >> cleant_data >> enriched_leads >> data_check 
    split >> new_accounts >> new_accounts_opportunities  
    split >> existing_accounts_opportunities

meta_leads()
# astro dev run dags test meta_leads 2025-01-01