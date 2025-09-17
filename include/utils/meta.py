"""
Script: meta.py

Summary:
    This module handles authentication, token management, and lead extraction 
    from the Facebook Graph API for use within an Airflow pipeline. It is part 
    of the MVP for automating the ingestion of Facebook leads into Salesforce.

Main Components:
    1. get_long_lived_facebook_token(app_id, app_secret, token):
       Exchanges a short-lived Facebook access token for a long-lived token 
       and stores it in Airflow Variables along with its expiration date.

    2. check_facebook_token(threshold_days=5):
       Verifies if the current token is close to expiration. If the token is 
       expiring soon (within `threshold_days`), it refreshes the token.

    3. get_leads(ad_account_id, file_path, limit=100, sleep_time=0.5):
       Retrieves leads from all ACTIVE ads in a given Facebook Ad Account. 
       The leads are stored as a CSV file in the Airflow environment and 
       returned as a pandas DataFrame.

Inputs:
    - Airflow Variables: meta_app_id, meta_app_secret, meta_access_token, 
      meta_token_expire_date
    - Facebook Ad Account ID

Outputs:
    - Updated Airflow Variables with refreshed tokens
    - CSV file containing extracted leads
    - pandas DataFrame with lead data

Notes:
    - Includes logging for traceability and error handling.
    - Respects API rate limits with optional sleep times.
    - Designed to be integrated into an Airflow DAG as part of a lead automation pipeline.    

"""


import logging
import requests
import time

import pandas as pd

from airflow.models import Variable

from datetime import datetime, timedelta, timezone
from requests.exceptions import RequestException

from facebook_business.api import FacebookAdsApi
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.adobjects.ad import Ad
from facebook_business.exceptions import FacebookRequestError


def get_long_lived_facebook_token(app_id: str, app_secret: str, token: str) -> None:
    """
    Exchange a short-lived Facebook access token for a long-lived one
    and store it in Airflow Variables.
    """

    url = "https://graph.facebook.com/v22.0/oauth/access_token"
    params = {
        "grant_type": "fb_exchange_token",
        "client_id": app_id,
        "client_secret": app_secret,
        "fb_exchange_token": token,
    }

    try:
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()
    except RequestException as e:
        logging.error("Request to Graph API failed: %s", str(e))
        raise
    except ValueError:
        logging.error("Response from Graph API is not valid JSON")
        raise

    if "access_token" not in data:
        logging.error("Unexpected response from Graph API: %s", data)
        raise ValueError(f"Invalid response: {data}")
    
    if "expires_in" in data:
        expire_at = datetime.now() + timedelta(seconds=int(data["expires_in"]))
    else:
        try:
            debug_resp = requests.get(
                "https://graph.facebook.com/debug_token",
                params={
                    "input_token": data["access_token"],
                    "access_token": f"{Variable.get('meta_app_id')}|{Variable.get('meta_app_secret')}"
                },
                timeout=10
            )
            debug_resp.raise_for_status()
            debug_token = debug_resp.json()

            expire_ts = debug_token.get("data").get("expires_at") \
                        or debug_token.get("data").get("data_access_expires_at")

            if not expire_ts:
                raise ValueError(f"Debug token response missing expiration info: {debug_token}")

            expire_at = datetime.utcfromtimestamp(expire_ts)
        except RequestException as e:
            logging.error("Request to debug_token failed: %s", str(e))
            raise
          
    Variable.set("meta_access_token", data["access_token"])
    Variable.set("meta_token_expire_date", expire_at.isoformat())

    logging.info("Facebook long-lived token stored. Expires at: %s", expire_at.isoformat())


def check_facebook_token(threshold_days: int = 5) -> None:
    """
    Check if the current Facebook token is close to expiration.
    If it expires within `threshold_days`, refresh it.
    """
    expired_date = Variable.get("meta_token_expire_date", default_var=None)

    if expired_date:
        try:
            expired_at = datetime.fromisoformat(expired_date)
        except ValueError:
            logging.warning("Invalid expiration date format in Variable. Forcing refresh.")
            expired_at = datetime.now()
    else:
        logging.info("No expiration date found. Forcing refresh.")
        expired_at = datetime.now()

    if expired_at - datetime.now() < timedelta(days=threshold_days):
        try:
            logging.info("Refreshing Facebook token...")
            get_long_lived_facebook_token(
                Variable.get("meta_app_id"),
                Variable.get("meta_app_secret"),
                Variable.get("meta_access_token"),
            )
            logging.info("Facebook token refreshed successfully.")
        except Exception as e:
            logging.error("Error refreshing Facebook token: %s", str(e))
            # TODO: add email/Teams/Slack alert here
            raise
    else:
        logging.info("Facebook token is still valid until %s", expired_at.isoformat())

def get_leads(ad_account_id: str, file_path: str, limit: int = 100, sleep_time: float = 0.5) -> pd.DataFrame:
    """
    Fetch leads from all ACTIVE ads under a given Facebook Ad Account.

    Args:
        ad_account_id (str): The ID of the Ad Account (e.g., "act_123456789").
        limit (int): Maximum number of leads to request per ad (default=100).
        sleep_time (float): Pause between API calls to avoid rate limits (default=0.5 seconds).

    Returns:
        pd.DataFrame: DataFrame containing the collected leads with fields:
            - id
            - ad_id
            - adset_id
            - campaign_id
            - form_id
            - ad_name
            - platform
            - created_time
            - raw_data

    Raises:
        FacebookRequestError: If the Facebook Graph API request fails.
    """
    # Load credentials from Airflow Variables
    app_id = Variable.get("meta_app_id")
    app_secret = Variable.get("meta_app_secret")
    token = Variable.get("meta_access_token")

    # Initialize Facebook API
    FacebookAdsApi.init(app_id, app_secret, token, timeout=30)

    rows = []

    try:
        # Get ACTIVE ads in the account
        ads = AdAccount(ad_account_id).get_ads(
            fields=["id", "name", "effective_status"],
            params={"effective_status": ["ACTIVE"]}
        )
    except FacebookRequestError as e:
        logging.error("Error fetching ads for account %s: %s", ad_account_id, str(e))
        raise

    # Iterate over ads and fetch leads
    for ad in ads:
        try:
            leads = Ad(ad["id"]).get_leads(
                fields=[
                    "id", "created_time", "ad_id", "adset_id", "campaign_id",
                    "form_id", "platform", "field_data"
                ],
                params={"limit": limit}
            )

            for lead in leads:
                row = {
                    "id": lead.get("id"),
                    "ad_id": lead.get("ad_id"),
                    "adset_id": lead.get("adset_id"),
                    "campaign_id": lead.get("campaign_id"),
                    "form_id": lead.get("form_id"),
                    "ad_name": ad.get("name"),
                    "platform": lead.get("platform"),
                    "created_time": lead.get("created_time"),
                    "raw_data": lead.get("field_data")
                }
                rows.append(row)

        except FacebookRequestError as e:
            logging.error("Error fetching leads for ad %s: %s", ad["id"], str(e))
            continue  # Skip this ad and move on

        # Pause to avoid hitting rate limits
        time.sleep(sleep_time)

    if not rows:
        logging.warning("No leads found for Ad Account %s", ad_account_id)
        return pd.DataFrame()  # return empty DataFrame instead of None

    df = pd.DataFrame(rows)
    path = f"/usr/local/airflow/include/tmp/{file_path}.csv"
    df.to_csv(path, index=False)
    logging.info("Fetched %d leads from Ad Account %s", len(df), ad_account_id)

    return path

