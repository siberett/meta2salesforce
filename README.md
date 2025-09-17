# Lead Automation MVP (Facebook → Salesforce)

## Overview

This MVP automates the ingestion of Facebook leads into Salesforce using Apache Airflow, managed via Astro. It extracts leads from multiple Facebook Ad Accounts, cleans and validates them, enriches them with Salesforce Account IDs, and inserts new Accounts and Opportunities into Salesforce. The pipeline ensures data consistency, reduces manual work, and provides a reproducible framework for scaling lead automation.

## Architecture

- Orchestration: Apache Airflow (managed via Astro)
- Source: Facebook Graph API (Marketing API SDK)
- Destination: Salesforce CRM (REST/Bulk API)
- Data Processing: Python (pandas, numpy)
- Storage: Temporary CSV files within Airflow environment

## Workflow

flowchart TD
A[Check Facebook Token] --> B[Extract Leads (PGO, LATAM)]
B --> C[Concatenate Leads]
C --> D[Filter Recent Leads]
D --> E[Flatten Lead Fields]
E --> F[Data Cleaning]
F --> G[Enrich with Salesforce Account IDs]
G --> H[Data Quality Check]
H --> I[Split Leads]
I -->|Without Account| J[Insert New Accounts]
I -->|With Account| K[Insert Opportunities for Existing Accounts]
J --> L[Insert Opportunities for New Accounts]

## Components & Features

- **Facebook Lead Extraction (facebook_leads.py)**: automatic token refresh, fetch leads from active ads, save raw leads to CSV.
- **Salesforce Integration (salesforce_integration.py)**: connect via simple_salesforce, check existing Accounts, insert new Accounts and Opportunities, enrich leads with Salesforce IDs.
- **Airflow DAG (meta_leads_dag.py)**: orchestrates extraction, concatenation, filtering, flattening, cleaning, enrichment, data quality check, splitting, and Salesforce insertion; includes retries, timeouts, and failure handling.
- **Utilities (utils/)**: helper functions for date normalization, CSV handling, and other transformations.
- **Key Features**: incremental extraction of recent leads, deduplication and normalization, data quality checks (schema, completeness, uniqueness), bulk Salesforce insertion, configurable via Airflow Variables.

## Requirements

- Python 3.0 +
- Apache Airflow +
- Astro CLI
- Python libraries: pandas, numpy, requests, facebook_business, simple_salesforce

## Setup

Clone the repository and install dependencies:
git clone https://github.com/your-username/lead-automation-mvp.git  
cd lead-automation-mvp

Set the following Airflow Variables:

- meta_app_id
- meta_app_secret
- meta_access_token
- salesforce_username
- salesforce_password
- salesforce_security_token
- meta_ad_account_pgo_id
- meta_ad_account_latam_id

Deploy and run DAG using Astro:
astro dev start
