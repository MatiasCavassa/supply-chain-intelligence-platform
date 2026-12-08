# Ingestion with Dataflow Gen2 (`df_ingest_raw_supply_chain_data`)

## Overview
The ingestion step extracts the baseline dataset from Azure Blob Storage using **Dataflow Gen2** (`df_ingest_raw_supply_chain_data`) and materializes it into the Bronze Lakehouse (`lh_supplychain_100_bronze`) as a Delta table (`raw_supply_chain_orders`), preserving an immutable landing layer before downstream Silver cleansing and wrangling.

## Source & Destination
- **Source:** Baseline CSV sourced from the [DataCo Supply Chain Dataset on Kaggle](https://www.kaggle.com/datasets/saicharankomati/dataco-supply-chain-dataset/data), staged in Azure Blob Storage and read via Dataflow Gen2 (Power Query Online).
- **Destination:** `lh_supplychain_100_bronze` (Bronze Lakehouse), table `raw_supply_chain_orders`, configured with a **Replace** update method for full-refresh baseline runs without duplicating rows.

## Transformations, Schema Drift & Pipeline Role
- **Header & Type Standardization:** Promotes column headers, converts core fields to appropriate types (dates, numeric/decimal financial and quantity fields, text dimensions), and normalizes column naming.
- **Schema Drift & Resilience:** Uses defensive Power Query handling (such as checking column presence or ignoring missing optional fields via `MissingField.Ignore`) alongside Fabric Data Pipeline retry and failure-alert policies so upstream column changes or transient storage issues do not silently fail runs.
- **Enterprise Context & Pipeline Flow:** In production environments, ingestion is automated via connectors/pipelines and CDC or incremental streams rather than manual CSV uploads; for this v1 baseline iteration, Dataflow Gen2 runs as the first step in the pipeline (`df_ingest_raw_supply_chain_data`) feeding downstream Silver cleaning (`nb_silver_cleaning_and_wrangling`), feature engineering, modeling/simulation, and semantic model refresh.