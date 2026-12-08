# Pipeline Orchestration (`pl_supply_chain_daily_orchestration`)

## Overview
`pl_supply_chain_daily_orchestration` automates the end-to-end Fabric workflow on a daily schedule, moving data from ingestion and Silver preparation through ML scoring, Gold star-schema modeling, 90-day forward simulation/scoring, and semantic model refresh.

## Flow & Branching
- **Ingestion & Preparation:** Starts with Dataflow Gen2 (`df_ingest_raw_supply_chain_data`) into Bronze, followed by Silver cleaning/wrangling and feature engineering.
- **Parallel ML & Star Schema:** Runs the Late Delivery Risk and Derived Operational Cost AutoML scoring steps in parallel, gated on success before Relational Star Schema builds Gold dimensions and fact tables.
- **90-Day Simulation & Refresh:** Executes Future Simulation Scoring on the success path after Relational Star Schema, then triggers a Semantic Model refresh so reports reflect updated tables and predictions.

## Resilience, Cadence & Notes
- **Schedule & Scope:** Scheduled daily over a static baseline dataset from Azure Blob Storage for this v1 build; incremental/CDC feeds and automated failure notifications are planned next steps.
- **Reliability:** Uses retries on transient compute/storage steps, `On success` dependencies before downstream Gold/simulation stages, and explicit failure handling on critical steps.