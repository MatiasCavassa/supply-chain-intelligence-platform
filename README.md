# Supply Chain Intelligence Platform

End-to-end supply chain analytics, predictive modeling, conversational BI, and exception triage built with **Microsoft Fabric**, **Azure Blob Storage**, **Power BI**, and **Microsoft Copilot Studio**.

> **Project Walkthrough & Architecture Notes:** Designed to demonstrate how data engineering, machine learning, semantic modeling, AI agents, and operational workflows connect into a single governed solution.

## Solution Overview
Supply chain teams need both **forward-looking risk/cost visibility** and **actionable follow-through**. This solution combines:
- **Medallion Architecture (`Bronze` → `Silver` → `Gold` + `Governance Warehouse`)**: Staged ingestion via Dataflow Gen2 (`lh_supplychain_100_bronze.dbo.bronze_supply_chain_orders`), interactive cleansing and `Derived_Operational_Cost` feature engineering in a Silver notebook via Data Wrangler (`lh_supplychain_200_silver.silver_supply_chain_orders`), hierarchy-driven Star Schema modeling, and a governance layer for ticket triage and feedback write-back.
- **Resilient Pipeline Orchestration (`pl_supply_chain_daily_orchestration`)**: Automated Fabric Data Pipeline coordinating sequential ingestion/wrangling, parallel AutoML batch scoring, conditional Gold layer branching, and semantic model refresh.
- **Predictive ML & 90-Day Simulation**: Models for **Late Delivery Risk** and **Derived Operational Cost** (capturing cases where costs after discounts outweigh profit), paired with a 90-day simulated order batch scored through the models.
- **Role-Based Fabric Org App (`Supply Chain Intelligence Portal`)**: Two audiences—**Business Users** (executive/operational reporting, Copilot Studio assistant, and business ticket/feedback forms) and **Data Scientists** (full technical views, notebooks, models, data layers, and a **Tickets Triage** sheet).
- **AI Agent & Ticketing Loop**: A **Copilot Studio** agent grounded on a **Fabric Data Agent** and the **Gold Semantic Model** to answer business questions, alongside a ticket/feedback write-back workflow.

## Visual Tour

- **Fabric Task Flow:** ![Task Flow](assets/01-task-flow.png)
- **Pipeline & Orchestration:** ![Pipeline](assets/02-Pipeline-Orchestration.png)
- **Org App Portal & Audiences:** ![Org App Portal](assets/03-org-app-portal.png)
- **Business Report:** ![Business Report](assets/04-powerbi-business-overview.png)
- **Data Science Report — Tickets Triage:** ![Tickets Triage](assets/05-powerbi-tickets-triage.png)

## Pipeline Orchestration & Resilience
The end-to-end batch workflow is orchestrated via **`pl_supply_chain_daily_orchestration`** to balance throughput, fault isolation, and compute efficiency:

1. **Sequential Ingestion & Silver Preparation**: `Ingest Raw Data` (Dataflow Gen2) $\rightarrow$ `Cleaning and Wrangling` $\rightarrow$ `Feature Engineering`. Critical upstream failures route to an `Ingestion Fail` activity with dynamic `concat`/`coalesce` error payloads and `pipeline().RunId` context for rapid triage.
2. **Parallel ML Batch Scoring**: `Auto ML Late Delivery Risk` and `Auto ML Derived Operational Cost` execute concurrently after feature engineering to minimize runtime without table write contention.
3. **Graceful Degradation (`Check ML Scoring Success`)**: Connected via `On completion` dependencies, an `If Condition` activity evaluates whether both AutoML notebooks succeeded:
   - **True Path**: Builds `Relational Star Schema`, executes `Future Simulation Scoring` (+90-day projected orders), and triggers `Semantic model refresh`.
   - **False Path**: Still builds `Relational Star Schema` from historical/Silver records and refreshes the semantic model—skipping future simulation scoring so core BI reporting remains available even if an ML run degrades.

## Key Architectural Decisions & Trade-Offs
- **Dataflow Gen2 + Data Wrangler**: Dataflow Gen2 handles initial ingestion and structural standardization, while Data Wrangler inside a notebook supports interactive data profiling, cleansing, and reproducible Python code generation.
- **Pandas + Data Wrangler at ~200,000 Rows (Data Size Disclaimer)**: Converting the Bronze Spark table to a Pandas DataFrame (`.toPandas()`) and back (`spark.createDataFrame(...)`) pulls data into the driver node. For ~200,000 rows and 50+ columns, this is practical for interactive Data Wrangler profiling, column pruning (`Product_Description`, `Product_Image`), and deriving `Derived_Operational_Cost` (`Sales_per_customer - Benefit_per_order`) as long as the driver has sufficient memory. For significantly larger datasets or heavy production runs, equivalent transformations should be pushed down to native PySpark/Delta operations to avoid driver memory bottlenecks.
- **Graceful Degradation Over Hard Failure in Gold**: Gating only the 90-day simulation branch behind ML scoring success ensures core dimensional reporting updates reliably while preventing partial or stale predictions from entering future projections.
- **Local EDA vs. Fabric Compute (FinOps)**: Exploratory data analysis, visual profiling, and hierarchy discovery are executed locally in VS Code rather than scheduled inside the Fabric pipeline, reserving F2 capacity units for production transformations and scoring.
- **Two Power BI Reports & Two Org App Audiences**: Separates everyday business consumption and Q&A from MLOps/data science inspection and ticket triage while sharing a single analytical foundation.
- **Static Baseline Dataset in v1**: Uses a static baseline dataset from Azure Blob Storage for full-refresh ingestion in this version, with simulated incremental/streaming batches planned as a next step.

## Repository Contents
- `assets/` — Screenshots and diagrams supporting the documentation and walkthrough.
- `dataflows/` — Dataflow Gen2 Power Query template (`.pqt`) and M script (`.pq`) for Bronze layer ingestion and schema standardization.
- `pipelines/` — Fabric Data Pipeline definition/JSON export and orchestration notes for `pl_supply_chain_daily_orchestration`.
- `notebooks/` — End-to-end Python notebooks for Silver Data Wrangler cleansing (`nb_silver_cleaning_and_wrangling`), EDA/hierarchies, feature engineering, AutoML scoring, and Star Schema/90-day simulation.
- `sql/` — SQL scripts/stored procedures for ticket triage and write-back governance.
- `docs/` — Step-by-step notes on environment setup, data modeling, and the Org App / Copilot Studio integration.

## Future Enhancements
- Simulate incremental and streaming ingestion batches into the pipeline.
- Expand model monitoring, threshold tuning, and automated triage rules.
