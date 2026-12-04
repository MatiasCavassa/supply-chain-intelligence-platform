# Supply Chain Intelligence Platform

End-to-end supply chain analytics, predictive modeling, conversational BI, and exception triage built with **Microsoft Fabric**, **Azure Blob Storage**, **Power BI**, and **Microsoft Copilot Studio**.

> **Project Walkthrough & Architecture Notes:** Designed to demonstrate how data engineering, machine learning, semantic modeling, AI agents, and operational workflows connect into a single governed solution.

## Solution Overview
Supply chain teams need both **forward-looking risk/cost visibility** and **actionable follow-through**. This solution combines:
- **Medallion Architecture (`Bronze` → `Silver` → `Gold` + `Governance Warehouse`)**: Staged ingestion via Dataflow Gen2, interactive cleansing via Data Wrangler, hierarchy-driven Star Schema modeling, and a governance layer for ticket triage and feedback write-back.
- **Predictive ML & 90-Day Simulation**: Models for **Late Delivery Risk** and **Derived Operational Cost** (capturing cases where costs after discounts outweigh profit), paired with a 90-day simulated order batch scored through the models.
- **Role-Based Fabric Org App (`Supply Chain Intelligence Portal`)**: Two audiences—**Business Users** (executive/operational reporting, Copilot Studio assistant, and business ticket/feedback forms) and **Data Scientists** (full technical views, notebooks, models, data layers, and a **Tickets Triage** sheet).
- **AI Agent & Ticketing Loop**: A **Copilot Studio** agent grounded on a **Fabric Data Agent** and the **Gold Semantic Model** to answer business questions, alongside a ticket/feedback write-back workflow.

## Visual Tour

- **Fabric Task Flow:** ![Task Flow](assets/01-task-flow.png)
- **Pipeline & Orchestration:** ![Pipeline](assets/02-Pipeline-Orchestration.png)
- **Org App Portal & Audiences:** ![Org App Portal](assets/03-org-app-portal.png)
- **Business Report:** ![Business Report](assets/04-powerbi-business-overview.png)
- **Data Science Report — Tickets Triage:** ![Tickets Triage](assets/05-powerbi-tickets-triage.png)

## Key Architectural Decisions & Trade-Offs
- **Dataflow Gen2 + Data Wrangler**: Dataflow Gen2 handles initial ingestion and structural standardization, while Data Wrangler inside a notebook supports interactive data profiling, cleansing, and reproducible Python code generation.
- **Two Power BI Reports & Two Org App Audiences**: Separates everyday business consumption and Q&A from MLOps/data science inspection and ticket triage while sharing a single analytical foundation.
- **Static Baseline Dataset in v1**: Uses a static baseline dataset from Azure Blob Storage for full-refresh ingestion in this version, with simulated incremental/streaming batches planned as a next step.

## Repository Contents
- `assets/` — Screenshots and diagrams supporting the documentation and walkthrough.
- `dataflows/` — Dataflow Gen2 Power Query template (`.pqt`) and M script (`.pq`) for Bronze layer ingestion and schema standardization.
- `notebooks/` — End-to-end Python notebooks for wrangling, EDA/hierarchies, feature engineering, AutoML scoring, and Star Schema/90-day simulation.
- `sql/` — SQL scripts/stored procedures for ticket triage and write-back governance.
- `docs/` — Step-by-step notes on environment setup, data modeling, and the Org App / Copilot Studio integration.

## Future Enhancements
- Simulate incremental and streaming ingestion batches into the pipeline.
- Expand model monitoring, threshold tuning, and automated triage rules.
