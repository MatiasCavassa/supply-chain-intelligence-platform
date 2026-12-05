# Exploratory Data Analysis & Hierarchy Discovery (`nb_exploratory_data_analysis_and_hierarchies`)

## What This Step Is About
This notebook performs exploratory data analysis (EDA) on the curated Silver dataset (`lh_supplychain_200_silver.dbo.silver_supply_chain_orders`, ~200,000 rows) before feature engineering, predictive modeling, and star-schema design:
- **Profiling & Target Checks:** Audits missingness, numeric summary statistics, `Late_delivery_risk` class balance, `Derived_Operational_Cost` quantiles, and late risk across `Order_Status`.
- **Hierarchy Validation:** Confirms multi-level product (`Department_Name` → `Category_Name` → `Product_Name`) and geographic (`Market` → `Order_Region` → `Order_Country` → `Order_State` → `Order_City`) structures.
- **Visual & Temporal Exploration:** Inspects correlations, delivery status counts, top sales categories, shipping mode risk/cost, regional risk (≥ 50 orders), customer segments/departments, order seasonality/hour patterns, and Mutual Information feature screening.

## FinOps & Scale Note
Running full multi-chart EDA on ~200,000 rows in Pandas uses driver memory for `.toPandas()` and plotting. Keep exploratory profiling focused on targeted checks and avoid scheduling heavy interactive EDA notebooks unnecessarily in production pipelines so Fabric capacity units remain focused on production transformations and scoring.