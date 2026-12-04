# Silver Layer Cleansing & Feature Engineering (`nb_silver_cleaning_and_wrangling`)

## What This Step Is About
This notebook implements the **Silver Layer** transformation in our Microsoft Fabric Medallion architecture:
- **Source:** Reads raw supply chain order records from `lh_supplychain_100_bronze.dbo.bronze_supply_chain_orders` (ingested from Azure Blob Storage via Dataflow Gen2).
- **Transformation:** Uses **Data Wrangler** on a Pandas DataFrame to prune unneeded columns (`Product_Description`, `Product_Image`) and derive `Derived_Operational_Cost` (`Sales_per_customer - Benefit_per_order`).
- **Target:** Writes the cleaned dataset as a Delta table (`silver_supply_chain_orders`) to the Silver Lakehouse (`lh_supplychain_200_silver`) for downstream EDA, star schema modeling, and machine learning.

## Why Data Wrangler in a Notebook Alongside Dataflow Gen2?
- **Dataflow Gen2** handles serverless ingestion, header promotion, naming standardization, and initial type alignment into Bronze/Silver.
- **Data Wrangler** inside a Fabric notebook provides a visual data-science workspace to inspect columns, run interactive cleansing, and generate reproducible Pandas code directly in the notebook—complementing downstream Python/Scikit-Learn workflows.

## Data Size Disclaimer: Pandas + Data Wrangler (~200,000 Rows)
Converting a Spark table to a Pandas DataFrame via `.toPandas()` and back via `spark.createDataFrame(...)` pulls the dataset into driver memory. For **~200,000 rows** (around 53 columns in this dataset), this round-trip is practical for interactive Data Wrangler cleansing and prototyping in Fabric, **provided the Spark driver/session has sufficient memory**. If the dataset grows significantly larger in future iterations or production workloads, equivalent transformations should be pushed down to native PySpark/Delta operations to avoid driver memory bottlenecks.
