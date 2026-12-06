# Feature Engineering & Order-Level Modeling Table (`nb_feature_engineering`)

## What This Step Is About
This notebook bridges curated Silver line-item data (`lh_supplychain_200_silver.dbo.silver_supply_chain_orders`) and predictive AutoML scoring by engineering order-level features (`lh_supplychain_200_silver.dbo.silver_orders_for_automl`):
- **Line-Level Enrichment & Filtering:** Extracts `Order_Hour` and `Is_Afternoon_Order` from `order_date_DateOrders` and flags eligible delivery orders (`Is_Valid_Delivery_Order = 1`, excluding `CANCELED` and `SUSPECTED_FRAUD` statuses).
- **Grain Shift (`Line-Item` → `Order_Id`):** Aggregates valid line items to one row per `Order_Id` with pre-shipment attributes (`Shipping_Mode`, `Days_for_shipment_scheduled`, `Market`, `Order_Region`, `Order_Hour`, `Is_Afternoon_Order`) and basket-level metrics (`Unique_Categories_Count`, `Unique_Departments_Count`, `Total_Order_Quantity`, `Total_Order_Price`, `Total_Line_Items`).
- **Multi-Category Basket Preservation:** Pivots `Category_Name` into binary `Has_Cat_<Category>` (`1`/`0`) indicators so orders containing multiple product categories retain all category signals without duplicating order rows.

## FinOps & Performance Notes
- **In-Memory Reuse:** Filters valid orders directly from the enriched Spark DataFrame in memory rather than re-reading `silver_supply_chain_orders` from Delta storage mid-notebook.
- **Single-Pass Column Aliasing:** Renames pivoted category columns in a single `.select(...)` projection instead of looping `.withColumnRenamed(...)` repeatedly, avoiding unnecessary Spark logical plan growth.