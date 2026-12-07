# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ea20eb47-1f44-4df4-99f1-4423194e685f",
# META       "default_lakehouse_name": "lh_supplychain_200_silver",
# META       "default_lakehouse_workspace_id": "29846b14-f761-4298-a179-490643a070c0",
# META       "known_lakehouses": [
# META         {
# META           "id": "ea20eb47-1f44-4df4-99f1-4423194e685f"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Feature Engineering: Order-Level Modeling Dataset (`silver_orders_for_automl`)
# 
# Transforms line-item records in **`lh_supplychain_200_silver.dbo.silver_supply_chain_orders`** into an order-level feature table (**`silver_orders_for_automl`**, 1 row per `Order_Id`) ready for AutoML training and scoring.
# 
# ### Pipeline Flow
# 1. **Line-Level Enrichment:** Extract order hour features and flag valid delivery orders (excluding `CANCELED` and `SUSPECTED_FRAUD` records) back into `silver_supply_chain_orders`.
# 2. **Order-Level Base Aggregations:** Roll up valid line items to `Order_Id` with shipping, temporal, regional, and basket-size metrics.
# 3. **Multi-Category Basket Encoding:** Pivot `Category_Name` into `Has_Cat_<Category>` binary flags (`1`/`0`) so multi-category orders retain full product-mix signals.
# 4. **Join & Materialize:** Combine base order metrics and category flags into `lh_supplychain_200_silver.dbo.silver_orders_for_automl`.#

# MARKDOWN ********************

# ## 1. Imports & Setup
# Load PySpark SQL functions used across enrichment, aggregation, and pivoting steps.

# CELL ********************

from pyspark.sql import functions as F

print("PySpark functions imported successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Line-Level Enrichment & Delivery Eligibility Flag
# Derive `Order_Hour`, `Is_Afternoon_Order`, and `Is_Valid_Delivery_Order` on `silver_supply_chain_orders`, then overwrite the Delta table with `overwriteSchema` enabled so downstream Gold/Star Schema steps can also use these flags.

# CELL ********************

# Read the cleaned Silver line-item Delta table
silver_df = spark.table("lh_supplychain_200_silver.dbo.silver_supply_chain_orders")

# Derive temporal features and exclude canceled/fraudulent orders from delivery modeling
silver_enriched_df = (
    silver_df
    .withColumn("Order_Hour", F.hour(F.col("order_date_DateOrders")))
    .withColumn("Is_Afternoon_Order", F.when(F.col("Order_Hour") >= 12, 1).otherwise(0))
    .withColumn(
        "Is_Valid_Delivery_Order",
        F.when(F.col("Order_Status").isin("CANCELED", "SUSPECTED_FRAUD"), 0).otherwise(1),
    )
)

# Persist enriched columns back to the Silver table with schema evolution enabled
(
    silver_enriched_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_200_silver.dbo.silver_supply_chain_orders")
)

print("silver_supply_chain_orders updated with Order_Hour, Is_Afternoon_Order, and Is_Valid_Delivery_Order.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Filter Valid Orders & Build Order-Level Base Aggregations
# Filter to valid delivery orders (`Is_Valid_Delivery_Order == 1`) and aggregate line items to one row per `Order_Id` with pre-shipment attributes and basket totals.

# CELL ********************

# Reuse the enriched DataFrame in memory (avoiding a redundant table read) and keep valid delivery orders
df_valid = silver_enriched_df.filter(F.col("Is_Valid_Delivery_Order") == 1)

# Aggregate line-item records to Order_Id grain
df_order_base = (
    df_valid
    .groupBy("Order_Id")
    .agg(
        F.first("Late_delivery_risk").alias("Late_delivery_risk"),
        F.first("Shipping_Mode").alias("Shipping_Mode"),
        F.first("Days_for_shipment_scheduled").alias("Days_for_shipment_scheduled"),
        F.first("Order_Hour").alias("Order_Hour"),
        F.first("Is_Afternoon_Order").alias("Is_Afternoon_Order"),
        F.first("Market").alias("Market"),
        F.first("Order_Region").alias("Order_Region"),
        F.countDistinct("Category_Name").alias("Unique_Categories_Count"),
        F.countDistinct("Department_Name").alias("Unique_Departments_Count"),
        F.sum("Order_Item_Quantity").alias("Total_Order_Quantity"),
        F.sum("Order_Item_Product_Price").alias("Total_Order_Price"),
        F.count("Order_Item_Id").alias("Total_Line_Items"),
    )
)

print(f"Base order-level features computed. Unique valid orders: {df_order_base.count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Multi-Category Basket Encoding (`Has_Cat_*`)
# Sanitize `Category_Name` values into valid Delta column names and pivot to `Order_Id` so every category present in an order gets a `1` (and `0` otherwise), preserving multi-category basket combinations.

# CELL ********************

# Sanitize category names for Delta column compatibility and pivot to 1/0 flags per Order_Id
df_cat_flags = (
    df_valid
    .withColumn("Clean_Category", F.regexp_replace(F.col("Category_Name"), "[^a-zA-Z0-9]", "_"))
    .groupBy("Order_Id")
    .pivot("Clean_Category")
    .agg(F.lit(1))
    .na.fill(0)
)

# Prefix pivoted category columns with 'Has_Cat_' using a single projection instead of iterative renames
cat_cols = [c for c in df_cat_flags.columns if c != "Order_Id"]
df_cat_flags = df_cat_flags.select(
    F.col("Order_Id"),
    *[F.col(c).alias(f"Has_Cat_{c}") for c in cat_cols],
)

print(f"Pivoted {len(cat_cols)} binary category indicator columns.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Join & Write Modeling Table (`silver_orders_for_automl`)
# Join the order-level base metrics with the pivoted category flags on `Order_Id` and write the final AutoML-ready Delta table to the Silver Lakehouse.

# CELL ********************

# Join base order aggregations with multi-category flags (1 unique row per Order_Id)
df_orders_automl = df_order_base.join(df_cat_flags, on="Order_Id", how="inner")

# Overwrite the modeling Delta table in the Silver Lakehouse
(
    df_orders_automl.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_200_silver.dbo.silver_orders_for_automl")
)

print(
    f"silver_orders_for_automl created! Unique Orders: {df_orders_automl.count()}, Total Columns: {len(df_orders_automl.columns)}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
