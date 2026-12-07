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
# META         },
# META         {
# META           "id": "35434b21-7317-4076-b77f-078a79294937"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 90-Day Forward Demand Simulation & ML Scoring (`nb_90_day_forecast_simulation`)
# 
# Simulates forward order and line-item demand across a rolling ~3-month window (~90 days) after the latest historical date, scores both registered MLflow models (**`model_derived_operational_cost`** and **`model_late_delivery_risk`**), and publishes combined `Historical` + `Future_Forecast` tables into **`lh_supplychain_300_gold`**:
# - **Empirical Simulation:** Learns historical daily order volume, customer-geography pairs, shipping mode probabilities, basket sizes, and conditioned product/quantity/discount behavior without duplicating accounting formulas.
# - **Dual-Model Scoring:** Scores item-level operational cost/benefit and order-level late delivery risk (aligning multi-category `Has_Cat_*` flags to the training feature schema).
# - **Idempotent Gold Write-Back:** Clears prior `Future_Forecast` rows before appending fresh simulations and promotes latest `Target_Variable` metrics into `gold_ml_model_metrics`.


# MARKDOWN ********************

# ## 1. Imports & Source Tables
# Load PySpark, Delta Lake, MLflow, NumPy, and Pandas utilities, then read the Silver valid-orders table and Gold reference/fact tables.

# CELL ********************

from delta.tables import DeltaTable
import mlflow.sklearn
import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Load valid historical Silver line items and Gold dimension/fact tables
df_silver = (
    spark.table("lh_supplychain_200_silver.dbo.silver_supply_chain_orders")
    .filter(F.col("Is_Valid_Delivery_Order") == 1)
)
df_fact_current = spark.table("lh_supplychain_300_gold.dbo.gold_fact_orders")
dim_shipping = spark.table("lh_supplychain_300_gold.dbo.gold_dim_shipping_mode").toPandas()
dim_product = spark.table("lh_supplychain_300_gold.dbo.gold_dim_product").toPandas()
dim_geo = spark.table("lh_supplychain_300_gold.dbo.gold_dim_geography")

print("Source Silver and Gold tables loaded successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Compute Forecast Window & Historical Order Rate
# Determine the latest IDs and date bounds from historical records, define the forward window through the end of the 3rd calendar month (~90 days), and compute the historical average orders per day.

# CELL ********************

# Restrict historical bound calculation to Historical rows if Data_Split already exists
df_hist_scope = (
    df_fact_current.filter(F.col("Data_Split") == "Historical")
    if "Data_Split" in df_fact_current.columns
    else df_fact_current
)

bounds = df_hist_scope.select(
    F.max(F.col("Order_Id").cast("long")).alias("max_order_id"),
    F.max(F.col("Order_Item_Id").cast("long")).alias("max_item_id"),
    F.max(F.to_date("order_date_DateOrders")).alias("max_date"),
    F.min(F.to_date("order_date_DateOrders")).alias("min_date"),
    F.countDistinct("Order_Id").alias("total_hist_orders"),
).collect()[0]

max_order_id = int(bounds["max_order_id"])
max_item_id = int(bounds["max_item_id"])
start_date = pd.to_datetime(bounds["max_date"]) + pd.Timedelta(days=1)

# Extend through the end of the 3rd calendar month (~90-day horizon)
end_date = (start_date + pd.DateOffset(months=2)) + pd.offsets.MonthEnd(1)
forecast_days = (end_date - start_date).days + 1

# Learn historical average distinct orders per day
hist_days = max(
    (pd.to_datetime(bounds["max_date"]) - pd.to_datetime(bounds["min_date"])).days,
    1,
)
learned_orders_per_day = int(round(bounds["total_hist_orders"] / hist_days))

print(f"Simulating Future Window: {start_date.date()} to {end_date.date()} ({forecast_days} days)")
print(f"Learned Historical Daily Order Rate: {learned_orders_per_day} distinct orders/day")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Extract Empirical Distributions from Silver & Gold
# Sample customer-geography pairs, shipping mode probabilities, product/quantity/discount behavior tuples, and basket size counts to preserve realistic empirical distributions.

# CELL ********************

# A. Customer + Geography empirical pairs (explicitly qualify columns to avoid join ambiguity)
geo_cols = [
    c for c in dim_geo.columns
    if c not in ("Geography_Id", "Latitude", "Longitude")
]

cust_geo_pd = (
    df_silver
    .join(dim_geo, on=[df_silver[c].eqNullSafe(dim_geo[c]) for c in geo_cols], how="left")
    .select(
        df_silver["Customer_Id"],
        dim_geo["Geography_Id"],
        df_silver["Market"],
        df_silver["Order_Region"],
        df_silver["Customer_Segment"],
    )
    .sample(False, 0.25, seed=42)
    .toPandas()
)

# B. Shipping Mode empirical probabilities joined with surrogate key and scheduled days
ship_probs_pd = (
    df_silver.groupBy("Shipping_Mode").count().toPandas()
    .merge(dim_shipping, on="Shipping_Mode")
)
ship_probs_pd["prob"] = ship_probs_pd["count"] / ship_probs_pd["count"].sum()

# C. Product + Conditioned Quantity + Conditioned Discount Rate empirical pool
prod_behavior_pd = (
    df_silver
    .select(
        "Product_Card_Id",
        "Order_Item_Product_Price",
        "Order_Item_Quantity",
        "Order_Item_Discount_Rate",
        "Category_Name",
        "Department_Name",
    )
    .sample(False, 0.30, seed=42)
    .toPandas()
)

# D. Items-per-order empirical distribution
basket_sizes_pd = (
    df_silver.groupBy("Order_Id").count().withColumnRenamed("count", "items_in_order")
    .select("items_in_order")
    .sample(False, 0.25, seed=42)
    .toPandas()
)

print("Empirical demand, basket, quantity, and discount distributions learned!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Simulate Future Orders, Line Items & Accounting Identities
# Generate new `Order_Id` and `Order_Item_Id` sequences across the forecast horizon, expand baskets into line items, sample conditioned product/quantity/discount tuples, and compute `Sales`, discount amount, and net item sales.

# CELL ********************

# 1. Inspect Is_Valid_Delivery_Order and load valid rows safely (handles int, string "1", or boolean)
df_silver_raw = spark.table("lh_supplychain_200_silver.dbo.silver_supply_chain_orders")
print("Total rows in silver_supply_chain_orders:", df_silver_raw.count())

if "Is_Valid_Delivery_Order" in df_silver_raw.columns:
    df_silver = df_silver_raw.filter(
        F.col("Is_Valid_Delivery_Order").cast("string").isin("1", "true", "True")
    )
else:
    df_silver = df_silver_raw

silver_valid_count = df_silver.count()
print("Valid rows after Is_Valid_Delivery_Order filter:", silver_valid_count)

# 2. If df_silver is still empty, rebuild cust_geo_pd from Gold dimension/fact tables
if len(cust_geo_pd) == 0:
    df_fact_src = spark.table("lh_supplychain_300_gold.dbo.gold_fact_orders")
    df_cust_src = spark.table("lh_supplychain_300_gold.dbo.gold_dim_customer")
    df_geo_src = spark.table("lh_supplychain_300_gold.dbo.gold_dim_geography")

    cust_geo_pd = (
        df_fact_src.alias("f")
        .join(df_cust_src.alias("c"), on="Customer_Id", how="left")
        .join(df_geo_src.alias("g"), on="Geography_Id", how="left")
        .select(
            F.col("f.Customer_Id").alias("Customer_Id"),
            F.col("f.Geography_Id").alias("Geography_Id"),
            F.col("g.Market").alias("Market"),
            F.col("g.Order_Region").alias("Order_Region"),
            F.col("c.Customer_Segment").alias("Customer_Segment"),
        )
        .dropDuplicates()
        .limit(5000)
        .toPandas()
    )

print("cust_geo_pd rows ready:", len(cust_geo_pd))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Ensure df_silver has rows so ship_probs_pd, prod_behavior_pd, and basket_sizes_pd are not empty
if df_silver.count() == 0:
    print("Warning: 0 rows matched Is_Valid_Delivery_Order == 1; using all rows from silver_supply_chain_orders.")
    df_silver = spark.table("lh_supplychain_200_silver.dbo.silver_supply_chain_orders")

# Rebuild empirical pools safely from df_silver
geo_cols = [
    c for c in dim_geo.columns
    if c not in ("Geography_Id", "Latitude", "Longitude")
]

if "cust_geo_pd" not in globals() or len(cust_geo_pd) == 0:
    cust_geo_pd = (
        df_silver
        .join(dim_geo, on=[df_silver[c].eqNullSafe(dim_geo[c]) for c in geo_cols], how="left")
        .select(
            df_silver["Customer_Id"],
            dim_geo["Geography_Id"],
            df_silver["Market"],
            df_silver["Order_Region"],
            df_silver["Customer_Segment"],
        )
        .dropDuplicates()
        .limit(5000)
        .toPandas()
    )

ship_probs_pd = (
    df_silver.groupBy("Shipping_Mode").count().toPandas()
    .merge(dim_shipping, on="Shipping_Mode")
)
ship_probs_pd["prob"] = ship_probs_pd["count"] / ship_probs_pd["count"].sum()

prod_behavior_pd = (
    df_silver
    .select(
        "Product_Card_Id",
        "Order_Item_Product_Price",
        "Order_Item_Quantity",
        "Order_Item_Discount_Rate",
        "Category_Name",
        "Department_Name",
    )
    .sample(False, 0.30, seed=42)
    .toPandas()
)

basket_sizes_pd = (
    df_silver.groupBy("Order_Id").count().withColumnRenamed("count", "items_in_order")
    .select("items_in_order")
    .sample(False, 0.25, seed=42)
    .toPandas()
)

print(
    f"Pools ready -> cust_geo: {len(cust_geo_pd)}, "
    f"ship_probs: {len(ship_probs_pd)}, "
    f"prod_behavior: {len(prod_behavior_pd)}, "
    f"basket_sizes: {len(basket_sizes_pd)}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Dynamic RNG seed per run so forward simulations refresh naturally
rng = np.random.default_rng()

# Ensure sampling pools and order counts are non-empty before drawing samples
if len(cust_geo_pd) == 0:
    cust_geo_pd = (
        df_silver.select(
            "Customer_Id",
            F.lit(None).cast("int").alias("Geography_Id"),
            "Market",
            "Order_Region",
            "Customer_Segment",
        )
        .dropDuplicates()
        .limit(5000)
        .toPandas()
    )

assert len(cust_geo_pd) > 0, "cust_geo_pd is empty—check df_silver rows and columns."
assert len(ship_probs_pd) > 0 and np.isclose(ship_probs_pd["prob"].sum(), 1.0), (
    "ship_probs_pd is empty or probabilities do not sum to 1."
)
assert len(basket_sizes_pd) > 0, "basket_sizes_pd is empty."
assert len(prod_behavior_pd) > 0, "prod_behavior_pd is empty."

orders_per_day = max(int(learned_orders_per_day), 1)
total_new_orders = max(int(forecast_days) * orders_per_day, 1)

# 1. Generate Order-Level Headers
new_order_ids = np.arange(max_order_id + 1, max_order_id + 1 + total_new_orders)
random_day_offsets = rng.integers(0, forecast_days, size=total_new_orders)
random_hours = rng.integers(0, 24, size=total_new_orders)
random_minutes = rng.integers(0, 60, size=total_new_orders)

order_timestamps = [
    start_date + pd.Timedelta(days=int(d), hours=int(h), minutes=int(m))
    for d, h, m in zip(random_day_offsets, random_hours, random_minutes)
]

sampled_cust_idx = rng.choice(len(cust_geo_pd), size=total_new_orders, replace=True)
sampled_cust = cust_geo_pd.iloc[sampled_cust_idx].reset_index(drop=True)

sampled_ship_idx = rng.choice(
    len(ship_probs_pd), size=total_new_orders, p=ship_probs_pd["prob"].values
)
sampled_ship = ship_probs_pd.iloc[sampled_ship_idx].reset_index(drop=True)

sampled_basket_sizes = rng.choice(
    basket_sizes_pd["items_in_order"].values, size=total_new_orders, replace=True
)

df_orders_header = pd.DataFrame({
    "Order_Id": new_order_ids,
    "order_date_DateOrders": order_timestamps,
    "Order_Hour": random_hours,
    "Is_Afternoon_Order": (random_hours >= 12).astype(int),
    "Customer_Id": sampled_cust["Customer_Id"].values,
    "Geography_Id": sampled_cust["Geography_Id"].values,
    "Market": sampled_cust["Market"].values,
    "Order_Region": sampled_cust["Order_Region"].values,
    "Customer_Segment": sampled_cust["Customer_Segment"].values,
    "Shipping_Mode_Id": sampled_ship["Shipping_Mode_Id"].values,
    "Shipping_Mode": sampled_ship["Shipping_Mode"].values,
    "Days_for_shipment_scheduled": sampled_ship["Days_for_shipment_scheduled"].values,
    "Basket_Size": sampled_basket_sizes,
})

# 2. Expand headers to line items and sample conditioned (Product, Price, Quantity, Discount_Rate) tuples
df_items_expanded = (
    df_orders_header.loc[df_orders_header.index.repeat(df_orders_header["Basket_Size"])]
    .reset_index(drop=True)
)
total_new_items = len(df_items_expanded)

df_items_expanded["Order_Item_Id"] = np.arange(
    max_item_id + 1, max_item_id + 1 + total_new_items
)

sampled_prod_idx = rng.choice(len(prod_behavior_pd), size=total_new_items, replace=True)
sampled_prod = prod_behavior_pd.iloc[sampled_prod_idx].reset_index(drop=True)

df_items_expanded["Product_Card_Id"] = sampled_prod["Product_Card_Id"].values
df_items_expanded["Order_Item_Cardprod_Id"] = sampled_prod["Product_Card_Id"].values
df_items_expanded["Category_Name"] = sampled_prod["Category_Name"].values
df_items_expanded["Department_Name"] = sampled_prod["Department_Name"].values
df_items_expanded["Order_Item_Product_Price"] = (
    sampled_prod["Order_Item_Product_Price"].astype(float).values
)
df_items_expanded["Order_Item_Quantity"] = (
    sampled_prod["Order_Item_Quantity"].astype(int).values
)
df_items_expanded["Order_Item_Discount_Rate"] = (
    sampled_prod["Order_Item_Discount_Rate"].astype(float).values
)

# 3. Compute exact gross sales, discount, and net item revenue identities
df_items_expanded["Sales"] = np.round(
    df_items_expanded["Order_Item_Product_Price"] * df_items_expanded["Order_Item_Quantity"],
    2,
)
df_items_expanded["Order_Item_Discount"] = np.round(
    df_items_expanded["Sales"] * df_items_expanded["Order_Item_Discount_Rate"],
    2,
)
df_items_expanded["Sales_per_customer"] = np.round(
    df_items_expanded["Sales"] - df_items_expanded["Order_Item_Discount"],
    2,
)
df_items_expanded["Order_Item_Total"] = df_items_expanded["Sales_per_customer"]

print(
    f"Generated {total_new_orders} simulated future orders ({total_new_items} line items) through {end_date.date()}!"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Score Operational Cost & Late Delivery Risk Models
# Load the registered MLflow models (`model_derived_operational_cost` and `model_late_delivery_risk`), compute item-level cost/benefit/profit ratio, and aggregate simulated items to `Order_Id` with `Has_Cat_*` flags aligned to the training feature set.

# CELL ********************

# --- MODEL 1: Score Derived_Operational_Cost (Item-Level) ---
cost_feature_cols = [
    "Order_Item_Product_Price",
    "Order_Item_Quantity",
    "Order_Item_Discount",
    "Order_Item_Discount_Rate",
    "Category_Name",
    "Department_Name",
    "Shipping_Mode",
    "Market",
    "Order_Region",
    "Customer_Segment",
    "Order_Hour",
    "Is_Afternoon_Order",
]

df_cost_input = df_items_expanded[cost_feature_cols].copy()
for c in [
    "Order_Item_Product_Price",
    "Order_Item_Quantity",
    "Order_Item_Discount",
    "Order_Item_Discount_Rate",
]:
    df_cost_input[c] = df_cost_input[c].astype(float)
for c in df_cost_input.select_dtypes(include=["object", "string"]).columns:
    df_cost_input[c] = df_cost_input[c].astype("category")

cost_model = mlflow.sklearn.load_model("models:/model_derived_operational_cost/1")
df_items_expanded["Predicted_Operational_Cost"] = np.round(
    cost_model.predict(df_cost_input), 2
)

# Enforce accounting rule: Benefit = Net Sales - Operational Cost
df_items_expanded["Predicted_Benefit_per_order"] = np.round(
    df_items_expanded["Sales_per_customer"] - df_items_expanded["Predicted_Operational_Cost"],
    2,
)
df_items_expanded["Predicted_Profit_Ratio"] = np.where(
    df_items_expanded["Sales_per_customer"] > 0,
    np.round(
        df_items_expanded["Predicted_Benefit_per_order"] / df_items_expanded["Sales_per_customer"],
        4,
    ),
    0.0,
)

# --- MODEL 2: Score Late_delivery_risk (Order-Level with Multi-Hot Categories) ---
df_fut_spark = spark.createDataFrame(df_items_expanded)

df_fut_order_base = (
    df_fut_spark
    .groupBy("Order_Id")
    .agg(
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

df_fut_cat_flags = (
    df_fut_spark
    .withColumn("Clean_Category", F.regexp_replace(F.col("Category_Name"), "[^a-zA-Z0-9]", "_"))
    .groupBy("Order_Id")
    .pivot("Clean_Category")
    .agg(F.lit(1))
    .na.fill(0)
)

cat_cols = [c for c in df_fut_cat_flags.columns if c != "Order_Id"]
df_fut_cat_flags = df_fut_cat_flags.select(
    F.col("Order_Id"),
    *[F.col(c).alias(f"Has_Cat_{c}") for c in cat_cols],
)

df_fut_orders_pd = (
    df_fut_order_base.join(df_fut_cat_flags, on="Order_Id", how="inner").toPandas()
)

# Align simulated order features to exact training feature columns
train_cols = [
    c
    for c in spark.table("lh_supplychain_200_silver.dbo.silver_orders_for_automl").columns
    if c not in ["Order_Id", "Late_delivery_risk"]
]
for col_name in train_cols:
    if col_name not in df_fut_orders_pd.columns:
        df_fut_orders_pd[col_name] = 0

for c in ["Shipping_Mode", "Market", "Order_Region"]:
    if c in df_fut_orders_pd.columns:
        df_fut_orders_pd[c] = df_fut_orders_pd[c].astype("category")

late_model = mlflow.sklearn.load_model("models:/model_late_delivery_risk/1")
df_fut_orders_pd["Predicted_Late_Delivery_Risk"] = late_model.predict(
    df_fut_orders_pd[train_cols]
)
df_fut_orders_pd["Late_Risk_Probability"] = (
    late_model.predict_proba(df_fut_orders_pd[train_cols])[:, 1].round(4)
)

print("Both ML models scored! Sample projected negative-benefit orders (Cost > Sales):")
display(
    df_items_expanded[df_items_expanded["Predicted_Benefit_per_order"] < 0][
        [
            "Order_Id",
            "Order_Item_Id",
            "Category_Name",
            "Sales_per_customer",
            "Predicted_Operational_Cost",
            "Predicted_Benefit_per_order",
        ]
    ].head(5)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Publish Forecast Rows to Gold Tables & Refresh Latest Metrics
# Cleanly replace any prior `Future_Forecast` rows before appending simulated records to `gold_fact_orders`, `gold_pred_late_delivery`, and `gold_pred_operational_cost`, and write the latest measurement per `Target_Variable` to `gold_ml_model_metrics`.# Cross-Lakehouse Gold Tables & Incremental Append

# CELL ********************

def align_to_table_schema(df, table_name):
    """Cast and project DataFrame columns to match an existing Delta table schema."""
    target_schema = spark.table(table_name).schema
    return df.select(
        *[F.col(f.name).cast(f.dataType).alias(f.name) for f in target_schema]
    )


# 1. Append new simulated orders into gold_fact_orders
gold_fact_table = "lh_supplychain_300_gold.dbo.gold_fact_orders"
df_gold_fact_current = spark.table(gold_fact_table)

if "Data_Split" in df_gold_fact_current.columns:
    DeltaTable.forName(spark, gold_fact_table).delete("Data_Split = 'Future_Forecast'")
    df_gold_fact_current = spark.table(gold_fact_table)

schema_updated = False
if "Is_Simulated_Future" not in df_gold_fact_current.columns:
    df_gold_fact_current = df_gold_fact_current.withColumn("Is_Simulated_Future", F.lit(0))
    schema_updated = True

if "Data_Split" not in df_gold_fact_current.columns:
    df_gold_fact_current = df_gold_fact_current.withColumn(
        "Data_Split",
        F.when(F.col("Is_Simulated_Future") == 1, F.lit("Future_Forecast")).otherwise(
            F.lit("Historical")
        ),
    )
    schema_updated = True

if schema_updated:
    (
        df_gold_fact_current.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(gold_fact_table)
    )

df_fut_fact_raw = (
    df_fut_spark
    .withColumn("Order_Date", F.to_date("order_date_DateOrders"))
    .withColumn("Shipping_Date", F.lit(None).cast("date"))
    .withColumn("shipping_date_DateOrders", F.lit(None).cast("timestamp"))
    .withColumn(
        "Order_Shift",
        F.when(F.col("Order_Hour") >= 12, F.lit("Afternoon / Evening (12 PM+)"))
        .otherwise(F.lit("Morning (Before 12 PM)")),
    )
    .withColumn("Type", F.lit("DEBIT"))
    .withColumn("Days_for_shipping_real", F.lit(None).cast("int"))
    .withColumn("Delivery_Status", F.lit("Pending Forecast"))
    .withColumn("Late_delivery_risk", F.lit(None).cast("int"))
    .withColumn("Product_Status", F.lit(0))
    .withColumn("Order_Item_Profit_Ratio", F.col("Predicted_Profit_Ratio"))
    .withColumn("Benefit_per_order", F.col("Predicted_Benefit_per_order"))
    .withColumn("Order_Profit_Per_Order", F.col("Predicted_Benefit_per_order"))
    .withColumn("Is_Simulated_Future", F.lit(1))
    .withColumn("Data_Split", F.lit("Future_Forecast"))
)

df_fut_fact_ready = align_to_table_schema(df_fut_fact_raw, gold_fact_table)
df_fut_fact_ready.write.format("delta").mode("append").saveAsTable(gold_fact_table)
print(f"1/4: Appended {df_fut_fact_ready.count()} new simulated rows to '{gold_fact_table}'!")

# 2. Build / append gold_pred_late_delivery
gold_late_table = "lh_supplychain_300_gold.dbo.gold_pred_late_delivery"

if not spark.catalog.tableExists(gold_late_table):
    df_hist_late = (
        spark.table("lh_supplychain_200_silver.dbo.silver_pred_late_delivery")
        .withColumn("Data_Split", F.lit("Historical"))
    )
    df_hist_late.write.format("delta").mode("overwrite").saveAsTable(gold_late_table)
else:
    DeltaTable.forName(spark, gold_late_table).delete("Data_Split = 'Future_Forecast'")

df_fut_late_raw = (
    spark.createDataFrame(
        df_fut_orders_pd[
            ["Order_Id", "Predicted_Late_Delivery_Risk", "Late_Risk_Probability"]
        ]
    )
    .withColumn("Actual_Late_Delivery_Risk", F.lit(None))
    .withColumn("Data_Split", F.lit("Future_Forecast"))
)

df_fut_late_append = align_to_table_schema(df_fut_late_raw, gold_late_table)
df_fut_late_append.write.format("delta").mode("append").saveAsTable(gold_late_table)
print(
    f"2/4: Appended {df_fut_late_append.count()} future order predictions to '{gold_late_table}'!"
)

# 3. Build / append gold_pred_operational_cost
gold_cost_table = "lh_supplychain_300_gold.dbo.gold_pred_operational_cost"

if not spark.catalog.tableExists(gold_cost_table):
    df_hist_cost = (
        spark.table("lh_supplychain_200_silver.dbo.silver_pred_operational_cost")
        .withColumn("Data_Split", F.lit("Historical"))
    )
    df_hist_cost.write.format("delta").mode("overwrite").saveAsTable(gold_cost_table)
else:
    DeltaTable.forName(spark, gold_cost_table).delete("Data_Split = 'Future_Forecast'")

df_fut_cost_raw = (
    spark.createDataFrame(
        df_items_expanded[
            ["Order_Id", "Order_Item_Id", "Predicted_Operational_Cost"]
        ]
    )
    .withColumn("Actual_Operational_Cost", F.lit(None))
    .withColumn("Cost_Residual_Error", F.lit(None))
    .withColumn("Data_Split", F.lit("Future_Forecast"))
)

df_fut_cost_append = align_to_table_schema(df_fut_cost_raw, gold_cost_table)
df_fut_cost_append.write.format("delta").mode("append").saveAsTable(gold_cost_table)
print(
    f"3/4: Appended {df_fut_cost_append.count()} future item cost predictions to '{gold_cost_table}'!"
)

# 4. Promote latest metrics per Target_Variable into gold_ml_model_metrics
df_silver_metrics = spark.table("lh_supplychain_200_silver.dbo.silver_ml_model_metrics")

w_latest = Window.partitionBy("Target_Variable").orderBy(
    F.col("Training_Timestamp").desc()
)

df_gold_metrics = (
    df_silver_metrics
    .withColumn("latest_rank", F.dense_rank().over(w_latest))
    .filter(F.col("latest_rank") == 1)
    .drop("latest_rank")
)

gold_metrics_table = "lh_supplychain_300_gold.dbo.gold_ml_model_metrics"
(
    df_gold_metrics.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(gold_metrics_table)
)

print(
    f"4/4: Updated '{gold_metrics_table}' with the latest measurement per Target_Variable!"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Verify `Historical` vs. `Future_Forecast` Row Counts
# Inspect row distribution by `Data_Split` across `gold_fact_orders`, `gold_pred_late_delivery`, and `gold_pred_operational_cost`.# Final Sanity Check

# CELL ********************

for tbl in [
    "gold_fact_orders",
    "gold_pred_late_delivery",
    "gold_pred_operational_cost",
]:
    print(f"=== {tbl} ===")
    display(
        spark.table(f"lh_supplychain_300_gold.dbo.{tbl}")
        .groupBy("Data_Split")
        .count()
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
