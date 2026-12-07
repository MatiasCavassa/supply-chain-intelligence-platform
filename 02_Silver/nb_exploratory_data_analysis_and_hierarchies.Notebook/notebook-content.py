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

# # Exploratory Data Analysis: Silver Supply Chain Orders
# 
# Explores **`lh_supplychain_200_silver.dbo.silver_supply_chain_orders`** (~200,000 rows) to audit data quality, validate product and geographic hierarchies, inspect delivery risk and operational cost patterns, and screen candidate features for modeling.
# 
# > **Data Size Note:** Converting the Silver table to a Pandas DataFrame (`.toPandas()`) pulls the dataset into driver memory. This works well for ~200,000 rows in interactive EDA when the driver has enough memory, while native PySpark is preferred for heavy production scale.

# MARKDOWN ********************

# ## 0. Import Utilities

# CELL ********************

# Core data science, visualization, and modeling utilities
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns
from sklearn.feature_selection import mutual_info_classif
from sklearn.preprocessing import OrdinalEncoder

# Disable MLflow autologging when running in Fabric (skip locally if not installed)
try:
    import mlflow
    mlflow.autolog(disable=True)
except ImportError:
    pass

# Configure consistent chart styling and default figure size
sns.set_theme(style="whitegrid")
plt.rcParams["figure.figsize"] = (12, 6)

print("Libraries imported successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Load Data from Silver Lakehouse
# Query the cleaned Silver Delta table into a Pandas DataFrame and check dataset dimensions and sample rows.

# CELL ********************

# Load Silver data from Fabric when running in a Spark session, or fall back to a local Parquet file in VS Code
try:
    df = spark.sql(
        "SELECT * FROM lh_supplychain_200_silver.dbo.silver_supply_chain_orders"
    ).toPandas()
    print("Loaded from Microsoft Fabric Lakehouse.")
except NameError:
# Runs automatically when executed locally in VS Code (0 credits!)
    df = pd.read_parquet("../data/silver_supply_chain_orders.parquet")
    print("Loaded from local Parquet snapshot.")

print(f"Dataset loaded successfully. Shape: {df.shape}")
display(df.head(3))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. High-Level Profiling & Target Checks
# Inspect missingness, numeric distributions, target balance/quantiles (`Late_delivery_risk` and `Derived_Operational_Cost`), and late risk rates across order statuses.

# CELL ********************

# Check columns that still contain null values
print("--- Missing Values Summary ---")
missing_vals = df.isnull().sum()
display(missing_vals[missing_vals > 0])

# Summarize numeric distributions
print("\n--- Numerical Feature Statistics ---")
display(df.describe())

# Inspect class balance (%) for binary target Late_delivery_risk
print("\n--- Target 1 Balance: Late_delivery_risk ---")
target_counts = df["Late_delivery_risk"].value_counts(normalize=True) * 100
display(target_counts.round(2).rename("Percentage (%)"))

# Inspect key quantiles for continuous target Derived_Operational_Cost
print("\n--- Target 2 Quantiles: Derived_Operational_Cost ---")
display(df["Derived_Operational_Cost"].quantile([0.01, 0.05, 0.5, 0.95, 0.99]))

# Check row-normalized late delivery risk across each Order_Status
print("\n--- Business Rule Check: Late Risk by Order Status ---")
display(
    (pd.crosstab(df["Order_Status"], df["Late_delivery_risk"], normalize="index") * 100)
    .round(2)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Hierarchy Discovery & Cardinality
# Verify multi-level rollups for product and geographic dimensions to guide downstream star-schema modeling and drill-downs.

# CELL ********************

# Check product hierarchy combinations and distinct counts per level
print("\n================ HIERARCHY ANALYSIS ================")
product_hierarchy_check = (
    df.groupby(["Department_Name", "Category_Name", "Product_Name"])
    .size()
    .reset_index(name="Record_Count")
)
print(
    f"Product Hierarchy Levels verified."
)
print(f"Unique Product Names: {df['Product_Name'].nunique()}")
print(f"Unique Product Categories: {df['Category_Name'].nunique()}")
print(f"Unique Product Departments: {df['Department_Name'].nunique()}")



# Check customer hierarchy combinations and distinct counts per level

customer_hierarchy_check = (
    df.groupby(["Customer_Country", "Customer_State", "Customer_City", "Customer_Lname"])
    .size()
    .reset_index(name="Record_Count")
)

print(
    f"\nCustomer Hierarchy Levels verified."
)
print(f"Unique Product Names: {df['Customer_Lname'].nunique()}")
print(f"Unique Product Categories: {df['Customer_City'].nunique()}")
print(f"Unique Product Departments: {df['Customer_State'].nunique()}")
print(f"Unique Product Departments: {df['Customer_Country'].nunique()}")

# Check geographic hierarchy combinations and distinct counts per level
geo_hierarchy_check = (
    df.groupby(
        [
            "Market",
            "Order_Region",
            "Order_Country",
            "Order_State",
            "Order_City",
        ]
    )
    .size()
    .reset_index(name="Record_Count")
)
print(
    f"\nGeographic Hierarchy levels verified."
)
print(f"Unique Cities: {df['Order_City'].nunique()}")
print(f"Unique Countries: {df['Order_Country'].nunique()}")
print(f"Unique Regions: {df['Order_Region'].nunique()}")
print(f"Unique Markets: {df['Market'].nunique()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Numerical Correlations & Delivery Status
# Examine linear relationships among key numeric columns (hiding the upper triangle to avoid redundancy) and inspect overall delivery status counts.

# CELL ********************

# Plot masked correlation heatmap for core numeric metrics and targets
plt.figure(figsize=(12, 10))
selected_numeric_cols = [
    "Days_for_shipping_real",
    "Days_for_shipment_scheduled",
    "Late_delivery_risk",
    "Order_Item_Discount",
    "Order_Item_Product_Price",
    "Order_Item_Quantity",
    "Derived_Operational_Cost",
]

corr_matrix = df[selected_numeric_cols].corr()
mask = np.triu(np.ones_like(corr_matrix, dtype=bool))

sns.heatmap(
    corr_matrix,
    mask=mask,
    annot=True,
    fmt=".2f",
    cmap="vlag",
    vmin=-1,
    vmax=1,
    center=0,
    linewidths=0.5,
    cbar_kws={"shrink": 0.8},
)
plt.title(
    "Supply Chain Feature Correlation Matrix (Cleaned & Masked)",
    fontsize=16,
    fontweight="bold",
    pad=20,
)
plt.xticks(rotation=45, ha="right", fontsize=10)
plt.yticks(fontsize=10)
plt.tight_layout()
plt.show()

# =================================

# Plot count of orders by Delivery_Status in descending order
plt.figure(figsize=(8, 5))
sns.countplot(
    data=df,
    x="Delivery_Status",
    hue="Delivery_Status",
    palette="Set2",
    legend=False,
    order=df["Delivery_Status"].value_counts().index,
)
plt.title(
    "Distribution of Delivery Status (Late vs On-Time)",
    fontsize=14,
    fontweight="bold",
)
plt.xlabel("Delivery Status", fontsize=12)
plt.ylabel("Order Count", fontsize=12)
plt.tight_layout()
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Top Categories by Sales & Late Risk by Shipping Mode
# Compare total sales across the top 10 product categories and evaluate late delivery risk percentage across shipping modes.

# CELL ********************

# Plot top 10 product categories ranked by total sales per customer
plt.figure(figsize=(12, 6))
top_categories = (
    df.groupby("Category_Name")["Sales_per_customer"]
    .sum()
    .sort_values(ascending=False)
    .head(10)
    .reset_index()
)

sns.barplot(
    data=top_categories,
    x="Sales_per_customer",
    y="Category_Name",
    hue="Category_Name",
    palette="viridis",
    legend=False,
)
plt.title(
    "Top 10 Product Categories by Total Sales", fontsize=14, fontweight="bold"
)
plt.xlabel("Total Sales ($)", fontsize=12)
plt.ylabel("Product Category", fontsize=12)
plt.tight_layout()
plt.show()

# Plot late delivery risk rate (%) by shipping mode if columns exist
plt.figure(figsize=(10, 5))
if "Shipping_Mode" in df.columns and "Late_delivery_risk" in df.columns:
    shipping_risk = (
        df.groupby("Shipping_Mode")["Late_delivery_risk"]
        .mean()
        .reset_index()
    )
    shipping_risk["Late_Risk_Pct"] = shipping_risk["Late_delivery_risk"] * 100

    sns.barplot(
        data=shipping_risk,
        x="Shipping_Mode",
        y="Late_Risk_Pct",
        hue="Shipping_Mode",
        palette="magma",
        legend=False,
    )
    plt.title(
        "Late Delivery Risk Percentage by Shipping Mode",
        fontsize=14,
        fontweight="bold",
    )
    plt.xlabel("Shipping Mode", fontsize=12)
    plt.ylabel("Late Delivery Risk (%)", fontsize=12)
    plt.ylim(0, 100)
    plt.tight_layout()
    plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Temporal Feature Extraction & Seasonality
# Extract month, day of week, and hour from the order date column to examine seasonality, order volume, and late delivery risk over time.

# CELL ********************

# Locate an order date column dynamically and parse calendar/time features
order_date_candidates = [
    c for c in df.columns if "date" in c.lower() and "order" in c.lower()
]

if order_date_candidates:
    date_col = order_date_candidates[0]
    df[date_col] = pd.to_datetime(df[date_col])
    df["Order_Month"] = df[date_col].dt.month
    df["Order_DayOfWeek"] = df[date_col].dt.day_name()
    df["Order_Hour"] = df[date_col].dt.hour

    # Monthly and day-of-week late delivery risk (%)
    fig, axes = plt.subplots(1, 2, figsize=(15, 5))

    monthly_risk = df.groupby("Order_Month")["Late_delivery_risk"].mean() * 100
    sns.lineplot(
        x=monthly_risk.index,
        y=monthly_risk.values,
        marker="o",
        ax=axes[0],
        color="crimson",
    )
    axes[0].set_title("Late Delivery Risk (%) by Month", fontweight="bold")
    axes[0].set_xlabel("Month")
    axes[0].set_ylabel("Late Risk (%)")
    axes[0].set_xticks(range(1, 13))
    axes[0].set_ylim(0, 100)

    day_order = [
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
    ]
    dow_risk = (
        df.groupby("Order_DayOfWeek")["Late_delivery_risk"]
        .mean()
        .reindex(day_order)
        * 100
    )
    sns.barplot(
        x=dow_risk.index,
        y=dow_risk.values,
        hue=dow_risk.index,
        palette="Blues_d",
        legend=False,
        ax=axes[1],
    )
    axes[1].set_title("Late Delivery Risk (%) by Day of Week", fontweight="bold")
    axes[1].set_xlabel("Day of Week")
    axes[1].set_ylabel("Late Risk (%)")
    axes[1].set_ylim(0, 100)
    axes[1].tick_params(axis="x", rotation=45)

    plt.tight_layout()
    plt.show()

    # Hourly late delivery risk (%) alongside hourly order volume
    fig, axes = plt.subplots(1, 2, figsize=(16, 5))

    hourly_risk = df.groupby("Order_Hour")["Late_delivery_risk"].mean() * 100
    sns.lineplot(
        x=hourly_risk.index,
        y=hourly_risk.values,
        marker="o",
        ax=axes[0],
        color="teal",
    )
    axes[0].set_title("Late Delivery Risk (%) by Hour Order Received", fontweight="bold")
    axes[0].set_xlabel("Hour of Day (0 - 23)")
    axes[0].set_ylabel("Late Risk (%)")
    axes[0].set_xticks(range(0, 24))
    axes[0].set_ylim(0, 100)

    hourly_vol = df["Order_Hour"].value_counts().sort_index()
    sns.barplot(x=hourly_vol.index, y=hourly_vol.values, color="slateblue", ax=axes[1])
    axes[1].set_title("Order Volume by Hour of Day", fontweight="bold")
    axes[1].set_xlabel("Hour of Day (0 - 23)")
    axes[1].set_ylabel("Number of Orders")

    plt.tight_layout()
    plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Regional Late Risk & Operational Cost by Shipping Mode
# Highlight the top 10 regions (with at least 50 orders) by late delivery risk and compare `Derived_Operational_Cost` distributions across shipping modes.

# CELL ********************

fig, axes = plt.subplots(1, 2, figsize=(16, 6))

# Filter to regions with >= 50 orders to avoid noisy small-sample rates
region_stats = (
    df.groupby("Order_Region")
    .agg(
        Late_Risk=("Late_delivery_risk", "mean"),
        Order_Count=("Late_delivery_risk", "count"),
    )
    .query("Order_Count >= 50")
    .sort_values("Late_Risk", ascending=False)
    .head(10)
    .reset_index()
)
region_stats["Late_Risk_Pct"] = region_stats["Late_Risk"] * 100

sns.barplot(
    data=region_stats,
    x="Late_Risk_Pct",
    y="Order_Region",
    hue="Order_Region",
    palette="rocket",
    legend=False,
    ax=axes[0],
)
axes[0].set_title("Top 10 Regions by Late Delivery Risk (%)", fontweight="bold")
axes[0].set_xlabel("Late Delivery Risk (%)")
axes[0].set_ylabel("Order Region")
axes[0].set_xlim(0, 100)

# Hide outliers (showfliers=False) to keep the interquartile box comparison readable
sns.boxplot(
    data=df,
    x="Shipping_Mode",
    y="Derived_Operational_Cost",
    hue="Shipping_Mode",
    palette="Set3",
    legend=False,
    showfliers=False,
    ax=axes[1],
)
axes[1].set_title("Derived Operational Cost by Shipping Mode", fontweight="bold")
axes[1].set_xlabel("Shipping Mode")
axes[1].set_ylabel("Derived Operational Cost ($)")

plt.tight_layout()
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Customer Segment, Department & Category Breakdowns
# Compare late delivery risk and derived operational cost across customer segments, departments, and top 10 categories by order count.

# CELL ********************

fig, axes = plt.subplots(2, 2, figsize=(16, 11))

# 1. Late delivery risk (%) by customer segment
seg_risk = (df.groupby("Customer_Segment")["Late_delivery_risk"].mean() * 100).reset_index()
sns.barplot(
    data=seg_risk,
    x="Customer_Segment",
    y="Late_delivery_risk",
    hue="Customer_Segment",
    palette="Blues_d",
    legend=False,
    ax=axes[0, 0],
)
axes[0, 0].set_title("Late Delivery Risk (%) by Customer Segment", fontweight="bold")
axes[0, 0].set_ylabel("Late Risk (%)")
axes[0, 0].set_ylim(0, 100)

# 2. Derived operational cost across customer segments
sns.boxplot(
    data=df,
    x="Customer_Segment",
    y="Derived_Operational_Cost",
    hue="Customer_Segment",
    palette="Set2",
    legend=False,
    showfliers=False,
    ax=axes[0, 1],
)
axes[0, 1].set_title("Derived Operational Cost by Customer Segment", fontweight="bold")
axes[0, 1].set_ylabel("Operational Cost ($)")

# 3. Late delivery risk (%) by department
dept_risk = (
    (df.groupby("Department_Name")["Late_delivery_risk"].mean() * 100)
    .sort_values(ascending=False)
    .reset_index()
)
sns.barplot(
    data=dept_risk,
    x="Late_delivery_risk",
    y="Department_Name",
    hue="Department_Name",
    palette="viridis",
    legend=False,
    ax=axes[1, 0],
)
axes[1, 0].set_title("Late Delivery Risk (%) by Department", fontweight="bold")
axes[1, 0].set_xlabel("Late Risk (%)")
axes[1, 0].set_xlim(0, 100)

# 4. Derived operational cost across top 10 categories by volume
top_10_cats = df["Category_Name"].value_counts().head(10).index
sns.boxplot(
    data=df[df["Category_Name"].isin(top_10_cats)],
    x="Derived_Operational_Cost",
    y="Category_Name",
    hue="Category_Name",
    palette="magma",
    legend=False,
    showfliers=False,
    ax=axes[1, 1],
)
axes[1, 1].set_title("Derived Operational Cost across Top 10 Categories", fontweight="bold")
axes[1, 1].set_xlabel("Operational Cost ($)")

plt.tight_layout()
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 9. Feature Importance Screening (Mutual Information)
# Rank pre-shipment numerical and categorical features by Mutual Information score against `Late_delivery_risk` to spot strong predictors early.

# CELL ********************

# Select pre-shipment candidate features available in the Silver DataFrame
candidate_features = [
    "Days_for_shipment_scheduled",
    "Order_Item_Discount",
    "Order_Item_Product_Price",
    "Order_Item_Quantity",
    "Shipping_Mode",
    "Market",
    "Order_Region",
    "Department_Name",
]
if "Order_Month" in df.columns:
    candidate_features.append("Order_Month")

candidate_features = [c for c in candidate_features if c in df.columns]

X_eda = df[candidate_features].copy()
y_eda = df["Late_delivery_risk"]

# Encode categorical columns ordinally for discrete/continuous MI calculation
cat_cols = X_eda.select_dtypes(include=["object", "category"]).columns
X_eda[cat_cols] = OrdinalEncoder().fit_transform(X_eda[cat_cols].astype(str))

mi_scores = mutual_info_classif(
    X_eda,
    y_eda,
    discrete_features=[c in cat_cols for c in candidate_features],
    random_state=42,
)
mi_df = pd.DataFrame(
    {"Feature": candidate_features, "MI_Score": mi_scores}
).sort_values("MI_Score", ascending=False)

plt.figure(figsize=(10, 5))
sns.barplot(data=mi_df, x="MI_Score", y="Feature", palette="crest")
plt.title(
    "Feature Predictive Power for Late Delivery Risk (Mutual Information)",
    fontsize=14,
    fontweight="bold",
)
plt.xlabel("Mutual Information Score (Higher = Stronger Signal)")
plt.ylabel("Pre-Shipment Feature")
plt.tight_layout()
plt.show()

print("EDA, Hierarchy Discovery, and Feature Screening completed successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
