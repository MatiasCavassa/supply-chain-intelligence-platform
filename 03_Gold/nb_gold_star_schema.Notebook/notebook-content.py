# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "35434b21-7317-4076-b77f-078a79294937",
# META       "default_lakehouse_name": "lh_supplychain_300_gold",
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

# # Gold Star Schema & Reporting Slicers (`nb_gold_star_schema`)
# 
# Builds the dimensional model and BI slicer tables in **`lh_supplychain_300_gold`** from curated line-item data in **`lh_supplychain_200_silver.dbo.silver_supply_chain_orders`**:
# - **Dimensions:** `gold_dim_shipping_mode`, `gold_dim_geography` (with Babel/Geonames geocoding), `gold_tooltip_axis`, `gold_dim_product`, `gold_dim_customer`, and `gold_dim_date` (including a +90-day forward horizon).
# - **Fact Table:** `gold_fact_orders` at the `(Order_Id, Order_Item_Id)` grain with row-count fan-out protection.
# - **Disconnected Slicers:** `gold_dim_date_slicer`, `gold_slicer_past_window`, and `gold_slicer_future_window`.

# MARKDOWN ********************

# ## 1. Install Geocoding Libraries
# Install `geonamescache` and `babel` for multi-language country/city coordinate lookup in `gold_dim_geography`.

# CELL ********************

%pip install geonamescache babel

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Imports & Base Silver Table
# Load shared libraries and read `silver_supply_chain_orders` once as the starting point for dimension and fact tables.

# CELL ********************

from babel import Locale
import geonamescache
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Load Silver line-item table once for downstream dimension and fact builders
df_silver = spark.table("lh_supplychain_200_silver.dbo.silver_supply_chain_orders")

print(f"Loaded Silver table with {df_silver.count()} rows and {len(df_silver.columns)} columns.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Build `gold_dim_shipping_mode`
# Create a deterministic surrogate key (`Shipping_Mode_Id`) ordered by scheduled shipment days and shipping mode name.

# CELL ********************

# Resolve column name safely across underscore or parenthesized naming conventions
sched_col_name = (
    "Days_for_shipment_scheduled"
    if "Days_for_shipment_scheduled" in df_silver.columns
    else "Days_for_shipment_(scheduled)"
)

window_spec = Window.orderBy(
    F.col("Days_for_shipment_scheduled").asc(),
    F.col("Shipping_Mode").asc(),
)

dim_shipping_mode = (
    df_silver
    .select(
        F.col("Shipping_Mode"),
        F.col(sched_col_name).alias("Days_for_shipment_scheduled"),
    )
    .distinct()
    .filter(F.col("Shipping_Mode").isNotNull())
    .withColumn("Shipping_Mode_Id", F.row_number().over(window_spec))
    .select("Shipping_Mode_Id", "Shipping_Mode", "Days_for_shipment_scheduled")
)

(
    dim_shipping_mode.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_300_gold.dbo.gold_dim_shipping_mode")
)

print("gold_dim_shipping_mode created successfully!")
display(dim_shipping_mode)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Build `gold_dim_geography` (Babel + Geonames Lookup)
# Assign a `Geography_Id` surrogate key to distinct geography combinations and enrich with latitude/longitude using country-bounded Tier 1 (`City + State + Country`) and Tier 2 (`City + Country`) lookups.

# CELL ********************

geo_cols = [
    c
    for c in [
        "Market",
        "Order_Region",
        "Order_Country",
        "Order_State",
        "Order_City",
        "Order_Zipcode",
    ]
    if c in df_silver.columns
]

geo_window = Window.orderBy(*geo_cols)

dim_geography_base = (
    df_silver.select(*geo_cols)
    .distinct()
    .withColumn("Geography_Id", F.row_number().over(geo_window))
    .select("Geography_Id", *geo_cols)
)

accent_from = "áéíóúàèìòùäëïöüâêîôûñçÁÉÍÓÚÀÈÌÒÙÄËÏÖÜÂÊÎÔÛÑÇ"
accent_to = "aeiouaeiouaeiouaeiouncAEIOUAEIOUAEIOUAEIOUNC"


def clean_str_py(val):
    if not val:
        return ""
    trans = str.maketrans(accent_from, accent_to)
    return val.translate(trans).strip().lower()


# Build Spanish & English country-to-ISO lookup via Babel + common dataset aliases
gc = geonamescache.GeonamesCache()
es_locale = Locale("es")
en_locale = Locale("en")

country_records = []
for iso_code, name in es_locale.territories.items():
    if len(iso_code) == 2 and iso_code.isalpha():
        country_records.append((clean_str_py(name), iso_code.upper()))
for iso_code, name in en_locale.territories.items():
    if len(iso_code) == 2 and iso_code.isalpha():
        country_records.append((clean_str_py(name), iso_code.upper()))

extra_aliases = {
    "mejico": "MX",
    "holanda": "NL",
    "corea del sur": "KR",
    "corea del norte": "KP",
    "birmania": "MM",
    "costa de marfil": "CI",
    "republica democratica del congo": "CD",
    "congo": "CG",
    "rusia": "RU",
    "ee. uu.": "US",
    "eeuu": "US",
    "usa": "US",
    "uk": "GB",
}
for k, v in extra_aliases.items():
    country_records.append((k, v))

pdf_countries = pd.DataFrame(
    country_records, columns=["country_clean", "country_code"]
).drop_duplicates("country_clean")
df_countries = spark.createDataFrame(pdf_countries)

# Build city reference table with country ISO and normalized state/admin1 values
us_states = {
    code: clean_str_py(data["name"]) for code, data in gc.get_us_states().items()
}

cities_dict = gc.get_cities()
city_records = []
for city_data in cities_dict.values():
    iso = city_data.get("countrycode", "").upper()
    admin1 = city_data.get("admin1code", "")
    state_name = us_states.get(admin1, "") if iso == "US" else admin1.lower()

    names = {city_data["name"]}
    if city_data.get("alternatenames"):
        names.update(city_data["alternatenames"])

    for n in names:
        if n and iso:
            city_records.append((
                clean_str_py(n),
                iso,
                state_name,
                float(city_data["latitude"]),
                float(city_data["longitude"]),
                int(city_data["population"]),
            ))

pdf_cities = pd.DataFrame(
    city_records,
    columns=[
        "city_clean",
        "country_code",
        "state_clean",
        "latitude",
        "longitude",
        "population",
    ],
)
df_geo_raw = spark.createDataFrame(pdf_cities)

# Tier 1: Exact City + State + Country (highest population match)
df_tier1 = (
    df_geo_raw.filter(F.col("state_clean") != "")
    .withColumn(
        "rn",
        F.row_number().over(
            Window.partitionBy("city_clean", "state_clean", "country_code").orderBy(
                F.desc("population")
            )
        ),
    )
    .filter(F.col("rn") == 1)
    .select(
        "city_clean",
        "state_clean",
        "country_code",
        F.col("latitude").alias("lat_t1"),
        F.col("longitude").alias("lon_t1"),
    )
)

# Tier 2: Fallback City + Country within the matched country
df_tier2 = (
    df_geo_raw.withColumn(
        "rn",
        F.row_number().over(
            Window.partitionBy("city_clean", "country_code").orderBy(
                F.desc("population")
            )
        ),
    )
    .filter(F.col("rn") == 1)
    .select(
        "city_clean",
        "country_code",
        F.col("latitude").alias("lat_t2"),
        F.col("longitude").alias("lon_t2"),
    )
)

dim_geo_prepared = (
    dim_geography_base.withColumn(
        "city_clean",
        F.lower(F.trim(F.translate(F.col("Order_City"), accent_from, accent_to))),
    )
    .withColumn(
        "state_clean",
        F.lower(F.trim(F.translate(F.col("Order_State"), accent_from, accent_to))),
    )
    .withColumn(
        "country_clean",
        F.lower(F.trim(F.translate(F.col("Order_Country"), accent_from, accent_to))),
    )
    .join(df_countries, on="country_clean", how="left")
)

dim_geography = (
    dim_geo_prepared.alias("g")
    .join(
        df_tier1.alias("t1"),
        on=["city_clean", "state_clean", "country_code"],
        how="left",
    )
    .join(df_tier2.alias("t2"), on=["city_clean", "country_code"], how="left")
    .withColumn("Latitude", F.coalesce(F.col("t1.lat_t1"), F.col("t2.lat_t2")))
    .withColumn("Longitude", F.coalesce(F.col("t1.lon_t1"), F.col("t2.lon_t2")))
    .select(
        "g.Geography_Id",
        *[f"g.{c}" for c in geo_cols],
        "Latitude",
        "Longitude",
    )
    .orderBy("Geography_Id")
)

(
    dim_geography.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_300_gold.dbo.gold_dim_geography")
)

total = dim_geography.count()
missing = dim_geography.filter(F.col("Latitude").isNull()).count()
print(
    f"Done! Total: {total} | Verified Matches: {total - missing} | Unmatched (Safe NULLs): {missing}"
)
print("Sample Unmatched Rows (if any):")
display(
    dim_geography.filter(F.col("Latitude").isNull())
    .select("Order_Country", "Order_State", "Order_City")
    .distinct()
    .limit(20)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Build `gold_tooltip_axis`
# Unpivot geographic hierarchy levels (`Market` = 0, `Order_Region` = 1, `Order_Country` = 2, `Order_City` = 3) into a unified label table for drill-down/tooltip visuals.

# CELL ********************

df_geo = spark.read.table("lh_supplychain_300_gold.dbo.gold_dim_geography")

df_tooltip_axis = (
    df_geo.select(F.lit(0).alias("Level"), F.col("Market").alias("Label")).distinct()
    .unionByName(
        df_geo.select(F.lit(1).alias("Level"), F.col("Order_Region").alias("Label")).distinct()
    )
    .unionByName(
        df_geo.select(F.lit(2).alias("Level"), F.col("Order_Country").alias("Label")).distinct()
    )
    .unionByName(
        df_geo.select(F.lit(3).alias("Level"), F.col("Order_City").alias("Label")).distinct()
    )
    .filter(F.col("Label").isNotNull() & (F.trim(F.col("Label")) != ""))
    .distinct()
)

(
    df_tooltip_axis.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_300_gold.dbo.gold_tooltip_axis")
)

print(f"gold_tooltip_axis created! Total rows: {df_tooltip_axis.count()}")
display(df_tooltip_axis.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Build `gold_dim_product` and `gold_dim_customer`
# Deduplicate product and customer attributes to one row per `Product_Card_Id` and `Customer_Id`.# Build fact_orders with Your Exact Column List

# CELL ********************

# Product dimension keyed by Product_Card_Id
dim_product = (
    df_silver
    .groupBy("Product_Card_Id")
    .agg(
        F.first("Product_Name").alias("Product_Name"),
        F.first("Product_Price").alias("Product_Price"),
        F.first("Category_Id").alias("Category_Id"),
        F.first("Category_Name").alias("Category_Name"),
        F.first("Department_Id").alias("Department_Id"),
        F.first("Department_Name").alias("Department_Name"),
    )
    .select(
        "Product_Card_Id",
        "Product_Name",
        "Product_Price",
        "Category_Id",
        "Category_Name",
        "Department_Id",
        "Department_Name",
    )
)

(
    dim_product.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_300_gold.dbo.gold_dim_product")
)

# Customer dimension keyed by Customer_Id (includes optional geo point fields if present)
customer_attr_cols = [
    c for c in df_silver.columns
    if c.startswith("Customer_") and c != "Customer_Id"
]
geo_point_cols = [c for c in ["Latitude", "Longitude"] if c in df_silver.columns]
all_cust_attrs = customer_attr_cols + geo_point_cols

dim_customer = (
    df_silver
    .groupBy("Customer_Id")
    .agg(*[F.first(c).alias(c) for c in all_cust_attrs])
)

(
    dim_customer.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_300_gold.dbo.gold_dim_customer")
)

print(f"gold_dim_product created! Unique Products: {dim_product.count()}")
print(f"gold_dim_customer created! Unique Customers: {dim_customer.count()}")
display(dim_product.limit(5))
display(dim_customer.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Build & Validate `gold_fact_orders`
# Join `Shipping_Mode_Id` and `Geography_Id` onto Silver line items, standardize date/shift and financial columns, and assert that the fact row count matches Silver (`zero join fan-out`).

# CELL ********************

dim_shipping_mode = spark.table("lh_supplychain_300_gold.dbo.gold_dim_shipping_mode")
dim_geography = spark.table("lh_supplychain_300_gold.dbo.gold_dim_geography")

# Join only on geographic attribute columns (exclude surrogate key and coordinates)
geo_join_cols = [
    c for c in dim_geography.columns
    if c not in ("Geography_Id", "Latitude", "Longitude")
]

df_joined = (
    df_silver
    .join(
        dim_shipping_mode.select("Shipping_Mode_Id", "Shipping_Mode"),
        on="Shipping_Mode",
        how="left",
    )
    .join(
        dim_geography,
        on=[df_silver[c].eqNullSafe(dim_geography[c]) for c in geo_join_cols],
        how="left",
    )
)


def get_col(df, *candidates):
    for c in candidates:
        if c in df.columns:
            return F.col(c)
    raise ValueError(f"None of {candidates} found in DataFrame columns: {df.columns}")


order_ts_col = get_col(df_joined, "order_date_DateOrders", "order_date_(DateOrders)")
ship_ts_col = get_col(df_joined, "shipping_date_DateOrders", "shipping_date_(DateOrders)")

fact_orders = df_joined.select(
    # Composite Primary Key
    F.col("Order_Id"),
    F.col("Order_Item_Id"),
    # Foreign Keys
    F.col("Customer_Id"),
    F.col("Product_Card_Id"),
    F.col("Order_Item_Cardprod_Id"),
    F.col("Shipping_Mode_Id"),
    F.col("Geography_Id"),
    # Dates & Order Timing
    order_ts_col.alias("order_date_DateOrders"),
    ship_ts_col.alias("shipping_date_DateOrders"),
    F.to_date(order_ts_col).alias("Order_Date"),
    F.to_date(ship_ts_col).alias("Shipping_Date"),
    F.hour(order_ts_col).alias("Order_Hour"),
    F.when(F.hour(order_ts_col) >= 12, F.lit("Afternoon / Evening (12 PM+)"))
    .otherwise(F.lit("Morning (Before 12 PM)"))
    .alias("Order_Shift"),
    # Shipping & Delivery Metrics
    F.col("Type"),
    get_col(df_joined, "Days_for_shipping_real", "Days_for_shipping_(real)").alias(
        "Days_for_shipping_real"
    ),
    F.col("Delivery_Status"),
    F.col("Late_delivery_risk"),
    F.col("Product_Status"),
    # Financial & Item Metrics
    F.col("Order_Item_Quantity"),
    F.col("Order_Item_Discount"),
    F.col("Order_Item_Discount_Rate"),
    F.col("Order_Item_Profit_Ratio"),
    F.col("Sales"),
    F.col("Order_Item_Total"),
    F.col("Sales_per_customer"),
    F.col("Benefit_per_order"),
    F.col("Order_Profit_Per_Order"),
)

# Assert exact row-count parity with Silver to guarantee zero join fan-out
silver_count = df_silver.count()
fact_count = fact_orders.count()
assert silver_count == fact_count, (
    f"Row count mismatch! Silver: {silver_count}, Fact: {fact_count}"
)

(
    fact_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_300_gold.dbo.gold_fact_orders")
)

print(f"gold_fact_orders created! Verified exact row count: {fact_count}")
display(fact_orders.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Build `gold_dim_date` (Including +90-Day Forecast Window)
# Generate a continuous daily calendar from the earliest order/shipping date in `gold_fact_orders` through `max_date + 90 days`, flagging future forecast dates via `Is_Future_Forecast_Horizon`.# Build gold_dim_date (+90 Days Future Horizon for Predictions)

# CELL ********************

df_fact = spark.table("lh_supplychain_300_gold.dbo.gold_fact_orders")

date_bounds = df_fact.select(
    F.least(
        F.min(F.to_date("order_date_DateOrders")),
        F.min(F.to_date("shipping_date_DateOrders")),
    ).alias("min_date"),
    F.greatest(
        F.max(F.to_date("order_date_DateOrders")),
        F.max(F.to_date("shipping_date_DateOrders")),
    ).alias("max_date"),
).collect()[0]

min_date = date_bounds["min_date"]
max_date = date_bounds["max_date"]

df_date_range = spark.sql(f"""
    SELECT explode(
        sequence(to_date('{min_date}'), date_add(to_date('{max_date}'), 90), interval 1 day)
    ) AS Date
""")

dim_date = (
    df_date_range
    .withColumn("Date_Key", F.date_format("Date", "yyyyMMdd").cast("int"))
    .withColumn("End_Of_Month", F.last_day("Date"))
    .withColumn("Year", F.year("Date"))
    .withColumn("Quarter", F.quarter("Date"))
    .withColumn("Quarter_Name", F.concat(F.lit("Q"), F.quarter("Date")))
    .withColumn("Year_Quarter", F.concat(F.year("Date"), F.lit("-Q"), F.quarter("Date")))
    .withColumn("Month_Number", F.month("Date"))
    .withColumn("Month_Name", F.date_format("Date", "MMMM"))
    .withColumn("Month_Short", F.date_format("Date", "MMM"))
    .withColumn("Year_Month", F.date_format("Date", "yyyy-MM"))
    .withColumn("Week_Of_Year", F.weekofyear("Date"))
    .withColumn("Day_Of_Month", F.dayofmonth("Date"))
    .withColumn("Day_Of_Week_Num", F.dayofweek("Date"))  # 1 = Sunday, 7 = Saturday
    .withColumn("Day_Name", F.date_format("Date", "EEEE"))
    .withColumn("Day_Short", F.date_format("Date", "EEE"))
    .withColumn("Is_Weekend", F.when(F.dayofweek("Date").isin(1, 7), 1).otherwise(0))
    .withColumn(
        "Is_Future_Forecast_Horizon",
        F.when(F.col("Date") > F.lit(max_date), 1).otherwise(0),
    )
)

(
    dim_date.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_300_gold.dbo.gold_dim_date")
)

print(
    f"gold_dim_date created! Range: {min_date} to {max_date} + 90 days ({dim_date.count()} total days)"
)
display(dim_date.orderBy(F.col("Date").desc()).limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 9. Build Disconnected Slicer Tables
# Create `gold_dim_date_slicer` along with `gold_slicer_past_window` and `gold_slicer_future_window` to drive dynamic lookback and forward-horizon slicers in Power BI.# Dim Date Slicer

# CELL ********************

df_date = spark.read.table("lh_supplychain_300_gold.dbo.gold_dim_date")

# Disconnected date slicer table
df_date_slicer = (
    df_date
    .select(
        F.col("Date"),
        F.last_day(F.col("Date")).alias("End_Of_Month"),
    )
    .distinct()
    .orderBy("Date")
)

(
    df_date_slicer.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_300_gold.dbo.gold_dim_date_slicer")
)

# Past window slicer table (Last 3M, 6M, 12M)
past_windows = [
    ("Last 3M", 3, 3),
    ("Last 6M", 6, 2),
    ("Last 12M", 12, 1),
]
df_past_slicer = spark.createDataFrame(
    past_windows, ["Window_Label", "Months_Back", "Sort_Order"]
)
(
    df_past_slicer.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_300_gold.dbo.gold_slicer_past_window")
)

# Future window slicer table (Next 1M, 2M, 3M)
future_windows = [
    ("Next 1M", 1, 1),
    ("Next 2M", 2, 2),
    ("Next 3M", 3, 3),
]
df_future_slicer = spark.createDataFrame(
    future_windows, ["Window_Label", "Months_Forward", "Sort_Order"]
)
(
    df_future_slicer.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_300_gold.dbo.gold_slicer_future_window")
)

print("Slicer tables created in lh_supplychain_300_gold!")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 10. Measures Table

# CELL ********************

spark.sql("CREATE TABLE lh_supplychain_300_gold.dbo._Measures   AS SELECT 1 AS DummyCol")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }
