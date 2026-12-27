# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "5300b2e1-b24e-4471-b4a3-4ec882191cb8",
# META       "default_lakehouse_name": "LH_RetailPulse",
# META       "default_lakehouse_workspace_id": "a5dcd3a8-18b6-4ebc-8050-266393201199",
# META       "known_lakehouses": [
# META         {
# META           "id": "5300b2e1-b24e-4471-b4a3-4ec882191cb8"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Check that the uploaded source file is accessible
files = notebookutils.fs.ls("Files/")

for file in files:
    print(file.name, file.size)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import current_timestamp, input_file_name

# Read the raw CSV
df_bronze = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .option("encoding", "UTF-8")
    .csv("Files/online_retail.csv")
)

# Add ingestion metadata
df_bronze = (
    df_bronze
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", input_file_name())
)

# Write as a managed Delta table
(
    df_bronze.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("bronze_online_retail")
)

print("Bronze table created")
print("Rows:", spark.table("bronze_online_retail").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.table("bronze_online_retail")

print("Columns:")
df.printSchema()

print("Sample records:")
display(df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, when, sum as spark_sum
)

display(
    df.select([
        count(when(col(c).isNull(), c)).alias(c)
        for c in df.columns
    ])
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, to_timestamp, trim, upper,
    current_timestamp
)

# Remove rows without essential identifiers
df_clean = df.filter(
    col("InvoiceNo").isNotNull() &
    col("StockCode").isNotNull() &
    col("InvoiceDate").isNotNull()
)

# Remove duplicate source records
df_clean = df_clean.dropDuplicates()

# Identify cancelled invoices separately
df_cancelled = df_clean.filter(
    upper(trim(col("InvoiceNo"))).startswith("C")
)

# Keep valid sales transactions
df_silver = df_clean.filter(
    ~upper(trim(col("InvoiceNo"))).startswith("C")
).filter(
    (col("Quantity") > 0) &
    (col("UnitPrice") > 0)
)

# Parse date and calculate revenue
df_silver = (
    df_silver
    .withColumn(
        "InvoiceDate",
        to_timestamp(col("InvoiceDate"), "M/d/yyyy H:mm")
    )
    .withColumn(
        "Revenue",
        col("Quantity") * col("UnitPrice")
    )
    .withColumn("silver_processed_at", current_timestamp())
)

# Save as managed Delta table
df_silver.write.format("delta").mode("overwrite").saveAsTable(
    "silver_online_retail"
)

print("Silver rows:", spark.table("silver_online_retail").count())
print("Cancelled invoice rows:", df_cancelled.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, sum as spark_sum, min, max
)

silver = spark.table("silver_online_retail")

silver.select(
    count("*").alias("total_rows"),
    count(when(col("CustomerID").isNull(), 1)).alias("null_customer_ids"),
    count(when(col("Description").isNull(), 1)).alias("null_descriptions"),
    count(when(col("Revenue") <= 0, 1)).alias("invalid_revenue_rows"),
    spark_sum("Revenue").alias("total_revenue"),
    min("InvoiceDate").alias("earliest_date"),
    max("InvoiceDate").alias("latest_date")
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

silver = spark.table("silver_online_retail")

window_product = Window.orderBy("StockCode")

dim_product = (
    silver
    .select("StockCode", "Description")
    .dropDuplicates(["StockCode"])
    .withColumn("ProductKey", row_number().over(window_product))
    .select("ProductKey", "StockCode", "Description")
)

dim_product.write.format("delta").mode("overwrite").saveAsTable(
    "gold_dim_product"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

window_customer = Window.orderBy("CustomerID")

dim_customer = (
    silver
    .filter(col("CustomerID").isNotNull())
    .select("CustomerID", "Country")
    .dropDuplicates(["CustomerID"])
    .withColumn("CustomerKey", row_number().over(window_customer))
    .select("CustomerKey", "CustomerID", "Country")
)

dim_customer.write.format("delta").mode("overwrite").saveAsTable(
    "gold_dim_customer"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    to_date, year, month, dayofmonth, date_format
)

dim_date = (
    silver
    .select(to_date("InvoiceDate").alias("FullDate"))
    .dropDuplicates()
    .withColumn("DateKey", date_format("FullDate", "yyyyMMdd").cast("int"))
    .withColumn("Year", year("FullDate"))
    .withColumn("Month", month("FullDate"))
    .withColumn("Day", dayofmonth("FullDate"))
    .withColumn("MonthName", date_format("FullDate", "MMMM"))
    .select("DateKey", "FullDate", "Year", "Month", "Day", "MonthName")
)

dim_date.write.format("delta").mode("overwrite").saveAsTable(
    "gold_dim_date"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import to_date, date_format

fact_sales = (
    silver
    .withColumn(
        "DateKey",
        date_format(to_date("InvoiceDate"), "yyyyMMdd").cast("int")
    )
    .join(dim_product.select("ProductKey", "StockCode"), "StockCode", "left")
    .join(dim_customer.select("CustomerKey", "CustomerID"), "CustomerID", "left")
    .select(
        "InvoiceNo",
        "ProductKey",
        "CustomerKey",
        "DateKey",
        "Quantity",
        "UnitPrice",
        "Revenue",
        "Country"
    )
)

fact_sales.write.format("delta").mode("overwrite").saveAsTable(
    "gold_fact_sales"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

tables = [
    "gold_dim_product",
    "gold_dim_customer",
    "gold_dim_date",
    "gold_fact_sales"
]

for table in tables:
    print(table, spark.table(table).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
SELECT
    COUNT(*) AS transaction_rows,
    ROUND(SUM(Revenue), 2) AS total_revenue
FROM gold_fact_sales
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Available tables:")
spark.sql("SHOW TABLES").show(truncate=False)

print("Silver row count:")
print(spark.table("silver_online_retail").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import sum as spark_sum, count

tables = [
    "gold_dim_product",
    "gold_dim_customer",
    "gold_dim_date",
    "gold_fact_sales"
]

for table in tables:
    print(f"{table}: {spark.table(table).count()} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
SELECT
    COUNT(*) AS total_rows,
    ROUND(SUM(Revenue), 2) AS total_revenue,
    COUNT(DISTINCT InvoiceNo) AS unique_invoices
FROM gold_fact_sales
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
SELECT
    COUNT(*) AS total_rows,
    SUM(CASE WHEN ProductKey IS NULL THEN 1 ELSE 0 END)
        AS missing_product_keys,
    SUM(CASE WHEN DateKey IS NULL THEN 1 ELSE 0 END)
        AS missing_date_keys,
    SUM(CASE WHEN CustomerKey IS NULL THEN 1 ELSE 0 END)
        AS unknown_customer_keys
FROM gold_fact_sales
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("gold_dim_customer").printSchema()
spark.table("gold_fact_sales").printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
MERGE INTO gold_dim_customer AS target
USING (
    SELECT
        CAST(0 AS INT) AS CustomerKey,
        CAST(NULL AS INT) AS CustomerID,
        'Unknown' AS Country
) AS source
ON target.CustomerKey = source.CustomerKey

WHEN NOT MATCHED THEN
    INSERT (CustomerKey, CustomerID, Country)
    VALUES (source.CustomerKey, source.CustomerID, source.Country)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
UPDATE gold_fact_sales
SET CustomerKey = 0
WHERE CustomerKey IS NULL
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
SELECT
    COUNT(*) AS total_rows,
    SUM(CASE WHEN ProductKey IS NULL THEN 1 ELSE 0 END)
        AS missing_product_keys,
    SUM(CASE WHEN DateKey IS NULL THEN 1 ELSE 0 END)
        AS missing_date_keys,
    SUM(CASE WHEN CustomerKey IS NULL THEN 1 ELSE 0 END)
        AS missing_customer_keys,
    SUM(CASE WHEN CustomerKey = 0 THEN 1 ELSE 0 END)
        AS unknown_customer_rows
FROM gold_fact_sales
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
