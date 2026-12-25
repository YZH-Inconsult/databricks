# Databricks notebook source

from pyspark.sql import functions as F

# COMMAND ----------

# Read parameters from Databricks Job
target_env = dbutils.widgets.get("target_env")

if target_env not in ("dev", "prod"):
    raise ValueError(f"Invalid environment: {target_env}")

table_name = f"workspace.default.sales_bundle_{target_env}"

print(f"Environment: {target_env}")
print(f"Target table: {table_name}")

# COMMAND ----------

# Extract
data = [
    (1, "Laptop", 1200, 2),
    (2, "Phone", 800, 3),
    (3, "Tablet", 500, 4),
    (4, "Mouse", 50, 10)
]
df = spark.createDataFrame(
    data,
    ["id", "product", "price", "quantity"]
)

# COMMAND ----------

# Transform
df = df.withColumn(
    "total_sales",
    F.col("price") * F.col("quantity")
)

# COMMAND ----------

# Load
df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(table_name)

print(f"Successfully written to {table_name}")

# COMMAND ----------

# Display results
display(df)