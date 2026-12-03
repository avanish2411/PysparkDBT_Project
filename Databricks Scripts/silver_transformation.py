# Databricks notebook source
import os, sys

# COMMAND ----------

current_dir = os.getcwd()
sys.path.append(current_dir)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Customer Data and Transformation

# COMMAND ----------

# Reading the Data
df = spark.read.table("pysparkdbt_project.bronze_tier.customers")

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import concat, row_number

# Transformation for phone number, name and domain
df = df.withColumns(
    {
        "phone_number": regexp_replace("phone_number", r"[^0-9]", ""),
        "full_name": concat_ws(" ", "first_name", "last_name"),
        "domain" : split(col("email"),"@").getItem(1)
    }
)

# COMMAND ----------

from utils.custom_utils import transformation
cust_obj = transformation()

# Deduplication
df_dedup = cust_obj.dedup(
    df,
    ['customer_id'],
    'last_updated_timestamp'
)



# COMMAND ----------

# Adding process_timestamp
df = cust_obj.process_timestamp(df_dedup)

# COMMAND ----------

# Upserting the Data
from delta.tables import DeltaTable

if not spark.catalog.tableExists("pysparkdbt_project.silver_tier.customers"):
  df.write.format('delta').mode("append").saveAsTable("pysparkdbt_project.silver_tier.customers")
else:
  cust_obj.upsert(df,['customer_id'],'customers','last_updated_timestamp')
  

# COMMAND ----------

# MAGIC %md
# MAGIC ### Driver Data and Transformation

# COMMAND ----------

# Reading Data
df_d = spark.read.table("pysparkdbt_project.bronze_tier.drivers")

# Transformation for phone number and name
df_driver = df_d.withColumns(
    {
        "phone_number": regexp_replace("phone_number", r"[^0-9]", ""),
        "full_name": concat_ws(" ", "first_name", "last_name"),
    }
)

# COMMAND ----------

driver_obj = transformation()

# Deduplication
df_driver = driver_obj.dedup(
    df_driver,
    ['driver_id'],
    'last_updated_timestamp'
)

# Adding process_timestamp
df_driver = driver_obj.process_timestamp(df_driver)

# Upserting the data
if not spark.catalog.tableExists("pysparkdbt_project.silver_tier.drivers"):
  df_driver.write.format('delta').mode("append").saveAsTable("pysparkdbt_project.silver_tier.drivers")
else:
  driver_obj.upsert(df_driver,['driver_id'],'drivers','last_updated_timestamp')

# COMMAND ----------

# MAGIC %md
# MAGIC ### Location Data and Transformation

# COMMAND ----------

# Reading Data
df_loc = spark.read.table("pysparkdbt_project.bronze_tier.locations")
loc_obj = transformation()

# Deduplication
df_loc = loc_obj.dedup(
    df_loc,
    ['location_id'],
    'last_updated_timestamp'
)

# Adding process_timestamp
df_loc = loc_obj.process_timestamp(df_loc)

# Upserting the data
if not spark.catalog.tableExists("pysparkdbt_project.silver_tier.locations"):
  df_loc.write.format('delta').mode("append").saveAsTable("pysparkdbt_project.silver_tier.locations")
else:
  loc_obj.upsert(df_loc,['location_id'],'locations','last_updated_timestamp')

# COMMAND ----------

# MAGIC %md
# MAGIC ### Payment Data and Transformation

# COMMAND ----------

# Reading data
df_pay = spark.read.table("pysparkdbt_project.bronze_tier.payments")
pay_obj = transformation()

# Deduplication
df_pay = pay_obj.dedup(
    df_pay,
    ['payment_id'],
    'last_updated_timestamp'
)

# Adding process_timestamp
df_pay = pay_obj.process_timestamp(df_pay)

# Upserting the data
if not spark.catalog.tableExists("pysparkdbt_project.silver_tier.paymets"):
  df_pay.write.format('delta').mode("append").saveAsTable("pysparkdbt_project.silver_tier.payments")
else:
  pay_obj.upsert(df_pay,['payment_id'],'payments','last_updated_timestamp')

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vehicle Data and Transformation
# MAGIC

# COMMAND ----------

#reading the data
df_vehicle = spark.read.table("pysparkdbt_project.bronze_tier.vehicles")
vehicle_obj = transformation()

# deduplication
df_vehicle = vehicle_obj.dedup(
    df_vehicle,
    ['vehicle_id'],
    'last_updated_timestamp'
)

# Adding process_timestamp
df_vehicle = vehicle_obj.process_timestamp(df_vehicle)

# Upserting the data
if not spark.catalog.tableExists("pysparkdbt_project.silver_tier.vehicles"):
  df_vehicle.write.format('delta').mode("append").saveAsTable("pysparkdbt_project.silver_tier.vehicles")
else:
  vehicle_obj.upsert(df_vehicle,['vehicle_id'],'vehicles','last_updated_timestamp')