# Databricks notebook source
entities = ["customers","trips","vehicles","drivers","locations","payments"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Streaming Data

# COMMAND ----------

for entity in entities:
    df_batch= spark.read.format('csv')\
                .option("header","true")\
                .option("inferSchema","true")\
                .load(f"/Volumes/pysparkdbt_project/source/source_data/{entity}")
    schema_entity = df_batch.schema


    df = spark.readStream.format("csv")\
                        .option("header","true")\
                        .schema(schema_entity)\
                        .load(f"/Volumes/pysparkdbt_project/source/source_data/{entity}/")
    df.writeStream.format("delta")\
                    .outputMode("append")\
                    .option("checkpointLocation",f"/Volumes/pysparkdbt_project/bronze_tier/checkpoint/{entity}")\
                    .trigger(once=True)\
                    .toTable(f"pysparkdbt_project.bronze_tier.{entity}")
