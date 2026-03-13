# Databricks notebook source
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
            name = "bronze_addresses", 
            table_properties = {'quality':'silver'},
            comment = "raw addresses are ingested here"
           )
def create_bronze_addresses():
    return (
                spark.readStream
                    .format("cloudFiles")
                    .option("cloudFiles.format","csv")
                    .option("cloudFiles.inferColumnTypes","true")
                    .load("/Volumes/circuitbox/landing/operational_data/addresses/")
                    .select("*",F.col("_metadata.file_path").alias("input_file_path"),F.current_timestamp().alias("ingestion_timestamp"))

    )


# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC
# MAGIC
