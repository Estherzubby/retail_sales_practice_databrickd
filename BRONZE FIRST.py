# Databricks notebook source
from pyspark.sql.types import *
import pyspark.sql.functions as F 
catalog_name="project"

# COMMAND ----------

raw_data= "/Volumes/project/source/raw_data/retail_sales_practice_dataset.csv"
df=spark.read.csv(raw_data,header=True,sep=",", inferSchema=True)
df.withColumn("source_data", F.col("_metadata.file_path"))\
   .withColumn("time_stamp", F.current_timestamp())
df.display()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.count()

# COMMAND ----------

display(df.describe())

# COMMAND ----------

df.select("_metadata").show(truncate=False)

# COMMAND ----------

df = df.withColumn("_source_file", F.col("_metadata.file_path")) \
       .withColumn("ingested_at", F.current_timestamp())
df.display()

# COMMAND ----------

df.write.format("delta").mode("overwrite").saveAsTable(f"{catalog_name}.bronze.first")


# COMMAND ----------

from pyspark.sql.functions import col, lit

# COMMAND ----------

df.filter(col("order_id")=="Ord0046").display()

# COMMAND ----------

