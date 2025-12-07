# Databricks notebook source
import pandas as pd
from pyspark.sql.functions import col
from pyspark.sql.types import LongType
from pyspark.sql.functions import to_timestamp

# COMMAND ----------

# DBTITLE 1,Forecast_Upload
df1 = spark.sql("""
    SELECT APS_ID, Part_No, ABC, FMS, PARTCATEGORY, Month, CAST(QTY AS long) AS QTY, Type_of_Part, created_on 
    FROM (
        SELECT APS_ID,Part_No, ABC, FMS, PARTCATEGORY, Month, QTY, Type_of_Part, Timestamp AS created_on
        FROM sandbox.monthly_plann_allocation_to_O9_base WHERE Month not in (select distinct Month from sandbox.monthly_APS_forecast)
        UNION ALL 
        select APS_ID,Part_No, ABC, FMS, PARTCATEGORY, Month, QTY, Type_of_Part, created_on from sandbox.monthly_APS_forecast
    )
""")

df1 = df1.withColumn("created_on", to_timestamp(col("created_on")))

df2 = spark.sql("""select * from parts_prod.bumblebee.t_forecast_aps""")

from pyspark.sql.functions import col

# Get schemas of both DataFrames
schema1 = df1.schema
schema2 = df2.schema

# Identify column type mismatches
mismatches = []
for field1, field2 in zip(schema1, schema2):
    if field1.dataType != field2.dataType:
        mismatches.append((field1.name, field1.dataType, field2.dataType))

# Print mismatches
if mismatches:
    print("Column type mismatches found:")
    for name, type1, type2 in mismatches:
        print(f"Column '{name}' type mismatch: {type1} -> {type2}")
else:
    print("No column type mismatches found.")

# Change column types of df1 to match df2
for name, type1, type2 in mismatches:
    df1 = df1.withColumn(name, col(name).cast(type2))

# Show the updated df1 schema
df1.printSchema()

def create_bummblebeeTable(data, tableName ): 
    mount_path='abfss://bumblebee@tvsmazpartsstaprd01de.dfs.core.windows.net/ptc/forecast_aps/'
    deltapath=mount_path + tableName
    Unit = {
      data
        .write
        .format("delta")
        .mode('Overwrite')
        .save(deltapath)
   }
    #spark.sql("DROP TABLE IF EXISTS parts_prod.{}.{}".format('bumblebee',tableName))
    spark.sql("CREATE TABLE IF NOT EXISTS parts_prod.{}.{} USING delta LOCATION  '{}'".format('bumblebee',tableName, deltapath))

create_bummblebeeTable(df1, "t_forecast_aps" )

# COMMAND ----------

