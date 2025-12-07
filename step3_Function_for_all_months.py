# Databricks notebook source
# DBTITLE 1,Call the Plan based Monthly forecast notebook
# MAGIC %run 
# MAGIC "/Workspace/Users/thejaswini.p@tvsmotor.com/APS_Level_Plan_based_forecast/Step1_ABC_FMS_Data"

# COMMAND ----------

# DBTITLE 1,Run the code for all months in loop
from datetime import datetime
import pytz
import calendar
import pandas as pd

# Get the current date in IST
ist = pytz.timezone('Asia/Kolkata')
current_date = datetime.now(ist)

# Generate the list of 12 months starting from the current month
months = []
for i in range(12):
    year = current_date.year if current_date.month + i <= 12 else current_date.year + 1
    month = (current_date.month + i - 1) % 12 + 1
    month_name = calendar.month_abbr[month]
    months.append(f"{month_name}-{str(year)[-2:]}")

# Loop through each month and run the target notebook
for monthname in months:
    print(f"Running notebook for month: {monthname}")
    
    # Run the target notebook with the month as an argument
    dbutils.notebook.run(
        "/Workspace/Users/thejaswini.p@tvsmotor.com/APS_Level_Plan_based_forecast/Step2_Domestic_Plan_based_monthly_forecasting",
        timeout_seconds=3600,
        arguments={"monthname": monthname}
    )
    