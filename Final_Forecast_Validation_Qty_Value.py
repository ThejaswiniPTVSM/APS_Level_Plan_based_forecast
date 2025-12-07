# Databricks notebook source
import pandas as pd
from datetime import datetime
from dateutil.relativedelta import relativedelta

# COMMAND ----------

### nithin 
# 
# #Part NDP Details from hulk.dmsoffline_dbo_dp_spare_sap_master
NDP_Part_Wise = spark.sql(""" select Part_no,NDP from (                
    SELECT distinct PART_NO as Part_no, MAX(INSERTED_DATE) as Latest_Inserted_Date, NDP_601 as NDP
    FROM hulk.dmsoffline_dbo_dp_spare_sap_master 
    GROUP BY PART_NO, NDP_601)
""").toPandas()

#Forecast data for last month
forecast_data = spark.sql(f""" SELECT Part_No as Part_no, APS_ID, Month, QTY FROM bumblebee.t_forecast_aps""").toPandas()

# Dynamically filter to the current month (e.g., Oct-25, Nov-25, etc.)
from datetime import datetime
target_month = (datetime.now() - relativedelta(months=1)).strftime('%b-%y')
forecast_data = forecast_data[forecast_data['Month'] == target_month]

forecast_data = pd.merge(forecast_data, NDP_Part_Wise, on=['Part_no'], how='inner')
forecast_data['forecast_Value'] = forecast_data['QTY'] * forecast_data['NDP'].astype(float)
forecast_data.rename(columns={'QTY': 'forecast_QTY'}, inplace=True)

# Group by Part_no and Month, then sum forecast_QTY and forecast_Value
forecast = forecast_data.groupby(['Part_no', 'Month']).agg({'forecast_QTY': 'sum', 'forecast_Value': 'sum'}).reset_index()
forecast.head(5)

# COMMAND ----------

#Part NDP Details from hulk.dmsoffline_dbo_dp_spare_sap_master
NDP_Part_Wise = spark.sql(""" select Part_no,NDP from (                
    SELECT distinct PART_NO as Part_no, MAX(INSERTED_DATE) as Latest_Inserted_Date, NDP_601 as NDP
    FROM parts_prod.hulk.dmsoffline_dbo_dp_spare_sap_master 
    GROUP BY PART_NO, NDP_601)
""").toPandas()

#Forecast data for last month
forecast_data = spark.sql(f""" SELECT Part_No as Part_no, APS_ID, Month, QTY FROM parts_prod.bumblebee.t_forecast_aps""").toPandas()

# Dynamically filter to the current month (e.g., Oct-25, Nov-25, etc.)
from datetime import datetime
target_month = (datetime.now() - relativedelta(months=1)).strftime('%b-%y')
forecast_data = forecast_data[forecast_data['Month'] == target_month]

forecast_data = pd.merge(forecast_data, NDP_Part_Wise, on=['Part_no'], how='inner')
forecast_data['forecast_Value'] = forecast_data['QTY'] * forecast_data['NDP'].astype(float)
forecast_data.rename(columns={'QTY': 'forecast_QTY'}, inplace=True)

# Group by Part_no and Month, then sum forecast_QTY and forecast_Value
forecast = forecast_data.groupby(['Part_no', 'Month']).agg({'forecast_QTY': 'sum', 'forecast_Value': 'sum'}).reset_index()
forecast.head(5)

# COMMAND ----------

#Primary Sales Data for last month
from datetime import datetime
from dateutil.relativedelta import relativedelta

# Get last month's first and last day
last_month = datetime.now() - relativedelta(months=1)
start_date = last_month.replace(day=1).strftime('%Y-%m-%d')
end_date = (last_month.replace(day=1) + relativedelta(months=1) - relativedelta(days=1)).strftime('%Y-%m-%d')

df_new = spark.sql(f""" 
        SELECT 
            Part_no,
            date_format(Order_date, 'MMM-yy') as Month,
            SUM(billing_qty) AS Billing_qty,
            SUM(Order_qty) AS order_quantity
        FROM bumblebee.t_psa_parts_sales_tvs_hana 
        WHERE  
            Order_date BETWEEN '{start_date}' AND '{end_date}'
        GROUP BY all""").toPandas()

merged_df = pd.merge(df_new, NDP_Part_Wise[['Part_no', 'NDP']], on='Part_no', how='left')
merged_df['Order_value'] = (merged_df['order_quantity'] * merged_df['NDP']).astype(float)
merged_df['Order_value'] = merged_df['Order_value'].round(2)
merged_df['billing_value'] = (merged_df['Billing_qty'] * merged_df['NDP']).astype(float)
merged_df['billing_value'] = merged_df['billing_value'].round(2)

# Group by Part_no and Month, then sum Billing_qty, order_quantity, Order_value, and billing_value
billing_data = merged_df.groupby(['Part_no', 'Month']).agg({
    'Billing_qty': 'sum',
    'order_quantity': 'sum',
    'Order_value': 'sum',
    'billing_value': 'sum'
}).reset_index()

billing_data.head(5)

# COMMAND ----------

# Perform a left join between billing_data and forecast on Part_no
final_data = pd.merge(billing_data, forecast, on='Part_no', how='left').drop(columns=['Month_y'])

# Filter out rows where Part_no starts with 'KE' and forecast_QTY is not null
final_data = final_data[
    (~final_data['Part_no'].astype(str).str.startswith('KE')) &
    (final_data['forecast_QTY'].notnull())
]

# Add ERROR column as ABS(billing_value - forecast_Value)
final_data['ERROR'] = (final_data['billing_value'] - final_data['forecast_Value']).abs()

final_data.head(5)

# COMMAND ----------

accuracy=1-final_data['ERROR'].sum()/final_data['billing_value'].sum()
accuracy

# COMMAND ----------

