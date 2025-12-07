# Databricks notebook source
# DBTITLE 1,Imprt the Packages
import pandas as pd
import numpy as np
import decimal
from datetime import datetime

# COMMAND ----------

# DBTITLE 1,Read the data from widgets
# Define the widget
dbutils.widgets.text("monthname", "")

# Get the value of the widget
monthname = dbutils.widgets.get("monthname")

# COMMAND ----------

# DBTITLE 1,Parts Primary Sales ,ABC_FMS,NDP Data
df = spark.sql(f""" 
    SELECT * FROM (
        SELECT 
            derived_dealer_id as dealer_id, 
            Part_no,
            Order_date,
            SUM(Total_billing_amount) AS value,
            SUM(billing_qty) AS qty
        FROM parts_prod.bumblebee.t_psa_parts_sales_tvs
        WHERE  
            (Order_date BETWEEN last_day(add_months(current_date, -8)) + 1 AND last_day(add_months(current_date, -1)))
            AND order_type IN ('ZCCP','ZSIF','ZSTK','ZVOR','ZHST','ZBLK','ZRED','ZYEW','ZGRN') 
            AND dealer_id IN (SELECT DISTINCT(DEALER_ID) FROM bumblebee.t_psa_dealer_master_mapping)
            AND dealer_id IN (select distinct DEALER_ID from nebula.v_dmsoffline_dbo_dp_dealer where ACTIVE = 1 and DEALER_ID like "30%" and len(DEALER_ID) = 5)
        GROUP BY 1,2,3)""").toPandas()

ABC_FMS_data=spark.sql(f""" select * from sandbox.abc_fms_tej_monthly_ABCFMS""").toPandas()

ndp_data=spark.sql(f""" select PART_NO,NDP,MOQ from hawkeye.v_part_master """).toPandas()

# COMMAND ----------

df['dealer_id'].nunique()

# COMMAND ----------

# DBTITLE 1,Read the Parts Sales Plan by Parts team for selected Month
Plan_BreakDown=pd.read_csv("/Workspace/Users/thejaswini.p@tvsmotor.com/APS_Level_Plan_based_forecast/results/Yearly_Plan.csv")

Plan_BreakDown = Plan_BreakDown[Plan_BreakDown['Plan_month'] == monthname]
Plan_BreakDown=Plan_BreakDown[['dealer_id','APS_Plan']]
Plan_BreakDown['APS_Plan'].sum()

# COMMAND ----------

# DBTITLE 1,Get the avg qty per parts per dealer
df['Order_date'] = pd.to_datetime(df['Order_date'])
df['Month']=df['Order_date'].dt.to_period('M')
grouped_df = df.groupby(['Month', 'dealer_id','Part_no']).agg({'qty': 'sum'}).reset_index()
monthly_df = grouped_df.groupby(['dealer_id','Part_no']).agg(Total_qty=('qty', 'sum'), Months_Count=('Month', 'count')).reset_index()
monthly_df['qty'] = monthly_df['Total_qty'] / monthly_df['Months_Count']
monthly_df['qty'] = monthly_df['qty'].astype(float)
monthly_df['qty'] = monthly_df['qty'].apply(np.ceil)

# COMMAND ----------

# DBTITLE 1,map with ABC_FMS and NDP
ABC_FMS_data.rename(columns={'DEALER_ID': 'dealer_id'}, inplace=True)
monthly_df.rename(columns={'Part_no':'PART_NO'}, inplace=True)

df_merged1=pd.merge(monthly_df,ABC_FMS_data,on =['dealer_id', 'PART_NO'],how='inner')
df_merged=pd.merge(df_merged1,ndp_data,on =['PART_NO'],how='inner')
print(df_merged['dealer_id'].nunique())

# COMMAND ----------

# DBTITLE 1,Plan Value to Qty
df_merged['qty'] = df_merged['qty'].astype(float)
df_merged['NDP'] = df_merged['NDP'].apply(decimal.Decimal).astype(float)
df_merged['OrderValue'] = df_merged['qty']*df_merged['NDP']
df_merged['ABC_FMS'] = df_merged['ABC_class'].str.cat(df_merged['Fsn_class'])

conditions = [
    (df_merged['ABC_FMS'] == 'AF'),
    (df_merged['ABC_FMS'] == 'AM'),
    (df_merged['ABC_FMS'] == 'BF'),
    (df_merged['ABC_FMS'] == 'BM'),
    (df_merged['ABC_FMS'] == 'CF'),
    (df_merged['ABC_FMS'] == 'CM'),
    (df_merged['ABC_FMS'] == 'AS'),
    (df_merged['ABC_FMS'] == 'BS'),
    (df_merged['ABC_FMS'] == 'CS')
]

# Define the choices
choices = [0.8, 0.8, 0.8, 0.72, 0.72, 0.72, 0.68, 0.68, 0.68]
# Apply np.select to create the 'result' column
df_merged['ABC_FMS_Ratio'] = np.select(conditions, choices, default=0)

Plan_BreakDown['dealer_id'] = Plan_BreakDown['dealer_id'].astype(str)
df_merged=pd.merge(df_merged,Plan_BreakDown,on =['dealer_id'],how='inner')
df_dpo = df_merged.groupby(['dealer_id']).agg({'OrderValue': 'sum'}).reset_index()
df_dpo.rename(columns={'OrderValue':'APS_Level_OrderValue'}, inplace=True)

df_merged=df_merged.merge(df_dpo,on='dealer_id',how='inner')

df_merged['plan_and_order'] = (df_merged['APS_Plan']-df_merged['APS_Level_OrderValue'])/df_merged['APS_Plan']
df_merged['Updated_Qty'] = df_merged['qty'] + (df_merged['plan_and_order']*df_merged['ABC_FMS_Ratio']*df_merged['qty'])

df_merged['Rounded_Qty'] = df_merged['Updated_Qty'].apply(np.ceil)
df_merged['upadte_qty_ndp'] = df_merged['Rounded_Qty'] * df_merged['NDP']
df_merged['Updated_Qty'] = df_merged['Updated_Qty'].astype(float)
df_merged['Rounded_Qty'] = df_merged['Rounded_Qty'].astype(float)
df_merged['upadte_qty_ndp'] = df_merged['upadte_qty_ndp'].astype(float)
df_merged['Updated_Qty'] = df_merged['Updated_Qty'].apply(lambda x: max(0, x))
df_merged['Rounded_Qty'] = df_merged['Rounded_Qty'].apply(lambda x: max(0, x))
df_merged['upadte_qty_ndp'] = df_merged['upadte_qty_ndp'].apply(lambda x: max(0, x))
#df_merged['Rounded_Qty'] = df_merged['Rounded_Qty'].clip(lower=0)
#df_merged['upadte_qty_ndp'] = df_merged['upadte_qty_ndp'].clip(lower=0)
df_merged = df_merged[['dealer_id','PART_NO','ABC_FMS','NDP','Rounded_Qty','upadte_qty_ndp']]

df_merged['ABC'] = df_merged['ABC_FMS'].str[0]
df_merged['FMS'] = df_merged['ABC_FMS'].str[1]
# Define a function to categorize the values
def categorize_parts(value):
    if value in ['AF', 'AM', 'BF']:
        return 'Runner'
    elif value in ['BM', 'CF']:
        return 'Repeater'
    else:
        return 'Stranger'

# Apply the function to create the new column 'parts_category'
df_merged['PARTCATEGORY'] = df_merged['ABC_FMS'].apply(categorize_parts)
df_merged = df_merged.rename(columns={'Rounded_Qty': 'QTY', 'dealer_id': 'APS_ID','PART_NO' : 'Part_No'})

# Dropping the columns
df_merged = df_merged.drop(['ABC_FMS'], axis = 1)
df_merged['Month'] = monthname
df_merged['Type_of_Part'] = '2W'
df_merged['Timestamp'] = df_merged.apply(lambda row: datetime.now(), axis=1)

# COMMAND ----------

# DBTITLE 1,Updating the Monthly data to Table
from datetime import datetime
import pytz

print(monthname)
# Get the current month in IST
ist = pytz.timezone('Asia/Kolkata')
current_month_ist = datetime.now(ist).strftime('%b-%y')


spark_df_merged = spark.createDataFrame(df_merged)

if monthname == current_month_ist:
    # When the month is the current month in IST
    spark.sql("""drop table sandbox.monthly_plann_allocation_to_O9_base""")   

    spark_df_merged.write.mode("overwrite").format("delta").partitionBy("Month").saveAsTable("sandbox.monthly_plann_allocation_to_O9_base")
    
else:
    # When the month is not the current month in IST
    spark_df_merged.write.mode("overwrite").format("delta").partitionBy("Month").saveAsTable("sandbox.monthly_plann_allocation_to_O9")

    spark.sql("""
              insert into sandbox.monthly_plann_allocation_to_O9_base 
              select
              APS_ID,Part_No,NDP,QTY,upadte_qty_ndp,ABC,FMS,PARTCATEGORY,Month,Type_of_Part,Timestamp
              from sandbox.monthly_plann_allocation_to_O9
    """)