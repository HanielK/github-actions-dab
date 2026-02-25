# Databricks notebook source
# MAGIC %md
# MAGIC # Data Availability Dashboard Queries
# MAGIC This notebook provides basic queries to analyze data availability for the Schemas in Curate layer of the PD Lakhouse.
# MAGIC
# MAGIC
# MAGIC ### Overview
# MAGIC | Detail Tag | Information|
# MAGIC | ----------- | ----------- | 
# MAGIC | Originally created By | Haniel W. | 
# MAGIC | E.g. Input Datasets |<li> gpc_grid </li>  <li> gpc_jets </li> <li> gpc_meter </li>  <li> gpc_outage </li> <li> gpc_teams </li>
# MAGIC  
# MAGIC
# MAGIC ### History
# MAGIC | Date| Developed By| Description |
# MAGIC | ----------- | ----------- | ------------|
# MAGIC | 5th NOV 2025 | Hanielw W. | <li> Notebook created to define metrics for data loads in the Curate Layer</li>
# MAGIC |  |  | <li> </li>  <li> </li>

# COMMAND ----------

# MAGIC %md
# MAGIC ##Define Parameters

# COMMAND ----------

dbutils.widgets.text("flow_id", "")
dbutils.widgets.text("flow_name", "")
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.text("event_id", "")
dbutils.widgets.text("event_name", "")
dbutils.widgets.text("notebook_path", "")
dbutils.widgets.text("WORKSPACE_ROOT", "")
#-------------------------------------------------------------------
flow_id = dbutils.widgets.get("flow_id")
flow_name = dbutils.widgets.get("flow_name")
run_id   = dbutils.widgets.get("run_id")
task_name = dbutils.widgets.get("task_name")
event_id = dbutils.widgets.get("event_id")
event_name = dbutils.widgets.get("event_name")
WORKSPACE_ROOT = dbutils.widgets.get("WORKSPACE_ROOT").rstrip("/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dependancies

# COMMAND ----------

# MAGIC %run /Workspace/common/functions

# COMMAND ----------

#----------------------------------------------------------
#Defininitions for log table paths 
#----------------------------------------------------------

catalog = getCatalog()
project_path = getProjectPath("gp", "dqo") # expected output: abfss://dqo@gppddapdvstorproj.dfs.core.windows.net
#---------------------------------------------------------------------------------------------
print(project_path)
print(catalog)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Track List of Current Tables in a Schema

# COMMAND ----------

# set the catalog and schema (WORKING)
catalog = getCatalog()
schem = 'gpc_proj_dqo'

# swithce to the catalog and schema
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schem}")

#list tables
tables_df = spark.sql("SHOW TABLES")

display(tables_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Counts by Schema and Table Name

# COMMAND ----------

# MAGIC %md
# MAGIC #####Counts: Generate list of each Source schema and Tables

# COMMAND ----------


# Dependent on execution of Cell #8 - OPTIMIZED PERFROMANCE

from pyspark.sql.functions import col

catalog = getCatalog() # Get Catalog for Environment

#get tables with '_md_loaded_tstp_utc' column (WORKING)
tables_df = spark.sql(f"""
                      SELECT table_schema, table_name
                      FROM {catalog}.information_schema.tables
                      WHERE table_name IN (
                          SELECT table_name
                          FROM {catalog}.information_schema.columns
                          WHERE column_name = '_md_loaded_tstp_utc'
                      )
                      """)

#filetr for ONLY GPC tables (Curted and Raw)
gpc_tables_df = tables_df.filter(tables_df.table_schema.rlike('^gpc_'))

#filetr for ONLY GPC curated tables 
cur_tables_df = gpc_tables_df.filter(
    (~gpc_tables_df.table_schema.rlike('^gpc_raw_')) &
    # (~gpc_tables_df.table_schema.rlike('gpc_stomp')) & # temp removal of STOPM due o #Insufficient privileges:User does not have SELECT
    # (~gpc_tables_df.table_schema.rlike('gpc_proj_pdda')) &
    (~gpc_tables_df.table_schema.rlike('gpc_proj_pdev')) &  #User does not have SELECT on gpc_proj_pdev 
    # (~gpc_tables_df.table_schema.rlike('gpc_wattnetplus')) &  #User does not have SELECT on gpc_proj_pdev
    # (~gpc_tables_df.table_schema.rlike('gpc_p6')) &
    # (~gpc_tables_df.table_schema.rlike('gpc_maximo')) &
    # (~gpc_tables_df.table_schema.rlike('gpc_antx')) &
    # (~gpc_tables_df.table_schema.rlike('gpc_arcos')) &
    (~gpc_tables_df.table_schema.rlike('gpc_proj_pdda_2'))&
    (~gpc_tables_df.table_schema.rlike('gpc_share_stormpred')) & #Insufficient privileges:User does not have SELECT on Table 
    (~gpc_tables_df.table_schema.rlike('gpc_share_voltagy'))  #Insufficient privileges:User does not have SELECT on Table 
    # (~gpc_tables_df.table_name.rlike('absit_type')) & #Insufficient privileges:User does not have SELECT on Table 'powerdelivery_dv.gpc_stomp.absit_type'
    # (~gpc_tables_df.table_name.rlike('absit')) & #Insufficient privileges:User does not have SELECT on Table 'powerdelivery_dv.gpc_stomp.absit'
    # (~gpc_tables_df.table_name.rlike('absit_failure')) #User does not have SELECT on Table 'powerdelivery_dv.gpc_stomp.absit_failure'
)

## uncomment to view list of GPC chemas and tables
display(cur_tables_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #####Counts: Days since last loaded & total records for last 90 Days for each table

# COMMAND ----------

# Generate and execute queries for each table (cur_table_data_avail_log table)
from pyspark.sql.functions import col, lit
from pyspark.sql.utils import AnalysisException

env = getEnv()  # Get environment abbreviation
catalog = getCatalog() # Get Catalog for Environment

query_result = []
insufficient_privileges = []
abac_protected_tables = []

for row in cur_tables_df.collect():
    table_name = f"{catalog}.{row['table_schema']}.{row['table_name']}"
    try:
        # Try to access the table schema
        try:
            table_schema = spark.table(table_name).schema
        except AnalysisException as e:
            if (
                "ABAC" in str(e)
                or "protected by an ABAC policy" in str(e)
                or "DBR version 16.4 or higher is required" in str(e)
            ):
                abac_protected_tables.append(table_name)
                continue
            elif "Insufficient privileges" in str(e):
                insufficient_privileges.append(table_name)
                continue
            else:
                raise
        if '_md_loaded_tstp_utc' in [field.name for field in table_schema.fields]:
            query = f"""
                SELECT 
                    DATEDIFF(CURRENT_TIMESTAMP(), MAX(_md_loaded_tstp_utc)) AS days_since_last_load,
                    COUNT(*) as total_records, 
                    MAX(_md_loaded_tstp_utc) AS latest_load_date,
                    '{row['table_schema']}.{row['table_name']}' AS table_name, 
                    '{row['table_schema']}' AS source_schema,
                    date_format(current_timestamp(), 'yyyy-MM') AS _md_part 
                FROM {table_name}
                WHERE _md_loaded_tstp_utc >= current_timestamp() - INTERVAL 90 DAYS
            """
            result = spark.sql(query).collect()
            query_result.extend(result)
    except AnalysisException as e:
        if "Insufficient privileges" in str(e):
            insufficient_privileges.append(f"{row['table_schema']}.{row['table_name']}")
        else:
            raise

df = spark.createDataFrame(query_result)

# Add environment column
days_since_df = df.withColumn('pd_env', lit(env))
display(days_since_df)

# Optionally display or log insufficient privileges
if insufficient_privileges:
    print("Insufficient privileges for the following tables:")
    for tbl in insufficient_privileges:
        print(tbl)

# Optionally log or display skipped tables
if abac_protected_tables:
    print("ABAC-protected or DBR version too low for the following tables:")
    for tbl in abac_protected_tables:
        print(tbl)

# COMMAND ----------

# MAGIC %md
# MAGIC #####Counts: Total Records loaded for each Table in past 7 days

# COMMAND ----------

from pyspark.sql.functions import col, lit
from pyspark.sql.utils import AnalysisException

env = getEnv()  # Get environment abbreviation
catalog = getCatalog() # Get Catalog for Environment

query_result = []
insufficient_privileges = []
abac_protected_tables = []

for row in cur_tables_df.collect():
    table_name = f"{catalog}.{row['table_schema']}.{row['table_name']}"
    try:
        # Check if the column exists in the table
        try:
            table_schema = spark.table(table_name).schema
        except AnalysisException as e:
            if (
                "ABAC" in str(e)
                or "protected by an ABAC policy" in str(e)
                or "DBR version 16.4 or higher is required" in str(e)
            ):
                abac_protected_tables.append(table_name)
                continue
            elif "permission" in str(e).lower():
                continue
            else:
                raise
        if '_md_loaded_tstp_utc' in [field.name for field in table_schema.fields]:
            query = f"""
                SELECT COUNT(*) AS seven_day_load_count,
                '{row['table_schema']}.{row['table_name']}' AS table_name, 
                '{row['table_schema']}' AS source_schema,
                date_format(current_timestamp(), 'yyyy-MM') AS _md_part
                FROM {catalog}.{row['table_schema']}.{row['table_name']}
                WHERE _md_loaded_tstp_utc >= current_timestamp() - INTERVAL 7 DAYS
            """
            result = spark.sql(query).collect()
            query_result.extend(result)
    except AnalysisException as e:
        if "Insufficient privileges" in str(e):
            insufficient_privileges.append(f"{row['table_schema']}.{row['table_name']}")
        else:
            raise

df = spark.createDataFrame(query_result)
seven_days_df = df.withColumn('pd_env', lit(env))
display(seven_days_df)

if insufficient_privileges:
    print("Insufficient privileges for the following tables:")
    for tbl in insufficient_privileges:
        print(tbl)

if abac_protected_tables:
    print("ABAC-protected or DBR version too low for the following tables:")
    for tbl in abac_protected_tables:
        print(tbl)

# COMMAND ----------

# total counts by each table

# pass in parameters
flow_id = dbutils.widgets.get("flow_id") 
flow_name = dbutils.widgets.get("flow_name")
run_id = dbutils.widgets.get("run_id")
task_name = dbutils.widgets.get("task_name")
event_id = dbutils.widgets.get("event_id")
event_name = dbutils.widgets.get("event_name")

# Joining DataFrames & dropping the duplicate columns from the first DataFrame
df_tbl_count = days_since_df.join(seven_days_df, ['table_name', 'source_schema', '_md_part', 'pd_env'], how='left')

# Add columns to ensure to match the number of columns defined in the schema
df_count = df_tbl_count.withColumn('latest_load_count', lit(None)) \
                     .withColumn('seven_day_count_by_date', lit(None)) \
                     .withColumn('load_dates', lit(None)) \
                     .withColumn('flow_id', lit(flow_id)) \
                     .withColumn('flow_name', lit(flow_name))\
                     .withColumn('event_id', lit(None)) \
                     .withColumn('event_name', lit(None)) \
                     .withColumn('run_id', lit(run_id)) \
                     .withColumn('task_name', lit(task_name))
# Display the DataFrame
display(df_count)

# COMMAND ----------

# MAGIC %md
# MAGIC #####Insert Schema metrics into TABLE cur_table_data_avail_log (PART 1)

# COMMAND ----------

from pyspark.sql.functions import to_timestamp

#Generate days_since_last_loaded log table

# Cast latest_load_date to TimestampType
df_count = df_count.withColumn("latest_load_date", to_timestamp("latest_load_date"))

# Define the final schema for the DataFrame
new_order_schema= ["pd_env",
"days_since_last_load",
"latest_load_date",
"table_name",
"source_schema",
"latest_load_count",
"total_records",
"seven_day_load_count",
"seven_day_count_by_date",
"load_dates",
"flow_id",
"flow_name",
"event_id",
"event_name",
"run_id",
"task_name",
"_md_part"]

df_final_count = df_count.select(new_order_schema)
display(df_final_count)

# COMMAND ----------

# save results to log table - cur_table_data_avail_log

#check if empty dataframe. If not write to log table
if df_final_count.count() == 0:
    print("No data to save to table")
    exit()
else:
    df_final_count.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .option("path", project_path + f"gpc_proj_dqo/") \
        .saveAsTable(catalog + f".gpc_proj_dqo.cur_table_data_avail_log")

# COMMAND ----------

# MAGIC %md
# MAGIC #####Insert Schema metrics into TABLE cur_table_data_avail_log (PART 2)

# COMMAND ----------

# MAGIC %md
# MAGIC #####Counts: Total Records loaded for each Source schema in past 7 days

# COMMAND ----------

# Group the total counts by source_name PART A

# Ensure days_df is defined before using it
# days_df = spark.sql("SELECT * FROM cur_schema_data_avail_log")

# Create a temp view of the days_df
seven_days_df.createOrReplaceTempView("days_df")

query_result = []
for row in seven_days_df.collect():
    query = f"""
                SELECT source_schema, 
                       SUM(seven_day_load_count) AS seven_day_total_records, 
                       ANY_VALUE(_md_part) AS _md_part, 
                       ANY_VALUE(pd_env) AS pd_env
                FROM days_df
                GROUP BY source_schema
                """
    result = spark.sql(query).collect()
    query_result.extend(result)

df_sevenday = spark.createDataFrame(query_result).distinct()
# Display the DataFrame
display(df_sevenday)

# COMMAND ----------

# Group the total counts by source_name PART B

# pass in parameters
flow_id = dbutils.widgets.get("flow_id") 
flow_name = dbutils.widgets.get("flow_name")
run_id = dbutils.widgets.get("run_id")
task_name = dbutils.widgets.get("task_name")
event_id = dbutils.widgets.get("event_id")
event_name = dbutils.widgets.get("event_name")

# first create a temp view of the days_since_df (cur_schema_data_avail_log Table)
days_since_df.createOrReplaceTempView("days_since_df")

query_result = []
for row in days_since_df.collect():
    query = f"""
                SELECT ANY_VALUE(pd_env) AS pd_env,
                        source_schema, 
                       SUM (total_records) AS total_records,
                       ANY_VALUE(_md_part) AS _md_part
                FROM days_since_df
                GROUP BY source_schema
                """
    result = spark.sql(query).collect()
    query_result.extend(result)

df_total = spark.createDataFrame(query_result).distinct()

# Joining DataFrames & dropping the duplicate columns from the first DataFrame
df_schema = df_total.join(df_sevenday, ['source_schema'], how='left').drop(df_total._md_part, df_total.pd_env)

# Add columns to ensure to match the number of columns defined in the schema
df_schema = df_schema.withColumn('seven_day_counts_by_date', lit(None)) \
                     .withColumn('load_dates', lit(None)) \
                     .withColumn('flow_id', lit(flow_id)) \
                     .withColumn('flow_name', lit(flow_name)) \
                     .withColumn('event_id', lit(None)) \
                     .withColumn('event_name', lit(None)) \
                     .withColumn('run_id', lit(run_id)) \
                     .withColumn('task_name', lit(task_name))

display(df_schema)

# COMMAND ----------

#Group the total counts by source_name PART C

# Define the final schema for the DataFrame
new_order_schema= ["pd_env",
"source_schema",
"total_records",
"seven_day_total_records",
"seven_day_counts_by_date",
"load_dates",
"flow_id",
"flow_name",
"event_id",
"event_name",
"run_id",
"task_name",
"_md_part"]

df_final_tbl = df_schema.select(new_order_schema)
display(df_final_tbl)


# COMMAND ----------

# MAGIC %md
# MAGIC #####Insert Schema metrics into TABLE cur_schema_data_avail_log (PART 1)

# COMMAND ----------

#save results to log table

#check if empty dataframe. If not write to log table
if df_final_tbl.count() == 0:
    print("No data to save to table")
    exit()
else:
    df_final_tbl.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .option("path", project_path + f"gpc_proj_dqo/") \
        .saveAsTable(catalog + f".gpc_proj_dqo.cur_schema_data_avail_log")


# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC #####Counts: Break out by date of Records loaded for each Source schema in past 7 days

# COMMAND ----------

from pyspark.sql.functions import col, lit
from pyspark.sql.utils import AnalysisException

env = getEnv()  # Get environment abbreviation
catalog = getCatalog() # Get Catalog for Environment

# Group the total counts by source_name and date for each table in past 7 days (PART A)

query_result = []
insufficient_privileges = []
abac_protected = []
dbr_version_too_low = []

for row in cur_tables_df.collect():
    table_name = f"{catalog}.{row['table_schema']}.{row['table_name']}"
    try:
        # Check if the column exists in the table
        try:
            table_schema = spark.table(table_name).schema
        except AnalysisException as e:
            error_msg = str(e)
            if (
                "ABAC" in error_msg
                or "protected by an ABAC policy" in error_msg
                or "DBR version 16.4 or higher is required" in error_msg
            ):
                abac_protected.append(table_name)
                continue
            elif "Insufficient privileges" in error_msg:
                insufficient_privileges.append(table_name)
                continue
            else:
                raise
        if '_md_loaded_tstp_utc' in [field.name for field in table_schema.fields]:
            query = f"""
                        SELECT 
                        DATE(_md_loaded_tstp_utc) AS load_dates,
                        COUNT(*) AS `7day_counts_by_date`, 
                        '{row['table_schema']}.{row['table_name']}' AS table_name, 
                        '{row['table_schema']}' AS source_schema,
                        date_format(current_timestamp(), 'yyyy-MM') AS _md_part, 
                        current_timestamp() AS log_tstp_utc
                        FROM {catalog}.{row['table_schema']}.{row['table_name']}
                        WHERE _md_loaded_tstp_utc >= current_timestamp() - INTERVAL 8 DAYS
                        GROUP BY DATE(_md_loaded_tstp_utc)
                        ORDER BY DATE(_md_loaded_tstp_utc) DESC
                        """
            result = spark.sql(query).collect()
            query_result.extend(result)
    except AnalysisException as e:
        error_msg = str(e)
        if "Insufficient privileges" in error_msg:
            insufficient_privileges.append(f"{row['table_schema']}.{row['table_name']}")
        elif (
            "ABAC" in error_msg
            or "protected by an ABAC policy" in error_msg
            or "DBR version 16.4 or higher is required" in error_msg
        ):
            abac_protected.append(f"{row['table_schema']}.{row['table_name']}")
        elif "DBR version too low" in error_msg or "unsupported DBR version" in error_msg:
            dbr_version_too_low.append(f"{row['table_schema']}.{row['table_name']}")
        else:
            raise

df_result = spark.createDataFrame(query_result)
# Add environment column
df_result = df_result.withColumn('pd_env', lit(env))
display(df_result)

if insufficient_privileges:
    print("Insufficient privileges for the following tables:")
    for tbl in insufficient_privileges:
        print(tbl)
if abac_protected:
    print("ABAC-protected or DBR version too low for the following tables:")
    for tbl in abac_protected:
        print(tbl)
if dbr_version_too_low:
    print("DBR version too low for the following tables:")
    for tbl in dbr_version_too_low:
        print(tbl)

# COMMAND ----------

# Group the total counts by source_name and date for each schema in past 7 days (PART B)

# pass in parameters
flow_id = dbutils.widgets.get("flow_id") 
flow_name = dbutils.widgets.get("flow_name")
run_id = dbutils.widgets.get("run_id")
task_name = dbutils.widgets.get("task_name")
event_id = dbutils.widgets.get("event_id")
event_name = dbutils.widgets.get("event_name")

# # first create a temp view of the days_df
df_result.createOrReplaceTempView("df_result")

query_result = []
for row in df_result.collect():
    query = f"""
                SELECT load_dates, source_schema, 
                       SUM(7day_counts_by_date) AS seven_day_counts_by_date, 
                       ANY_VALUE(_md_part) AS _md_part, 
                       ANY_VALUE(pd_env) AS pd_env
                FROM df_result
                WHERE load_dates >= current_timestamp() - INTERVAL 8 DAYS
                GROUP BY load_dates, source_schema
                ORDER BY load_dates DESC
                """
    result = spark.sql(query).collect()
    query_result.extend(result)

df_schema2 = spark.createDataFrame(query_result).distinct()

# Add columns to ensure to match the number of columns defined in the schema
df_schema2 = df_schema2.withColumn('total_records', lit(None)) \
                     .withColumn('seven_day_total_records', lit(None)) \
                     .withColumn('flow_id', lit(flow_id)) \
                     .withColumn('flow_name', lit(flow_name)) \
                     .withColumn('event_id', lit(None)) \
                     .withColumn('event_name', lit(None)) \
                     .withColumn('run_id', lit(run_id)) \
                     .withColumn('task_name', lit(task_name))
# Display the DataFrame
display(df_schema2)

# COMMAND ----------

# MAGIC %md
# MAGIC #####Insert Schema metrics into TABLE cur_schema_data_avail_log (PART 2)

# COMMAND ----------

#Group the total counts by source_name PART C 

# Define the final schema for the DataFrame
new_order_schema= ["pd_env",
"source_schema",
"total_records",
"seven_day_total_records",
"seven_day_counts_by_date",
"load_dates",
"flow_id",
"flow_name",
"event_id",
"event_name",
"run_id",
"task_name",
"_md_part"]

df_final_tbl2 = df_schema2.select(new_order_schema)
display(df_final_tbl2)

# COMMAND ----------


#check if empty dataframe. If not write to log table
if df_final_tbl2.count() == 0:
    print("No data to save to table")
    exit()
else:
    df_final_tbl2.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .option("path", project_path + f"gpc_proj_dqo/") \
        .saveAsTable(catalog + f".gpc_proj_dqo.cur_schema_data_avail_log")
