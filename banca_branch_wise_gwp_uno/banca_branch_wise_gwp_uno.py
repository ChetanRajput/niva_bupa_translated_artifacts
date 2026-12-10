# Databricks notebook source
# Translated from Talend job banca_branch_wise_gwp_uno 0.1 (banca_branch_wise_gwp_uno/process/banca_branch_wise_gwp_uno_0.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'banca_branch_wise_gwp_uno'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'javaurl': 'String',
 'dbusername': 'String',
 'dbdriver': 'String',
 'dbclass': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'secretkey': 'String',
 'saltkey': 'String',
 'dbserver': 'String',
 'dbport': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'incremental_end_datetime': 'String',
 'error_logs_table': 'String',
 'ods_data_load_status_table': 'String',
 'environment': 'String',
 'control_table': 'String',
 'load_from_date': 'String',
 'target_table_name': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'table_name': 'String',
 'source_system2': 'String',
 'sourcejavaurl': 'String',
 'source_system': 'String',
 'sourcedbserver': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'sourcedbport': 'String',
 'sourcedbusername': 'String',
 'last_load_date': 'String',
 'config_file_path': 'String',
 'targetdbmainschema2': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'toemail': 'Nitu.Kumari4@nivabupa.com',
 'javaurl': None,
 'dbusername': None,
 'dbdriver': None,
 'dbclass': None,
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': None,
 'targetdbserver': '172.23.119.20',
 'targetdbport': '1433',
 'targetdbdatabase': 'PROD_CRM_Spectrum_Sync',
 'targetdbmainschema': 'dbo',
 'targetdblogschema': 'log_db',
 'secretkey': None,
 'saltkey': None,
 'dbserver': None,
 'dbport': None,
 'dbdatabase': None,
 'dbschema': None,
 'dbservicename': None,
 'incremental_end_datetime': None,
 'error_logs_table': 'error_logs',
 'ods_data_load_status_table': 'ods_data_load_status',
 'environment': None,
 'control_table': 'control',
 'load_from_date': '2025-04-01 00:00:00',
 'target_table_name': None,
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'table_name': None,
 'source_system2': None,
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?tcpKeepAlive=true&socketTimeout=0',
 'source_system': 'ODS',
 'sourcedbserver': '172.23.119.186',
 'sourcedbmainschema': 'dwh_sales',
 'sourcedbmainschema2': 'cur_sales',
 'endtime': None,
 'sourcedbport': '5432',
 'sourcedbusername': '@@REDACTED@@',
 'last_load_date': None,
 'config_file_path': '"/home/nivanewbi/banca_branch_wise_gwp.csv',
 'targetdbmainschema2': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_1()  # COMPONENT_OK tPrejob_1 -> tJava_1

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.source_table_name = 'banca_branch_wise_gwp_uno'
    context.target_table_name = 'Banca_Branch_wise_GWP'
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_1 -> tJava_3

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_ods)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # COMPONENT_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_3

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_4()  # SUBJOB_OK tJava_3 -> tJava_4

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row8 = by_position(read_sql(f"""
SELECT
  MIN(last_load_date) AS last_load_date
FROM (
  SELECT
    MAX(created_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
  UNION ALL
  SELECT
    MAX(last_load_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
) AS ab
"""), ['last_load_date'])
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
            context.incrementalload = True
        else:
            context.last_load_date = None
            context.incrementalload = False
        print(jstr(jconcat('last_load_date: ', context.last_load_date)))
        print(jstr(jconcat('Incremental Flag: ', context.incrementalload)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    if True:  # RunIf tJava_5 -> tJava_6
        sj_tJava_6()
    sj_tJava_8()  # SUBJOB_OK tJava_5 -> tJava_8

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_6 -> tDBInput_3
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (banca_branch_wise_gwp_uno)
    # schema dwh_sales resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  *
FROM `nivabupa_{env}_dwh_sales_catalog`.nivabupa_dwh_sales_raw.banca_branch_wise_gwp_uno
"""), ['sub_channel_name', 'e_branch_code', 'GWP_B2B_APR', 'GWP_B2C_APR', 'GWP_B2O_APR', 'GWP_B2B_MAY', 'GWP_B2C_MAY', 'GWP_B2O_MAY', 'GWP_B2B_JUN', 'GWP_B2C_JUN', 'GWP_B2O_JUN', 'GWP_B2B_JUL', 'GWP_B2C_JUL', 'GWP_B2O_JUL', 'GWP_B2B_AUG', 'GWP_B2C_AUG', 'GWP_B2O_AUG', 'GWP_B2B_SEP', 'GWP_B2C_SEP', 'GWP_B2O_SEP', 'GWP_B2B_OCT', 'GWP_B2C_OCT', 'GWP_B2O_OCT', 'GWP_B2B_NOV', 'GWP_B2C_NOV', 'GWP_B2O_NOV', 'GWP_B2B_DEC', 'GWP_B2C_DEC', 'GWP_B2O_DEC', 'GWP_B2B_JAN', 'GWP_B2C_JAN', 'GWP_B2O_JAN', 'GWP_B2B_FEB', 'GWP_B2C_FEB', 'GWP_B2O_FEB', 'GWP_B2B_MAR', 'GWP_B2C_MAR', 'GWP_B2O_MAR'])
    df_row1 = talend_schema(df_row1, [('sub_channel_name', 'String'), ('e_branch_code', 'String'), ('GWP_B2B_APR', 'BigDecimal'), ('GWP_B2C_APR', 'BigDecimal'), ('GWP_B2O_APR', 'BigDecimal'), ('GWP_B2B_MAY', 'BigDecimal'), ('GWP_B2C_MAY', 'BigDecimal'), ('GWP_B2O_MAY', 'BigDecimal'), ('GWP_B2B_JUN', 'BigDecimal'), ('GWP_B2C_JUN', 'BigDecimal'), ('GWP_B2O_JUN', 'BigDecimal'), ('GWP_B2B_JUL', 'BigDecimal'), ('GWP_B2C_JUL', 'BigDecimal'), ('GWP_B2O_JUL', 'BigDecimal'), ('GWP_B2B_AUG', 'BigDecimal'), ('GWP_B2C_AUG', 'BigDecimal'), ('GWP_B2O_AUG', 'BigDecimal'), ('GWP_B2B_SEP', 'BigDecimal'), ('GWP_B2C_SEP', 'BigDecimal'), ('GWP_B2O_SEP', 'BigDecimal'), ('GWP_B2B_OCT', 'BigDecimal'), ('GWP_B2C_OCT', 'BigDecimal'), ('GWP_B2O_OCT', 'BigDecimal'), ('GWP_B2B_NOV', 'BigDecimal'), ('GWP_B2C_NOV', 'BigDecimal'), ('GWP_B2O_NOV', 'BigDecimal'), ('GWP_B2B_DEC', 'BigDecimal'), ('GWP_B2C_DEC', 'BigDecimal'), ('GWP_B2O_DEC', 'BigDecimal'), ('GWP_B2B_JAN', 'BigDecimal'), ('GWP_B2C_JAN', 'BigDecimal'), ('GWP_B2O_JAN', 'BigDecimal'), ('GWP_B2B_FEB', 'BigDecimal'), ('GWP_B2C_FEB', 'BigDecimal'), ('GWP_B2O_FEB', 'BigDecimal'), ('GWP_B2B_MAR', 'BigDecimal'), ('GWP_B2C_MAR', 'BigDecimal'), ('GWP_B2O_MAR', 'BigDecimal')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    F.col("row1.sub_channel_name").alias('SUB_CHANNEL'),
    F.col("row1.e_branch_code").alias('BANCA_BRANCH_CODE'),
    F.col("row1.GWP_B2B_APR").alias('GWP_B2B_APR'),
    F.col("row1.GWP_B2C_APR").alias('GWP_B2C_APR'),
    F.col("row1.GWP_B2O_APR").alias('GWP_B2O_APR'),
    F.col("row1.GWP_B2B_MAY").alias('GWP_B2B_MAY'),
    F.col("row1.GWP_B2C_MAY").alias('GWP_B2C_MAY'),
    F.col("row1.GWP_B2O_MAY").alias('GWP_B2O_MAY'),
    F.col("row1.GWP_B2B_JUN").alias('GWP_B2B_JUN'),
    F.col("row1.GWP_B2C_JUN").alias('GWP_B2C_JUN'),
    F.col("row1.GWP_B2O_JUN").alias('GWP_B2O_JUN'),
    F.col("row1.GWP_B2B_JUL").alias('GWP_B2B_JUL'),
    F.col("row1.GWP_B2C_JUL").alias('GWP_B2C_JUL'),
    F.col("row1.GWP_B2O_JUL").alias('GWP_B2O_JUL'),
    F.col("row1.GWP_B2B_AUG").alias('GWP_B2B_AUG'),
    F.col("row1.GWP_B2C_AUG").alias('GWP_B2C_AUG'),
    F.col("row1.GWP_B2O_AUG").alias('GWP_B2O_AUG'),
    F.col("row1.GWP_B2B_SEP").alias('GWP_B2B_SEP'),
    F.col("row1.GWP_B2C_SEP").alias('GWP_B2C_SEP'),
    F.col("row1.GWP_B2O_SEP").alias('GWP_B2O_SEP'),
    F.col("row1.GWP_B2B_OCT").alias('GWP_B2B_OCT'),
    F.col("row1.GWP_B2C_OCT").alias('GWP_B2C_OCT'),
    F.col("row1.GWP_B2O_OCT").alias('GWP_B2O_OCT'),
    F.col("row1.GWP_B2B_NOV").alias('GWP_B2B_NOV'),
    F.col("row1.GWP_B2C_NOV").alias('GWP_B2C_NOV'),
    F.col("row1.GWP_B2O_NOV").alias('GWP_B2O_NOV'),
    F.col("row1.GWP_B2B_DEC").alias('GWP_B2B_DEC'),
    F.col("row1.GWP_B2C_DEC").alias('GWP_B2C_DEC'),
    F.col("row1.GWP_B2O_DEC").alias('GWP_B2O_DEC'),
    F.col("row1.GWP_B2B_JAN").alias('GWP_B2B_JAN'),
    F.col("row1.GWP_B2C_JAN").alias('GWP_B2C_JAN'),
    F.col("row1.GWP_B2O_JAN").alias('GWP_B2O_JAN'),
    F.col("row1.GWP_B2B_FEB").alias('GWP_B2B_FEB'),
    F.col("row1.GWP_B2C_FEB").alias('GWP_B2C_FEB'),
    F.col("row1.GWP_B2O_FEB").alias('GWP_B2O_FEB'),
    F.col("row1.GWP_B2B_MAR").alias('GWP_B2B_MAR'),
    F.col("row1.GWP_B2C_MAR").alias('GWP_B2C_MAR'),
    F.col("row1.GWP_B2O_MAR").alias('GWP_B2O_MAR'),
    getCurrentDate().alias('Update_Date'),
    F.when(F.coalesce(formatDate('dd-MM', getCurrentDate()) == F.lit('31-03'), F.lit(False)), F.lit('P')).otherwise(F.lit('C')).alias('Year_Flag')
)
    # --- tMSSqlOutput tDBOutput_2
    # @@STUB:N098a418199@@ non_delta_source: tMSSqlOutput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N098a418199: tMSSqlOutput tDBOutput_2, see todo.json")

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_2
    sj_tJava_9()  # SUBJOB_OK tJava_8 -> tJava_9

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_3
    _m = df_row3.alias('row3')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row3.moment").alias('moment'),
    F.col("row3.pid").alias('pid'),
    F.col("row3.root_pid").alias('root_pid'),
    F.col("row3.father_pid").alias('father_pid'),
    F.col("row3.project").alias('project'),
    F.col("row3.job").alias('job'),
    F.col("row3.context").alias('context'),
    F.col("row3.priority").alias('priority'),
    F.col("row3.type").alias('type'),
    F.col("row3.origin").alias('origin'),
    F.col("row3.message").alias('message'),
    F.col("row3.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row3.moment").alias('moment'),
    F.col("row3.job").alias('job_name'),
    F.col("row3.message").alias('message'),
    F.col("row3.root_pid").alias('root_pid')
)
    df_out = _m.select(
    F.lit(jobName).alias('job_name'),
    F.lit(context.target_table_name).alias('table_name'),
    F.lit('failed').alias('status'),
    F.lit(context.starttime).alias('created_date'),
    getCurrentDate().alias('modified_date'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(pid).alias('pid'),
    F.lit(fatherPid).alias('father_pid')
)
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tJavaRow tJavaRow_3
    row3 = single_row(df_row3)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row3['message']
        job_name = row3['job']
        error_time = row3['moment']
        root_pid = row3['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_2
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_3_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (stg_tb_fl)
    # schema dwh_sales resolved at translation time from context.sourcedbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(upd_date) AS last_load_date
FROM `nivabupa_{env}_dwh_sales_catalog`.nivabupa_dwh_sales_raw.`{context.source_table_name}`
"""), ['last_load_date'])
    df_row7 = talend_schema(df_row7, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '2025-04-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_8 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_logdb)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # COMPONENT_OK tDBClose_2 -> tDBClose_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tMSSqlConnection tDBConnection_3
        # @@STUB:N5ff9714f1a@@ non_delta_source: tMSSqlConnection is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("N5ff9714f1a: tMSSqlConnection tDBConnection_3, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_12()  # COMPONENT_ERROR tDBConnection_3 -> tJava_12
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_12 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (logdb)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tMSSqlClose tDBClose_3
    # @@STUB:N267f982c04@@ non_delta_source: tMSSqlClose is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N267f982c04: tMSSqlClose tDBClose_3, see todo.json")

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (banca_branch_wise_gwp_uno)
    # schema dwh_sales resolved at translation time from context.sourcedbmainschema
    df_row2 = by_position(read_sql(f"""
SELECT
  sub_channel_name,
  e_branch_code,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Apr'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Apr, /* GWP for April */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Apr'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Apr,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Apr'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Apr,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'May'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_May, /* GWP for May */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'May'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_May,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'May'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_May,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Jun'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Jun, /* GWP for June */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Jun'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Jun,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Jun'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Jun,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Jul'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Jul, /* GWP for July */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Jul'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Jul,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Jul'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Jul,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Aug'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Aug, /* GWP for August */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Aug'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Aug,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Aug'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Aug,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Sep'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Sep, /* GWP for September */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Sep'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Sep,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Sep'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Sep,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Oct'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Oct, /* GWP for October */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Oct'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Oct,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Oct'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Oct,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Nov'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Nov, /* GWP for November */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Nov'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Nov,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Nov'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Nov,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Dec'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Dec, /* GWP for December */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Dec'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Dec,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Dec'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Dec,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Jan'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Jan, /* GWP for January */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Jan'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Jan,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Jan'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Jan,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Feb'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Feb, /* GWP for February */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Feb'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Feb,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Feb'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Feb,
  SUM(
    CASE
      WHEN business_model = 'B2B' AND LEFT(transaction_reporting_month, 3) = 'Mar'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2B_Mar, /* GWP for March */
  SUM(
    CASE
      WHEN business_model = 'B2C' AND LEFT(transaction_reporting_month, 3) = 'Mar'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2C_Mar,
  SUM(
    CASE
      WHEN business_model = 'B2O' AND LEFT(transaction_reporting_month, 3) = 'Mar'
      THEN CAST(net_premium AS DECIMAL)
      ELSE 0.00
    END
  ) AS GWP_B2O_Mar
FROM `nivabupa_{env}_dwh_sales_catalog`.nivabupa_dwh_sales_raw.banca_branch_wise_gwp
GROUP BY
  sub_channel_name,
  e_branch_code
"""), ['sub_channel_name', 'e_branch_code', 'GWP_B2B_APR', 'GWP_B2C_APR', 'GWP_B2O_APR', 'GWP_B2B_MAY', 'GWP_B2C_MAY', 'GWP_B2O_MAY', 'GWP_B2B_JUN', 'GWP_B2C_JUN', 'GWP_B2O_JUN', 'GWP_B2B_JUL', 'GWP_B2C_JUL', 'GWP_B2O_JUL', 'GWP_B2B_AUG', 'GWP_B2C_AUG', 'GWP_B2O_AUG', 'GWP_B2B_SEP', 'GWP_B2C_SEP', 'GWP_B2O_SEP', 'GWP_B2B_OCT', 'GWP_B2C_OCT', 'GWP_B2O_OCT', 'GWP_B2B_NOV', 'GWP_B2C_NOV', 'GWP_B2O_NOV', 'GWP_B2B_DEC', 'GWP_B2C_DEC', 'GWP_B2O_DEC', 'GWP_B2B_JAN', 'GWP_B2C_JAN', 'GWP_B2O_JAN', 'GWP_B2B_FEB', 'GWP_B2C_FEB', 'GWP_B2O_FEB', 'GWP_B2B_MAR', 'GWP_B2C_MAR', 'GWP_B2O_MAR'])
    df_row2 = talend_schema(df_row2, [('sub_channel_name', 'String'), ('e_branch_code', 'String'), ('GWP_B2B_APR', 'BigDecimal'), ('GWP_B2C_APR', 'BigDecimal'), ('GWP_B2O_APR', 'BigDecimal'), ('GWP_B2B_MAY', 'BigDecimal'), ('GWP_B2C_MAY', 'BigDecimal'), ('GWP_B2O_MAY', 'BigDecimal'), ('GWP_B2B_JUN', 'BigDecimal'), ('GWP_B2C_JUN', 'BigDecimal'), ('GWP_B2O_JUN', 'BigDecimal'), ('GWP_B2B_JUL', 'BigDecimal'), ('GWP_B2C_JUL', 'BigDecimal'), ('GWP_B2O_JUL', 'BigDecimal'), ('GWP_B2B_AUG', 'BigDecimal'), ('GWP_B2C_AUG', 'BigDecimal'), ('GWP_B2O_AUG', 'BigDecimal'), ('GWP_B2B_SEP', 'BigDecimal'), ('GWP_B2C_SEP', 'BigDecimal'), ('GWP_B2O_SEP', 'BigDecimal'), ('GWP_B2B_OCT', 'BigDecimal'), ('GWP_B2C_OCT', 'BigDecimal'), ('GWP_B2O_OCT', 'BigDecimal'), ('GWP_B2B_NOV', 'BigDecimal'), ('GWP_B2C_NOV', 'BigDecimal'), ('GWP_B2O_NOV', 'BigDecimal'), ('GWP_B2B_DEC', 'BigDecimal'), ('GWP_B2C_DEC', 'BigDecimal'), ('GWP_B2O_DEC', 'BigDecimal'), ('GWP_B2B_JAN', 'BigDecimal'), ('GWP_B2C_JAN', 'BigDecimal'), ('GWP_B2O_JAN', 'BigDecimal'), ('GWP_B2B_FEB', 'BigDecimal'), ('GWP_B2C_FEB', 'BigDecimal'), ('GWP_B2O_FEB', 'BigDecimal'), ('GWP_B2B_MAR', 'BigDecimal'), ('GWP_B2C_MAR', 'BigDecimal'), ('GWP_B2O_MAR', 'BigDecimal')])
    # --- tMap tMap_2
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    F.col("row2.sub_channel_name").alias('sub_channel_name'),
    F.col("row2.e_branch_code").alias('e_branch_code'),
    F.col("row2.GWP_B2B_APR").alias('GWP_B2B_APR'),
    F.col("row2.GWP_B2C_APR").alias('GWP_B2C_APR'),
    F.col("row2.GWP_B2O_APR").alias('GWP_B2O_APR'),
    F.col("row2.GWP_B2B_MAY").alias('GWP_B2B_MAY'),
    F.col("row2.GWP_B2C_MAY").alias('GWP_B2C_MAY'),
    F.col("row2.GWP_B2O_MAY").alias('GWP_B2O_MAY'),
    F.col("row2.GWP_B2B_JUN").alias('GWP_B2B_JUN'),
    F.col("row2.GWP_B2C_JUN").alias('GWP_B2C_JUN'),
    F.col("row2.GWP_B2O_JUN").alias('GWP_B2O_JUN'),
    F.col("row2.GWP_B2B_JUL").alias('GWP_B2B_JUL'),
    F.col("row2.GWP_B2C_JUL").alias('GWP_B2C_JUL'),
    F.col("row2.GWP_B2O_JUL").alias('GWP_B2O_JUL'),
    F.col("row2.GWP_B2B_AUG").alias('GWP_B2B_AUG'),
    F.col("row2.GWP_B2C_AUG").alias('GWP_B2C_AUG'),
    F.col("row2.GWP_B2O_AUG").alias('GWP_B2O_AUG'),
    F.col("row2.GWP_B2B_SEP").alias('GWP_B2B_SEP'),
    F.col("row2.GWP_B2C_SEP").alias('GWP_B2C_SEP'),
    F.col("row2.GWP_B2O_SEP").alias('GWP_B2O_SEP'),
    F.col("row2.GWP_B2B_OCT").alias('GWP_B2B_OCT'),
    F.col("row2.GWP_B2C_OCT").alias('GWP_B2C_OCT'),
    F.col("row2.GWP_B2O_OCT").alias('GWP_B2O_OCT'),
    F.col("row2.GWP_B2B_NOV").alias('GWP_B2B_NOV'),
    F.col("row2.GWP_B2C_NOV").alias('GWP_B2C_NOV'),
    F.col("row2.GWP_B2O_NOV").alias('GWP_B2O_NOV'),
    F.col("row2.GWP_B2B_DEC").alias('GWP_B2B_DEC'),
    F.col("row2.GWP_B2C_DEC").alias('GWP_B2C_DEC'),
    F.col("row2.GWP_B2O_DEC").alias('GWP_B2O_DEC'),
    F.col("row2.GWP_B2B_JAN").alias('GWP_B2B_JAN'),
    F.col("row2.GWP_B2C_JAN").alias('GWP_B2C_JAN'),
    F.col("row2.GWP_B2O_JAN").alias('GWP_B2O_JAN'),
    F.col("row2.GWP_B2B_FEB").alias('GWP_B2B_FEB'),
    F.col("row2.GWP_B2C_FEB").alias('GWP_B2C_FEB'),
    F.col("row2.GWP_B2O_FEB").alias('GWP_B2O_FEB'),
    F.col("row2.GWP_B2B_MAR").alias('GWP_B2B_MAR'),
    F.col("row2.GWP_B2C_MAR").alias('GWP_B2C_MAR'),
    F.col("row2.GWP_B2O_MAR").alias('GWP_B2O_MAR'),
    getCurrentDate().alias('upd_date')
)
    # --- tPostgresqlOutput tDBOutput_3 (banca_branch_wise_gwp)
    _t = f"nivabupa_{env}_dwh_sales_catalog.nivabupa_dwh_sales_raw.{context.source_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out2.select(F.col("sub_channel_name").alias("sub_channel_name"), F.col("e_branch_code").alias("e_branch_code"), F.col("GWP_B2B_APR").alias("GWP_B2B_APR"), F.col("GWP_B2C_APR").alias("GWP_B2C_APR"), F.col("GWP_B2O_APR").alias("GWP_B2O_APR"), F.col("GWP_B2B_MAY").alias("GWP_B2B_MAY"), F.col("GWP_B2C_MAY").alias("GWP_B2C_MAY"), F.col("GWP_B2O_MAY").alias("GWP_B2O_MAY"), F.col("GWP_B2B_JUN").alias("GWP_B2B_JUN"), F.col("GWP_B2C_JUN").alias("GWP_B2C_JUN"), F.col("GWP_B2O_JUN").alias("GWP_B2O_JUN"), F.col("GWP_B2B_JUL").alias("GWP_B2B_JUL"), F.col("GWP_B2C_JUL").alias("GWP_B2C_JUL"), F.col("GWP_B2O_JUL").alias("GWP_B2O_JUL"), F.col("GWP_B2B_AUG").alias("GWP_B2B_AUG"), F.col("GWP_B2C_AUG").alias("GWP_B2C_AUG"), F.col("GWP_B2O_AUG").alias("GWP_B2O_AUG"), F.col("GWP_B2B_SEP").alias("GWP_B2B_SEP"), F.col("GWP_B2C_SEP").alias("GWP_B2C_SEP"), F.col("GWP_B2O_SEP").alias("GWP_B2O_SEP"), F.col("GWP_B2B_OCT").alias("GWP_B2B_OCT"), F.col("GWP_B2C_OCT").alias("GWP_B2C_OCT"), F.col("GWP_B2O_OCT").alias("GWP_B2O_OCT"), F.col("GWP_B2B_NOV").alias("GWP_B2B_NOV"), F.col("GWP_B2C_NOV").alias("GWP_B2C_NOV"), F.col("GWP_B2O_NOV").alias("GWP_B2O_NOV"), F.col("GWP_B2B_DEC").alias("GWP_B2B_DEC"), F.col("GWP_B2C_DEC").alias("GWP_B2C_DEC"), F.col("GWP_B2O_DEC").alias("GWP_B2O_DEC"), F.col("GWP_B2B_JAN").alias("GWP_B2B_JAN"), F.col("GWP_B2C_JAN").alias("GWP_B2C_JAN"), F.col("GWP_B2O_JAN").alias("GWP_B2O_JAN"), F.col("GWP_B2B_FEB").alias("GWP_B2B_FEB"), F.col("GWP_B2C_FEB").alias("GWP_B2C_FEB"), F.col("GWP_B2O_FEB").alias("GWP_B2O_FEB"), F.col("GWP_B2B_MAR").alias("GWP_B2B_MAR"), F.col("GWP_B2C_MAR").alias("GWP_B2C_MAR"), F.col("GWP_B2O_MAR").alias("GWP_B2O_MAR"), F.col("upd_date").alias("upd_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tDBInput_3 -> tDBRow_1

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tMSSqlRow tDBRow_1 (truncate)
    # @@STUB:N1042020a2b@@ non_delta_source: tMSSqlRow is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N1042020a2b: tMSSqlRow tDBRow_1, see todo.json")
    sj_tDBInput_2()  # SUBJOB_OK tDBRow_1 -> tDBInput_2


# COMMAND ----------

def main():
    try:
        sj_tPrejob_1()
    except Exception as _exc:
        sj_tLogCatcher_1(_exc)
        raise
    finally:
        sj_tPostjob_1()


run_job(main)
