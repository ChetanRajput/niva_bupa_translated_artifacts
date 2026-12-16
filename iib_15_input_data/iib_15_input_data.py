# Databricks notebook source
# Translated from Talend job iib_15_input_data 0.4 (iib_15_input_data/process/iib_15_input_data_0.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'iib_15_input_data'
CONTEXT_TYPES = {'target_table_name': 'String',
 'targetdbserver': 'String',
 'targetdbmainschema': 'String',
 'source_table_name': 'String',
 'starttime': 'Date',
 'sourcedbdatabase': 'String',
 'table_name': 'String',
 'incrementalload': 'Boolean',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'targetdblogschema': 'String',
 'source_system': 'String',
 'sourcedbserver': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'startdateload': 'String',
 'targetdbdatabase': 'String',
 'toemail': 'String',
 'load_from_date': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'incremental_end_datetime': 'String',
 'last_load_date': 'String',
 'config_file_path': 'String',
 'source_input_table': 'String',
 'sourcedbmainschema3': 'String',
 'source_system2': 'String',
 'sourcedbmainschema4': 'String',
 'delta_table_name': 'String',
 'file_path': 'String',
 'file_name2': 'String',
 'archival_path': 'String',
 'delta_table_phoenix_name1': 'String',
 'delta_table_phoenix_name2': 'String',
 'delta_table_phoenix_name3': 'String',
 'delta_table_name4': 'String',
 'delta_table_phoenix_name5': 'String'}
CONTEXT_DEFAULTS = {'target_table_name': 'iib_15b',
 'targetdbserver': '172.23.119.186',
 'targetdbmainschema': 'cur_aml',
 'source_table_name': '',
 'starttime': None,
 'sourcedbdatabase': 'postgres',
 'table_name': '',
 'incrementalload': None,
 'fromemail': None,
 'fullload': None,
 'targetdblogschema': 'log_db',
 'source_system': 'MAXIMUS',
 'sourcedbserver': '172.23.119.185',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': 'PHOENIX',
 'startdateload': '',
 'targetdbdatabase': 'postgres',
 'toemail': None,
 'load_from_date': '01-01-1900 00:00',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'incremental_end_datetime': '',
 'last_load_date': '',
 'config_file_path': '"/home/nivanewbi/context_iib_15b.csv"',
 'source_input_table': 'iib_input_data',
 'sourcedbmainschema3': 'File_Staging',
 'source_system2': 'PHOENIX',
 'sourcedbmainschema4': 'cur_sales',
 'delta_table_name': 'iib_input_data_delta3_table',
 'file_path': '/Data/IIB/',
 'file_name2': '',
 'archival_path': '/Data/archive_IIB/',
 'delta_table_phoenix_name1': 'bt_plan_benefit_delta_phoenix_table',
 'delta_table_phoenix_name2': 'bt_plan_limit_delta_phoenix_table',
 'delta_table_phoenix_name3': 'bt_plan_delta_phoenix_table',
 'delta_table_name4': 'policy_member_premium_master_doc_no_delta_table',
 'delta_table_phoenix_name5': 'policy_master_delta_plan_id_phoenix'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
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
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = False
    context.source_table_name = 'iib_input_data'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_2 -> tDBInput_1
    sj_tJava_12()  # SUBJOB_OK tJava_2 -> tJava_12

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_1 -> tJava_4
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_4 -> tSendMail_1

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
SELECT
  MAX(created_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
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
    sj_tJava_6()  # COMPONENT_OK tJavaRow_1 -> tJava_6

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_1()  # COMPONENT_OK tSendMail_1 -> tDie_1

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('Due to connection error Job is Failed', 4)

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat('incremental load : ', context.incrementalload)))
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_2

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1
    sj_tJava_10()  # SUBJOB_OK tJava_7 -> tJava_10

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp'), ('sourcesystem', 'string')], [(pid, rootPid, fatherPid, jobName, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(), context.source_system,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate"), F.col("sourcesystem").alias("sourcesystem")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_3
    _m = df_row3.alias('row3')
    df_copyOfout1 = _m.select(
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
    F.lit(context.source_table_name).alias('table_name'),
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
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate'),
    F.lit(context.source_system).alias('sourcesystem')
)
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate"), F.col("sourcesystem").alias("sourcesystem")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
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
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (log_db)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_5()  # COMPONENT_ERROR tDBConnection_3 -> tJava_5
        raise

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp'), ('sourcesystem', 'string')], [(pid, rootPid, fatherPid, jobName, context.source_table_name, 'running', None, None, context.starttime, None, context.source_system,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate"), F.col("sourcesystem").alias("sourcesystem")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3
    sj_tDBRow_4()  # COMPONENT_OK tJava_10 -> tDBRow_4

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # COMPONENT_OK tPostjob_1 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # SUBJOB_OK tDBClose_3 -> tDBClose_1

def sj_tFileInputExcel_2():
    """Talend subjob starting at tFileInputExcel_2."""
    globalMap["__current_component"] = 'tFileInputExcel_2'
    # --- tPostgresqlOutput tDBOutput_9 (iib_input_data)
    # tPostgresqlOutput tDBOutput_9 is deactivated in Talend
    # --- tFileInputExcel tFileInputExcel_2
    # tFileInputExcel tFileInputExcel_2 is deactivated in Talend
    pass

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (postgre_stg)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_4 -> tJava_11
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_4 -> tDBConnection_3

def sj_tFileInputExcel_3():
    """Talend subjob starting at tFileInputExcel_3."""
    globalMap["__current_component"] = 'tFileInputExcel_3'
    # --- tPostgresqlOutput tDBOutput_10 (iib_input_data)
    # tPostgresqlOutput tDBOutput_10 is deactivated in Talend
    # --- tFileInputExcel tFileInputExcel_3
    # tFileInputExcel tFileInputExcel_3 is deactivated in Talend
    pass

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_4()  # COMPONENT_OK tJava_11 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_3()  # COMPONENT_OK tSendMail_4 -> tDie_3

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('Due to connection error Job is Failed', 4)

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_1 -> tDBClose_4

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tFileExist_1()  # COMPONENT_OK tJava_12 -> tFileExist_1
    sj_tJava_7()  # SUBJOB_OK tJava_12 -> tJava_7

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2
    # 3 statements, run in order
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    run_sql(f"""
INSERT INTO `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.iib_input_data_hist (
  document_no,
  amount,
  document_type,
  policy_proposal
)
SELECT
  document_no,
  amount,
  document_type,
  policy_proposal
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.iib_input_data
""")
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.delta_table_name}`
""")
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.iib_input_data
""")
    sj_tFileList_1()  # COMPONENT_OK tDBRow_2 -> tFileList_1

def sj_tFileList_1():
    """Talend subjob starting at tFileList_1."""
    globalMap["__current_component"] = 'tFileList_1'
    # @@STUB:Nfd340b0167@@ component: iterate from tFileList
    raise NotImplementedError("Nfd340b0167: tFileList tFileList_1, see todo.json")
    sj_tFileArchive_1()  # COMPONENT_OK tDBOutput_12 -> tFileArchive_1
    sj_tDBRow_3()  # SUBJOB_OK tFileList_1 -> tDBRow_3

def sj_tDBRow_3():
    """Talend subjob starting at tDBRow_3."""
    globalMap["__current_component"] = 'tDBRow_3'
    # --- tPostgresqlRow tDBRow_3
    # 3 statements, run in order
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.iib_input_data
""")
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    run_sql(f"""
INSERT INTO `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.iib_input_data
SELECT
  *
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.delta_table_name}`
""")
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    run_sql(f"""
DELETE FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.iib_input_data
WHERE
  TRIM(document_no) = ''
""")
    sj_tDBInput_5()  # SUBJOB_OK tDBRow_3 -> tDBInput_5

def sj_tFileArchive_1():
    """Talend subjob starting at tFileArchive_1."""
    globalMap["__current_component"] = 'tFileArchive_1'
    # --- tFileArchive tFileArchive_1
    # @@STUB:N6b68a6b98d@@ non_delta_source: tFileArchive is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N6b68a6b98d: tFileArchive tFileArchive_1, see todo.json")
    sj_tFileDelete_1()  # COMPONENT_OK tFileArchive_1 -> tFileDelete_1

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1
    # tPostgresqlRow tDBRow_1 is deactivated in Talend
    pass

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (iib_input_data)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    df_row12 = by_position(read_sql(f"""
SELECT DISTINCT
  document_no
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.iib_input_data AS a
"""), ['document_no'])
    df_row12 = talend_schema(df_row12, [('document_no', 'String')])
    # --- tPostgresqlOutput tDBOutput_14 (iib_input_data)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_name4}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row12.select(F.col("document_no").alias("document_no")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_14_" + _k] = _v

def sj_tDBRow_4():
    """Talend subjob starting at tDBRow_4."""
    globalMap["__current_component"] = 'tDBRow_4'
    # --- tPostgresqlRow tDBRow_4
    # 2 statements, run in order
    # schema File_Staging resolved at translation time from context.sourcedbmainschema3
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.`{context.delta_table_name}`
""")
    run_sql(f"""
/* SET max_parallel_workers = 24; */ /* SET max_parallel_workers_per_gather = 8; */ /* SET work_mem = '2GB'; */ /* truncate table \"{context.targetdblogschema}\".bt_plan_benefit_delta_phoenix_table; */ /* truncate table \"{context.targetdblogschema}\".bt_plan_limit_delta_phoenix_table; */ /* truncate table \"{context.targetdblogschema}\".bt_plan_delta_phoenix_table; */ /* truncate table \"{context.targetdblogschema}\".policy_master_delta_plan_id_phoenix; */ /* truncate table \"{context.targetdblogschema}\".policy_member_premium_master_doc_no_delta_table; */
""")

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('Due to connection error Job is Failed', 4)

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_2()  # COMPONENT_OK tSendMail_2 -> tDie_2

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_5 -> tSendMail_2

def sj_tFileDelete_1():
    """Talend subjob starting at tFileDelete_1."""
    globalMap["__current_component"] = 'tFileDelete_1'
    # --- tFileDelete tFileDelete_1
    # @@STUB:N52cf1853bc@@ non_delta_source: tFileDelete is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N52cf1853bc: tFileDelete tFileDelete_1, see todo.json")

def sj_tFileExist_1():
    """Talend subjob starting at tFileExist_1."""
    globalMap["__current_component"] = 'tFileExist_1'
    # --- tFileExist tFileExist_1
    # @@STUB:Nf7ee6aff7f@@ non_delta_source: tFileExist is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nf7ee6aff7f: tFileExist tFileExist_1, see todo.json")
    if (not globalMap.get('tFileExist_1_EXISTS')):  # RunIf tFileExist_1 -> tJava_3
        sj_tJava_3()
    if globalMap.get('tFileExist_1_EXISTS'):  # RunIf tFileExist_1 -> tDBRow_2
        sj_tDBRow_2()

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = 'Source File Not Available'
    sj_tSendMail_5()  # COMPONENT_OK tJava_3 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_4()  # COMPONENT_OK tSendMail_5 -> tDie_4

def sj_tDie_4():
    """Talend subjob starting at tDie_4."""
    globalMap["__current_component"] = 'tDie_4'
    # --- tDie tDie_4
    tDie('Due to Source File Not Available', 4)


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, ):
        try:
            _sj()
        except Exception as _exc:
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
