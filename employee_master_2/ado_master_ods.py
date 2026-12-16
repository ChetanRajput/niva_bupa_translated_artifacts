# Databricks notebook source
# Translated from Talend job ado_master_ods 0.3 (employee_master_2/process/ado_master_ods_0.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'ado_master_ods'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'ods_target_table_name': 'String',
 'context_file_path': 'String',
 'last_load_date': 'String',
 'saltkey': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'source_system2': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbserver': 'String',
 'toemail': 'String',
 'file_path': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'max_control_number': 'Integer',
 'file_name1': 'String',
 'file_name2': 'String',
 'stg_target_table_name1': 'String',
 'stg_target_table_name2': 'String',
 'last_load_date2': 'String',
 'last_load_date_emp_master': 'String',
 'last_load_date_ado_master': 'String',
 'last_load_date_cont_master': 'String',
 'source_table_name2': 'String',
 'source_table_name3': 'String',
 'last_load_date_emp_master2': 'String',
 'last_load_date_ado_master2': 'String',
 'last_load_date_cont_master2': 'String',
 'ods_target_table_name_hist': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1/1/1900 0:00',
 'source_system': 'Excel',
 'source_table_name': '',
 'table_name': '',
 'ods_target_table_name': 'employee_master',
 'context_file_path': '',
 'last_load_date': '',
 'saltkey': '',
 'dayscount': None,
 'enddateload': '',
 'endtime': None,
 'fromemail': '',
 'fullload': None,
 'incrementalload': None,
 'source_system2': '',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'File_Staging',
 'sourcedbmainschema2': '',
 'startdateload': '',
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'file_path': '/Data/Employee_Incremental_Files/',
 'max_rejection_id': None,
 'rejection_reason': '',
 'rejected_count': None,
 'max_control_number': None,
 'file_name1': '',
 'file_name2': 'ADO Master_03-10-2024.xlsx',
 'stg_target_table_name1': 'employee_master_stg',
 'stg_target_table_name2': 'ado_master_stg',
 'last_load_date2': '',
 'last_load_date_emp_master': '',
 'last_load_date_ado_master': '',
 'last_load_date_cont_master': '',
 'source_table_name2': '',
 'source_table_name3': '',
 'last_load_date_emp_master2': '',
 'last_load_date_ado_master2': '',
 'last_load_date_cont_master2': '',
 'ods_target_table_name_hist': 'employee_master_hist',
 'config_file_path': '',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.secretkey = get_secret(dbutils, 'secretkey', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = False
    context.source_table_name = 'ado_master_stg'
    sj_tDBConnection_3()  # COMPONENT_OK tJava_10 -> tDBConnection_3
    sj_tJava_13()  # SUBJOB_OK tJava_10 -> tJava_13

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_stg)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_12()  # COMPONENT_ERROR tDBConnection_3 -> tJava_12
        raise
    sj_tDBConnection_1()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_1

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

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

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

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
    sj_tJava_7()  # COMPONENT_OK tDBOutput_1 -> tJava_7

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    if context.incrementalload:  # RunIf tJava_2 -> tJava_14
        sj_tJava_14()
    if (not context.incrementalload):  # RunIf tJava_2 -> tJava_3
        sj_tJava_3()
    sj_tJava_11()  # SUBJOB_OK tJava_2 -> tJava_11

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_11()  # COMPONENT_OK tJava_3 -> tDBInput_11
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_3 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_18_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_2
    sj_tJava_8()  # SUBJOB_OK tJava_4 -> tJava_8

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row3.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row4 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row4.alias('row4')
    df_copyOfout1 = _m.select(
    F.col("row4.moment").alias('moment'),
    F.col("row4.pid").alias('pid'),
    F.col("row4.root_pid").alias('root_pid'),
    F.col("row4.father_pid").alias('father_pid'),
    F.col("row4.project").alias('project'),
    F.col("row4.job").alias('job'),
    F.col("row4.context").alias('context'),
    F.col("row4.priority").alias('priority'),
    F.col("row4.type").alias('type'),
    F.col("row4.origin").alias('origin'),
    F.col("row4.message").alias('message'),
    F.col("row4.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row4.moment").alias('moment'),
    F.col("row4.job").alias('job_name'),
    F.col("row4.message").alias('message'),
    F.col("row4.root_pid").alias('root_pid')
)
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tJavaRow tJavaRow_1
    row4 = single_row(df_row4)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row4['message']
        job_name = row4['job']
        error_time = row4['moment']
        root_pid = row4['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_1
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_ods)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_6()  # COMPONENT_ERROR tDBConnection_1 -> tJava_6
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_4

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_6 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_7 -> tDBInput_3

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row12 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
"""), ['max_id'])
    df_row12 = talend_schema(df_row12, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_2 (max_rejection_id)
    _rows_out = []
    for _r in df_row12.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row12 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    print(jstr(jconcat('Finished Job : ', jobName)))
    if context.incrementalload:  # RunIf tJava_8 -> tJava_15
        sj_tJava_15()
    if (not context.incrementalload):  # RunIf tJava_8 -> tJava_5
        sj_tJava_5()

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_19_NB_LINE_INSERTED') + globalMap.get('tDBOutput_20_NB_LINE_INSERTED')) > 0):  # RunIf tJava_5 -> tDBInput_7
        sj_tDBInput_7()

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row17 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN COUNT(rejection_reason) = 0
    THEN NULL
    ELSE ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '')
  END AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row17 = talend_schema(df_row17, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row17.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row17 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        if (context.incrementalload == True):
            context.rejected_count = (((((globalMap.get('tDBOutput_10_NB_LINE_INSERTED') + globalMap.get('tDBOutput_11_NB_LINE_INSERTED')) + globalMap.get('tDBOutput_13_NB_LINE_INSERTED')) + globalMap.get('tDBOutput_14_NB_LINE_INSERTED')) + globalMap.get('tDBOutput_16_NB_LINE_INSERTED')) + globalMap.get('tDBOutput_17_NB_LINE_INSERTED'))
        else:
            context.rejected_count = (globalMap.get('tDBOutput_19_NB_LINE_INSERTED') + globalMap.get('tDBOutput_20_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_7 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_11_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_18_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_9 -> tDBInput_2

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_4()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_4
    sj_tJava_4()  # SUBJOB_OK tJava_11 -> tJava_4

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (ado_master_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  MAX(`insert_date_time`) AS last_load_date2
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ado_master_stg
WHERE
  NOT `Status` IN ('Pending')
"""), ['last_load_date2'])
    df_row8 = talend_schema(df_row8, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
        output_row = {}
        context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_13 -> tDBInput_4
    sj_tJava_1()  # SUBJOB_OK tJava_13 -> tJava_1

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row7 = talend_schema(df_row7, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
            context.incrementalload = True
        else:
            context.last_load_date = None
            context.incrementalload = False
        print(jstr(jconcat('last_load_date: ', context.last_load_date)))
        print(jstr(jconcat('Incremental Flag: ', context.incrementalload)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date_ado_master']))
    sj_tJava_9()  # COMPONENT_OK tJavaRow_5 -> tJava_9

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    sj_tDBInput_6()  # COMPONENT_OK tJava_14 -> tDBInput_6
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_14 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_12_NB_LINE_UPDATED')

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_1 (employee_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT DISTINCT
  `employee_code`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.ods_target_table_name}`
WHERE
  `employee_type` = 'ADO'
"""), ['employee_code'])
    df_row1 = talend_schema(df_row1, [('employee_code', 'String')])
    df_row1 = java_trim(df_row1, ['employee_code'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_6 (ado_master_stg)
    df_row15 = by_position(read_sql(f"""
WITH ado_cte AS (
  SELECT
    `e_code`,
    `Employe_Name`,
    `Status`,
    `DOJ`,
    `LWD`,
    `Designation`,
    `Department`,
    `Email_Id`,
    LTRIM(RTRIM(`AM_ADO`)) AS `AM_ADO`,
    UPPER(
      TRIM(
        REPLACE(REPLACE(REPLACE(REPLACE(`ManagerID`, '  ', '%'), ' ', '%'), ' ', '%'), '%', '')
      )
    ) AS `ManagerID`
  FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ado_master_stg
  WHERE
    NOT `Status` IN ('Pending') AND `insert_date_time` > '{context.last_load_date}'
), em_cte AS (
  SELECT
    `e_code`
  FROM (
    SELECT
      UPPER(TRIM(`Employee_Id`)) AS `e_code`,
      ROW_NUMBER() OVER (PARTITION BY `Employee_Id` ORDER BY `insert_date_time` DESC NULLS FIRST) AS rn
    FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.employee_master_stg
    WHERE
      NOT `Employment_Status` IN ('Pending')
  ) AS t
  WHERE
    rn = 1
), lvl1 AS (
  SELECT
    A.`e_code`,
    A.`Employe_Name`,
    A.`Status`,
    A.`DOJ`,
    A.`LWD`,
    A.`Designation`,
    A.`Department`,
    A.`Email_Id`,
    CASE
      WHEN A.`ManagerID` LIKE 'P%'
      THEN A.`ManagerID`
      WHEN L1.`e_code` IS NOT NULL
      THEN L1.`ManagerID`
      WHEN EM1.`e_code` IS NOT NULL
      THEN EM1.`e_code`
      ELSE NULL
    END AS `level1`,
    CASE
      WHEN A.`ManagerID` LIKE 'P%'
      THEN 1
      WHEN L1.`e_code` IS NOT NULL
      THEN 0
      WHEN EM1.`e_code` IS NOT NULL
      THEN 1
      ELSE 0
    END AS `resolved1`
  FROM ado_cte AS A
  LEFT JOIN ado_cte AS L1
    ON A.`ManagerID` = L1.`e_code`
  LEFT JOIN em_cte AS EM1
    ON A.`ManagerID` = EM1.`e_code` AND L1.`e_code` IS NULL
), lvl2 AS (
  SELECT
    z.*,
    CASE
      WHEN z.`resolved1` = 1
      THEN z.`level1`
      WHEN z.`level1` LIKE 'P%'
      THEN z.`level1`
      WHEN L2.`e_code` IS NOT NULL
      THEN L2.`ManagerID`
      WHEN EM2.`e_code` IS NOT NULL
      THEN EM2.`e_code`
      ELSE NULL
    END AS `level2`,
    CASE
      WHEN z.`resolved1` = 1
      THEN 1
      WHEN z.`level1` LIKE 'P%'
      THEN 1
      WHEN L2.`e_code` IS NOT NULL
      THEN 0
      WHEN EM2.`e_code` IS NOT NULL
      THEN 1
      ELSE 0
    END AS `resolved2`
  FROM lvl1 AS z
  LEFT JOIN ado_cte AS L2
    ON z.`resolved1` = 0 AND z.`level1` = L2.`e_code`
  LEFT JOIN em_cte AS EM2
    ON z.`resolved1` = 0 AND z.`level1` = EM2.`e_code` AND L2.`e_code` IS NULL
), lvl3 AS (
  SELECT
    y.*,
    CASE
      WHEN y.`resolved2` = 1
      THEN y.`level2`
      WHEN y.`level2` LIKE 'P%'
      THEN y.`level2`
      WHEN L3.`e_code` IS NOT NULL
      THEN L3.`ManagerID`
      WHEN EM3.`e_code` IS NOT NULL
      THEN EM3.`e_code`
      ELSE NULL
    END AS `level3`,
    CASE
      WHEN y.`resolved2` = 1
      THEN 1
      WHEN y.`level2` LIKE 'P%'
      THEN 1
      WHEN L3.`e_code` IS NOT NULL
      THEN 0
      WHEN EM3.`e_code` IS NOT NULL
      THEN 1
      ELSE 0
    END AS `resolved3`
  FROM lvl2 AS y
  LEFT JOIN ado_cte AS L3
    ON y.`resolved2` = 0 AND y.`level2` = L3.`e_code`
  LEFT JOIN em_cte AS EM3
    ON y.`resolved2` = 0 AND y.`level2` = EM3.`e_code` AND L3.`e_code` IS NULL
)
SELECT DISTINCT
  x.`e_code`,
  x.`Employe_Name`,
  x.`Status`,
  x.`DOJ`,
  x.`LWD`,
  x.`Designation`,
  x.`Department`,
  x.`Email_Id`,
  CASE
    WHEN x.`resolved3` = 1
    THEN x.`level3`
    WHEN x.`level3` LIKE 'P%'
    THEN x.`level3`
    WHEN L4.`e_code` IS NOT NULL
    THEN L4.`ManagerID`
    WHEN EM4.`e_code` IS NOT NULL
    THEN EM4.`e_code`
    ELSE NULL
  END AS `AM_ADO`
FROM lvl3 AS x
LEFT JOIN ado_cte AS L4
  ON x.`resolved3` = 0 AND x.`level3` = L4.`e_code`
LEFT JOIN em_cte AS EM4
  ON x.`resolved3` = 0 AND x.`level3` = EM4.`e_code` AND L4.`e_code` IS NULL
"""), ['e_code', 'Employe_Name', 'Status', 'DOJ', 'LWD', 'Designation', 'Department', 'Email_Id', 'AM_ADO'])
    df_row15 = talend_schema(df_row15, [('e_code', 'String'), ('Employe_Name', 'String'), ('Status', 'String'), ('DOJ', 'Date'), ('LWD', 'Date'), ('Designation', 'String'), ('Department', 'String'), ('Email_Id', 'String'), ('AM_ADO', 'String')])
    df_row15 = java_trim(df_row15, ['e_code', 'Employe_Name', 'Status', 'Designation', 'Department', 'Email_Id', 'AM_ADO'])  # Talend trims these on read
    globalMap["tDBInput_6_NB_LINE"] = df_row15.count()
    # --- tPostgresqlInput tDBInput_8 (employee_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row16 = by_position(read_sql(f"""
SELECT
  employee_code,
  emp_branch_code,
  i_branch_name,
  logical_unit_code,
  sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.ods_target_table_name}`
"""), ['employee_code', 'emp_branch_code', 'i_branch_name', 'logical_unit_code', 'sub_channel_id'])
    df_row16 = talend_schema(df_row16, [('employee_code', 'String'), ('emp_branch_code', 'String'), ('i_branch_name', 'String'), ('logical_unit_code', 'String'), ('sub_channel_id', 'String')])
    df_row16 = java_trim(df_row16, ['employee_code', 'emp_branch_code', 'i_branch_name', 'logical_unit_code', 'sub_channel_id'])  # Talend trims these on read
    # --- tMap tMap_8
    _m = df_row15.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row15')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(F.col("row15.AM_ADO").isNotNull(), TRIM(F.regexp_replace(F.col("row15.AM_ADO"), 'u00A0', ''))).otherwise(F.lit(None))).eqNullSafe(F.col("row16.employee_code")), 'left')
    _m = _m.withColumn("__var_code_flg", F.when(ISNULL(F.col("row15.e_code")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_name_flg", F.when(ISNULL(F.col("row15.Employe_Name")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_status_flg", F.when(ISNULL(F.col("row15.Status")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_doj_flg", F.when(ISNULL(F.col("row15.DOJ")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_role_flg", F.when(ISNULL(F.col("row15.Designation")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_am_ado_flg", F.when(ISNULL(F.col("row15.AM_ADO")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_doj_date_flg", isDate(F.coalesce(F.date_format(F.col("row15.DOJ"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_lwd_date_flg", F.when(ISNULL(F.col("row15.LWD")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row15.LWD"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_code_msg", F.when((F.col("__var_code_flg") == F.lit(False)), F.lit('e_code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_name_msg", F.when((F.col("__var_name_flg") == F.lit(False)), F.lit('Employee_Name')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_status_msg", F.when((F.col("__var_status_flg") == F.lit(False)), F.lit('Status')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_doj_msg", F.when((F.col("__var_doj_flg") == F.lit(False)), F.lit('DOJ')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_role_msg", F.when((F.col("__var_role_flg") == F.lit(False)), F.lit('Designation')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_am_ado_msg", F.when((F.col("__var_am_ado_flg") == F.lit(False)), F.lit('AM_ADO')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_doj_date_msg", F.when((F.col("__var_doj_date_flg") == F.lit(False)), F.lit('DOJ')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_lwd_date_msg", F.when((F.col("__var_lwd_date_flg") == F.lit(False)), F.lit('LWD')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((((((((F.col("__var_am_ado_flg") == F.lit(True)) & (F.col("__var_code_flg") == F.lit(True))) & (F.col("__var_doj_date_flg") == F.lit(True))) & (F.col("__var_doj_flg") == F.lit(True))) & (F.col("__var_lwd_date_flg") == F.lit(True))) & (F.col("__var_name_flg") == F.lit(True))) & (F.col("__var_role_flg") == F.lit(True))) & (F.col("__var_status_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doj_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_doj_date_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_lwd_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_lwd_date_msg"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_am_ado_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_am_ado_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_code_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_code_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_doj_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_doj_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_name_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_status_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_status_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_role_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_role_msg"), F.lit(' is null')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doj_date_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_doj_date_msg")), F.when((F.col("__var_lwd_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_lwd_date_msg")))), F.when((F.col("__var_am_ado_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_am_ado_msg")))), F.when((F.col("__var_code_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_code_msg")))), F.when((F.col("__var_doj_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_doj_msg")))), F.when((F.col("__var_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_name_msg")))), F.when((F.col("__var_status_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_status_msg")))), F.when((F.col("__var_role_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_role_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_valid_flow2 = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row15.Employe_Name").alias('employe_name'),
    F.col("row15.e_code").alias('employee_code'),
    F.col("row15.LWD").alias('employee_exit_date'),
    F.col("row15.DOJ").alias('employee_joining_date'),
    F.lit(None).alias('employee_resignation_date'),
    F.col("row15.Designation").alias('employee_role'),
    F.col("row15.Status").alias('employee_status'),
    F.when(F.col("row15.AM_ADO").isNotNull(), TRIM(F.regexp_replace(F.col("row15.AM_ADO"), 'u00A0', ''))).otherwise(F.lit(None)).alias('direct_manager_employee_id'),
    F.col("row16.emp_branch_code").alias('emp_branch_code'),
    F.col("row16.i_branch_name").alias('i_branch_name'),
    F.col("row16.logical_unit_code").alias('logical_unit_code'),
    F.lit(None).alias('logical_unit_name'),
    F.col("row16.sub_channel_id").alias('sub_channel_id'),
    F.lit('ADO').alias('employee_type'),
    F.lit(None).alias('entity_id'),
    getCurrentDate().alias('insert_dt'),
    F.lit(None).alias('emp_h_level'),
    getCurrentDate().alias('update_dt'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row15.Department").alias('Department'),
    F.col("row15.Email_Id").alias('Email_Id')
)
    df_invalid_reject2 = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row15.e_code").alias('e_code'),
    F.col("row15.DOJ").alias('DOJ'),
    F.col("row15.LWD").alias('LWD'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_mandatory_reject2 = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("row15.e_code").alias('e_code'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tMap tMap_2
    _m = df_valid_flow2.alias('valid_flow2')
    _lk = df_row1.alias('row1')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("valid_flow2.employee_code")).eqNullSafe(F.col("row1.employee_code")), 'left')
    df_update_ = _m.filter(F.col("row1.employee_code").isNotNull()).select(
    F.col("valid_flow2.employe_name").alias('employe_name'),
    F.col("valid_flow2.employee_code").alias('employee_code'),
    F.col("valid_flow2.employee_exit_date").alias('employee_exit_date'),
    F.col("valid_flow2.employee_joining_date").alias('employee_joining_date'),
    F.col("valid_flow2.employee_resignation_date").alias('employee_resignation_date'),
    F.col("valid_flow2.employee_role").alias('employee_role'),
    F.col("valid_flow2.employee_status").alias('employee_status'),
    F.col("valid_flow2.direct_manager_employee_id").alias('direct_manager_employee_id'),
    F.col("valid_flow2.emp_branch_code").alias('emp_branch_code'),
    F.col("valid_flow2.i_branch_name").alias('i_branch_name'),
    F.col("valid_flow2.logical_unit_code").alias('logical_unit_code'),
    F.col("valid_flow2.logical_unit_name").alias('logical_unit_name'),
    F.col("valid_flow2.sub_channel_id").alias('sub_channel_id'),
    F.col("valid_flow2.employee_type").alias('employee_type'),
    F.col("valid_flow2.entity_id").alias('entity_id'),
    F.col("valid_flow2.emp_h_level").alias('emp_h_level'),
    F.col("valid_flow2.update_dt").alias('update_dt'),
    F.col("valid_flow2.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("valid_flow2.Department").alias('current_department'),
    F.col("valid_flow2.Email_Id").alias('email_id')
)
    df_insert_ = _m.filter(F.col("row1.employee_code").isNull()).select(
    F.col("valid_flow2.employe_name").alias('employe_name'),
    F.col("valid_flow2.employee_code").alias('employee_code'),
    F.col("valid_flow2.employee_exit_date").alias('employee_exit_date'),
    F.col("valid_flow2.employee_joining_date").alias('employee_joining_date'),
    F.col("valid_flow2.employee_resignation_date").alias('employee_resignation_date'),
    F.col("valid_flow2.employee_role").alias('employee_role'),
    F.col("valid_flow2.employee_status").alias('employee_status'),
    F.col("valid_flow2.direct_manager_employee_id").alias('direct_manager_employee_id'),
    F.col("valid_flow2.emp_branch_code").alias('emp_branch_code'),
    F.col("valid_flow2.i_branch_name").alias('i_branch_name'),
    F.col("valid_flow2.logical_unit_code").alias('logical_unit_code'),
    F.col("valid_flow2.logical_unit_name").alias('logical_unit_name'),
    F.col("valid_flow2.sub_channel_id").alias('sub_channel_id'),
    F.col("valid_flow2.employee_type").alias('employee_type'),
    F.col("valid_flow2.entity_id").alias('entity_id'),
    F.col("valid_flow2.insert_dt").alias('insert_dt'),
    F.col("valid_flow2.emp_h_level").alias('emp_h_level'),
    F.col("valid_flow2.update_dt").alias('update_dt'),
    F.col("valid_flow2.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("valid_flow2.Department").alias('current_department'),
    F.col("valid_flow2.Email_Id").alias('email_id')
)
    # --- tPostgresqlOutput tDBOutput_12 (employee_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.ods_target_table_name}"
    _res = write_delta(df_update_.select(F.col("employe_name").alias("employe_name"), F.col("employee_code").alias("employee_code"), F.col("employee_exit_date").alias("employee_exit_date"), F.col("employee_joining_date").alias("employee_joining_date"), F.col("employee_resignation_date").alias("employee_resignation_date"), F.col("employee_role").alias("employee_role"), F.col("employee_status").alias("employee_status"), F.col("direct_manager_employee_id").alias("direct_manager_employee_id"), F.col("emp_branch_code").alias("emp_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("logical_unit_name").alias("logical_unit_name"), F.col("sub_channel_id").alias("sub_channel_id"), F.col("employee_type").alias("employee_type"), F.col("entity_id").alias("entity_id"), F.col("emp_h_level").alias("emp_h_level"), F.col("update_dt").alias("update_dt"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("current_department").alias("current_department"), F.col("email_id").alias("email_id")), _t, 'UPDATE', keys=['employee_code', 'employee_type'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_7
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row21 = write_json_field(df_invalid_reject2, 'root', root_tag='rootTag', remove_root=True, elements=[('e_code', 'e_code', True), ('DOJ', 'DOJ', False), ('LWD', 'LWD', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_11
    _m = df_row21.alias('row21')
    df_out4 = _m.select(
    F.col("row21.rejection_id").alias('rejection_id'),
    F.lit('ado_master_stg').alias('source_table'),
    F.col("row21.source_field").alias('source_field'),
    F.col("row21.root").alias('rejected_record'),
    F.col("row21.rejection_reason").alias('rejection_reason'),
    F.lit('employee_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_13 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out4.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_13_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_5
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row20 = write_json_field(df_mandatory_reject2, 'root', root_tag='rootTag', remove_root=True, elements=[('e_code', 'e_code', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_10
    _m = df_row20.alias('row20')
    df_out6 = _m.select(
    F.col("row20.rejection_id").alias('rejection_id'),
    F.lit('ado_master_stg').alias('source_table'),
    F.col("row20.source_field").alias('source_field'),
    F.col("row20.root").alias('rejected_record'),
    F.col("row20.rejection_reason").alias('rejection_reason'),
    F.lit('employee_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_14 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out6.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_14_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_2 (employee_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.ods_target_table_name}"
    _res = write_delta(df_insert_.select(F.col("employe_name").alias("employe_name"), F.col("employee_code").alias("employee_code"), F.col("employee_exit_date").alias("employee_exit_date"), F.col("employee_joining_date").alias("employee_joining_date"), F.col("employee_resignation_date").alias("employee_resignation_date"), F.col("employee_role").alias("employee_role"), F.col("employee_status").alias("employee_status"), F.col("direct_manager_employee_id").alias("direct_manager_employee_id"), F.col("emp_branch_code").alias("emp_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("logical_unit_name").alias("logical_unit_name"), F.col("sub_channel_id").alias("sub_channel_id"), F.col("employee_type").alias("employee_type"), F.col("entity_id").alias("entity_id"), F.col("insert_dt").alias("insert_dt"), F.col("emp_h_level").alias("emp_h_level"), F.col("update_dt").alias("update_dt"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("current_department").alias("current_department"), F.col("email_id").alias("email_id")), _t, 'INSERT', keys=['employee_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_11 (ado_master_stg)
    # schema File_Staging resolved at translation time from context.sourcedbmainschema
    df_row22 = by_position(read_sql(f"""
SELECT
  `e_code`,
  `Employe_Name`,
  `Status`,
  `DOJ`,
  `LWD`,
  `Designation`,
  `AM_ADO`
FROM `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ado_master_stg
/* where \"control_number\" in (select max(control_number) from \"{context.sourcedbmainschema}\".\"ado_master_stg\") */
WHERE
  `control_number` = 1 AND NOT `Status` IN ('Pending')
"""), ['e_code', 'Employe_Name', 'Status', 'DOJ', 'LWD', 'Designation', 'AM_ADO'])
    df_row22 = talend_schema(df_row22, [('e_code', 'String'), ('Employe_Name', 'String'), ('Status', 'String'), ('DOJ', 'Date'), ('LWD', 'Date'), ('Designation', 'String'), ('AM_ADO', 'String')])
    globalMap["tDBInput_11_NB_LINE"] = df_row22.count()
    # --- tPostgresqlInput tDBInput_12 (employee_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row23 = by_position(read_sql(f"""
SELECT
  employee_code,
  emp_branch_code,
  i_branch_name,
  logical_unit_code,
  sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'emp_branch_code', 'i_branch_name', 'logical_unit_code', 'sub_channel_id'])
    df_row23 = talend_schema(df_row23, [('employee_code', 'String'), ('emp_branch_code', 'String'), ('i_branch_name', 'String'), ('logical_unit_code', 'String'), ('sub_channel_id', 'String')])
    df_row23 = java_trim(df_row23, ['employee_code', 'emp_branch_code', 'i_branch_name', 'logical_unit_code', 'sub_channel_id'])  # Talend trims these on read
    # --- tMap tMap_14
    _m = df_row22.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row22')
    _lk = df_row23.alias('row23')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row22.AM_ADO")).eqNullSafe(F.col("row23.employee_code")), 'left')
    _m = _m.withColumn("__var_code_flg", F.when(ISNULL(F.col("row22.e_code")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_name_flg", F.when(ISNULL(F.col("row22.Employe_Name")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_status_flg", F.when(ISNULL(F.col("row22.Status")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_doj_flg", F.when(ISNULL(F.col("row22.DOJ")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_role_flg", F.when(ISNULL(F.col("row22.Designation")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_am_ado_flg", F.when(ISNULL(F.col("row22.AM_ADO")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_doj_date_flg", isDate(F.coalesce(F.date_format(F.col("row22.DOJ"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_lwd_date_flg", F.when(ISNULL(F.col("row22.LWD")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row22.LWD"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_code_msg", F.when((F.col("__var_code_flg") == F.lit(False)), F.lit('e_code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_name_msg", F.when((F.col("__var_name_flg") == F.lit(False)), F.lit('Employee_Name')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_status_msg", F.when((F.col("__var_status_flg") == F.lit(False)), F.lit('Status')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_doj_msg", F.when((F.col("__var_doj_flg") == F.lit(False)), F.lit('DOJ')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_role_msg", F.when((F.col("__var_role_flg") == F.lit(False)), F.lit('Designation')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_am_ado_msg", F.when((F.col("__var_am_ado_flg") == F.lit(False)), F.lit('AM_ADO')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_doj_date_msg", F.when((F.col("__var_doj_date_flg") == F.lit(False)), F.lit('DOJ')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_lwd_date_msg", F.when((F.col("__var_lwd_date_flg") == F.lit(False)), F.lit('LWD')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((((((((F.col("__var_am_ado_flg") == F.lit(True)) & (F.col("__var_code_flg") == F.lit(True))) & (F.col("__var_doj_date_flg") == F.lit(True))) & (F.col("__var_doj_flg") == F.lit(True))) & (F.col("__var_lwd_date_flg") == F.lit(True))) & (F.col("__var_name_flg") == F.lit(True))) & (F.col("__var_role_flg") == F.lit(True))) & (F.col("__var_status_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doj_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_doj_date_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_lwd_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_lwd_date_msg"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_am_ado_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_am_ado_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_code_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_code_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_doj_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_doj_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_name_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_status_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_status_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_role_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_role_msg"), F.lit(' is null')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doj_date_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_doj_date_msg")), F.when((F.col("__var_lwd_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_lwd_date_msg")))), F.when((F.col("__var_am_ado_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_am_ado_msg")))), F.when((F.col("__var_code_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_code_msg")))), F.when((F.col("__var_doj_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_doj_msg")))), F.when((F.col("__var_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_name_msg")))), F.when((F.col("__var_status_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_status_msg")))), F.when((F.col("__var_role_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_role_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_copyOfvalid_flow2 = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row22.Employe_Name").alias('employe_name'),
    F.col("row22.e_code").alias('employee_code'),
    F.col("row22.LWD").alias('employee_exit_date'),
    F.col("row22.DOJ").alias('employee_joining_date'),
    F.lit(None).alias('employee_resignation_date'),
    F.col("row22.Designation").alias('employee_role'),
    F.col("row22.Status").alias('employee_status'),
    F.col("row22.AM_ADO").alias('direct_manager_employee_id'),
    F.col("row23.emp_branch_code").alias('emp_branch_code'),
    F.col("row23.i_branch_name").alias('i_branch_name'),
    F.col("row23.logical_unit_code").alias('logical_unit_code'),
    F.lit(None).alias('logical_unit_name'),
    F.col("row23.sub_channel_id").alias('sub_channel_id'),
    F.lit('ADO').alias('employee_type'),
    F.lit(None).alias('entity_id'),
    getCurrentDate().alias('insert_dt'),
    F.lit(None).alias('emp_h_level'),
    getCurrentDate().alias('update_dt'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    df_copyOfinvalid_reject2 = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row22.e_code").alias('e_code'),
    F.col("row22.DOJ").alias('DOJ'),
    F.col("row22.LWD").alias('LWD'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_copyOfmandatory_reject2 = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("row22.e_code").alias('e_code'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tPostgresqlOutput tDBOutput_18 (employee_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.ods_target_table_name}"
    _res = write_delta(df_copyOfvalid_flow2.select(F.col("employe_name").alias("employe_name"), F.col("employee_code").alias("employee_code"), F.col("employee_exit_date").alias("employee_exit_date"), F.col("employee_joining_date").alias("employee_joining_date"), F.col("employee_resignation_date").alias("employee_resignation_date"), F.col("employee_role").alias("employee_role"), F.col("employee_status").alias("employee_status"), F.col("direct_manager_employee_id").alias("direct_manager_employee_id"), F.col("emp_branch_code").alias("emp_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("logical_unit_name").alias("logical_unit_name"), F.col("sub_channel_id").alias("sub_channel_id"), F.col("employee_type").alias("employee_type"), F.col("entity_id").alias("entity_id"), F.col("insert_dt").alias("insert_dt"), F.col("emp_h_level").alias("emp_h_level"), F.col("update_dt").alias("update_dt"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT', keys=['employee_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_18_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_9
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row24 = write_json_field(df_copyOfinvalid_reject2, 'root', root_tag='rootTag', remove_root=True, elements=[('e_code', 'e_code', True), ('DOJ', 'DOJ', False), ('LWD', 'LWD', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_15
    _m = df_row24.alias('row24')
    df_copyOfout4 = _m.select(
    F.col("row24.rejection_id").alias('rejection_id'),
    F.lit('ado_master_stg').alias('source_table'),
    F.col("row24.source_field").alias('source_field'),
    F.col("row24.root").alias('rejected_record'),
    F.col("row24.rejection_reason").alias('rejection_reason'),
    F.lit('employee_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_19 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout4.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_19_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_10
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row25 = write_json_field(df_copyOfmandatory_reject2, 'root', root_tag='rootTag', remove_root=True, elements=[('e_code', 'e_code', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_16
    _m = df_row25.alias('row25')
    df_copyOfout6 = _m.select(
    F.col("row25.rejection_id").alias('rejection_id'),
    F.lit('ado_master_stg').alias('source_table'),
    F.col("row25.source_field").alias('source_field'),
    F.col("row25.root").alias('rejected_record'),
    F.col("row25.rejection_reason").alias('rejection_reason'),
    F.lit('employee_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_20 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout6.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_20_" + _k] = _v

def sj_tDBInput_15():
    """Talend subjob starting at tDBInput_15."""
    globalMap["__current_component"] = 'tDBInput_15'
    # --- tPostgresqlInput tDBInput_15 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row30 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN COUNT(rejection_reason) = 0
    THEN NULL
    ELSE ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '')
  END AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row30 = talend_schema(df_row30, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row30.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row30 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        if (context.incrementalload == True):
            context.rejected_count = (globalMap.get('tDBOutput_13_NB_LINE_INSERTED') + globalMap.get('tDBOutput_14_NB_LINE_INSERTED'))
        else:
            context.rejected_count = (((((globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_7_NB_LINE_INSERTED')) + globalMap.get('tDBOutput_19_NB_LINE_INSERTED')) + globalMap.get('tDBOutput_20_NB_LINE_INSERTED')) + globalMap.get('tDBOutput_22_NB_LINE_INSERTED')) + globalMap.get('tDBOutput_23_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_15 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_6_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), (globalMap.get('tDBOutput_2_NB_LINE_INSERTED') + globalMap.get('tDBOutput_12_NB_LINE_UPDATED'))), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_13_NB_LINE_INSERTED') + globalMap.get('tDBOutput_14_NB_LINE_INSERTED')) > 0):  # RunIf tJava_15 -> tDBInput_15
        sj_tDBInput_15()

def sj_tFixedFlowInput_4():
    """Talend subjob starting at tFixedFlowInput_4."""
    globalMap["__current_component"] = 'tFixedFlowInput_4'
    # --- tFixedFlowInput tFixedFlowInput_4
    df_row32 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_25 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row32.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_25_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_4 -> tDBRow_1

def sj_tDBOutput_28():
    """Talend subjob starting at tDBOutput_28."""
    globalMap["__current_component"] = 'tDBOutput_28'
    # --- tPostgresqlOutput tDBOutput_28 (employee_master_hist)
    # tPostgresqlOutput tDBOutput_28 is deactivated in Talend
    pass

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (employee_master_hist)
    run_sql(f"""
INSERT INTO `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master_hist (
  employe_name,
  employee_code,
  employee_exit_date,
  employee_joining_date,
  employee_resignation_date,
  employee_role,
  employee_status,
  direct_manager_employee_id,
  emp_branch_code,
  i_branch_name,
  logical_unit_code,
  logical_unit_name,
  sub_channel_id,
  employee_type,
  entity_id,
  insert_dt,
  emp_h_level,
  update_dt,
  last_updated_date_and_time
)
SELECT
  employe_name,
  employee_code,
  employee_exit_date,
  employee_joining_date,
  employee_resignation_date,
  employee_role,
  employee_status,
  direct_manager_employee_id,
  emp_branch_code,
  i_branch_name,
  logical_unit_code,
  logical_unit_name,
  sub_channel_id,
  employee_type,
  entity_id,
  insert_dt,
  emp_h_level,
  update_dt,
  last_updated_date_and_time
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
WHERE
  last_updated_date_and_time > '{context.last_load_date}' AND employee_type = 'ADO'
""")

def sj_tDBInput_18():
    """Talend subjob starting at tDBInput_18."""
    globalMap["__current_component"] = 'tDBInput_18'
    # --- tPostgresqlInput tDBInput_18 (employee_master)
    # tPostgresqlInput tDBInput_18 is deactivated in Talend
    pass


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
