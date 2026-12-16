# Databricks notebook source
# Translated from Talend job infinity_policy_shadow_without_masterpolicy 0.3 (policy_shadow_merge/process/infinity_policy_shadow_without_masterpolicy_0.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'infinity_policy_shadow_without_masterpolicy'
CONTEXT_TYPES = {'TMINUS1': 'String',
 'enddateload': 'String',
 'load_from_date': 'String',
 'target_table_name': 'String',
 'targetdbserver': 'String',
 'targetdbmainschema': 'String',
 'source_table_name': 'String',
 'starttime': 'Date',
 'sourcedbdatabase': 'String',
 'table_name': 'String',
 'last_load_date': 'String',
 'incrementalload': 'Boolean',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'dayscount': 'Integer',
 'targetdblogschema': 'String',
 'context_file_path': 'String',
 'source_system': 'String',
 'sourcedbmainschema': 'String',
 'startdateload': 'String',
 'targetdbdatabase': 'String',
 'toemail': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'last_load_date_main': 'String',
 'partner_code': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'control_table': 'String',
 'config_file_path': 'String',
 'error_logs_table': 'String',
 'incremental_daycount': 'String',
 'incremental_end_datetime': 'String'}
CONTEXT_DEFAULTS = {'TMINUS1': '2024-12-17 23:59:59',
 'enddateload': '',
 'load_from_date': '2020-03-31 00:00:00',
 'target_table_name': 'infinity_member_merged_table',
 'targetdbserver': '172.23.119.186',
 'targetdbmainschema': 'INFINITY',
 'source_table_name': '',
 'starttime': None,
 'sourcedbdatabase': 'postgres',
 'table_name': '',
 'last_load_date': '',
 'incrementalload': None,
 'fromemail': None,
 'fullload': None,
 'dayscount': None,
 'targetdblogschema': 'log_db',
 'context_file_path': '',
 'source_system': 'INFINITY',
 'sourcedbmainschema': 'INFINITY',
 'startdateload': '',
 'targetdbdatabase': 'postgres',
 'toemail': None,
 'source_system2': '',
 'sourcedbmainschema2': '',
 'endtime': None,
 'last_load_date_main': '',
 'partner_code': '',
 'ods_data_load_status_table': 'ods_data_load_status',
 'rejected_records_table': 'rejected_records',
 'control_table': 'control',
 'config_file_path': '',
 'error_logs_table': 'error_logs',
 'incremental_daycount': '',
 'incremental_end_datetime': ''}  # non-secret values from the Talend context file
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
    context.incrementalload = True
    globalMap['tDBOutput_8_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_10_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_10_NB_LINE_INSERTED'] = int('0')
    context.target_table_name = 'infinity_policy_shadow_merged_table'
    context.partner_code = jsplit(context.source_table_name, '_')[0]
    print(jstr(context.partner_code))
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_1 -> tJava_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_3 -> tJava_5

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row2 = by_position(read_sql(f"""
SELECT
  MIN(last_load_date) AS last_load_date
FROM (
  SELECT
    MAX(created_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success' AND `table_name` = '{context.source_table_name}'
  UNION ALL
  SELECT
    MAX(last_load_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success' AND `table_name` = '{context.source_table_name}'
) AS ab /* select '2025-01-25 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row2 = talend_schema(df_row2, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row2.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row2 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_7()  # COMPONENT_OK tJavaRow_1 -> tJava_7

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_4 -> tSendMail_2

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_5 -> tJava_6
        sj_tJava_6()
    if context.incrementalload:  # RunIf tJava_5 -> tJava_8
        sj_tJava_8()
    sj_tJava_9()  # SUBJOB_OK tJava_5 -> tJava_9

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_6 -> tDBInput_3
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_8_NB_LINE_INSERTED')

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_8 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = (globalMap.get('tDBOutput_10_NB_LINE_INSERTED') + globalMap.get('tDBOutput_10_NB_LINE_UPDATED'))

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_2
    sj_tJava_2()  # SUBJOB_OK tJava_9 -> tJava_2

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_10_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row3.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_3
    sj_tJava_12()  # SUBJOB_OK tJava_11 -> tJava_12

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date_main),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row1 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out10 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.pid").alias('pid'),
    F.col("row1.root_pid").alias('root_pid'),
    F.col("row1.father_pid").alias('father_pid'),
    F.col("row1.project").alias('project'),
    F.col("row1.job").alias('job'),
    F.col("row1.context").alias('context'),
    F.col("row1.priority").alias('priority'),
    F.col("row1.type").alias('type'),
    F.col("row1.origin").alias('origin'),
    F.col("row1.message").alias('message'),
    F.col("row1.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.job").alias('job_name'),
    F.col("row1.message").alias('message'),
    F.col("row1.root_pid").alias('root_pid')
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
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_out10.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tJavaRow tJavaRow_4
    row1 = single_row(df_row1)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row1['message']
        job_name = row1['job']
        error_time = row1['moment']
        root_pid = row1['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # COMPONENT_OK tDBClose_1 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tDBInput_9()  # COMPONENT_OK tJava_2 -> tDBInput_9
    sj_tJava_11()  # SUBJOB_OK tJava_2 -> tJava_11

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_9 (infinity_member_merged_table)
    # schema INFINITY resolved at translation time from context.targetdbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  MAX(createddate) AS last_load_date
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.`{context.target_table_name}`
WHERE
  partner_code = '{context.partner_code}'
"""), ['last_load_date'])
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date_main = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date_main = '2020-03-31 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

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
    sj_tDBConnection_3()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_3

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (bank)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  `AuditId` AS auditid,
  `ApplicationNumber` AS applicationnumber,
  'NA' AS masterpolicynumber,
  `PolicyStatus` AS policystatus,
  `Remarks` AS remarks,
  `RiskInceptionDate` AS riskinceptiondate,
  `RiskExpiryDate` AS riskexpirydate,
  `CreatedDate` AS createddate,
  `UpdatedDate` AS updateddate,
  '{context.partner_code}' AS partner_code,
  `REPLICATIONDATETIME` AS replicationdatetime,
  'N' AS deletion_status,
  'Infinity' AS source_application
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.`{context.source_table_name}`
"""), ['auditid', 'applicationnumber', 'masterpolicynumber', 'policystatus', 'remarks', 'riskinceptiondate', 'riskexpirydate', 'createddate', 'updateddate', 'partner_code', 'replicationdatetime', 'deletion_status', 'source_application'])
    df_row7 = talend_schema(df_row7, [('auditid', 'String'), ('applicationnumber', 'String'), ('masterpolicynumber', 'String'), ('policystatus', 'String'), ('remarks', 'String'), ('riskinceptiondate', 'Date'), ('riskexpirydate', 'Date'), ('createddate', 'Date'), ('updateddate', 'Date'), ('partner_code', 'String'), ('replicationdatetime', 'Date'), ('deletion_status', 'String'), ('source_application', 'String')])
    df_row7 = java_trim(df_row7, ['auditid', 'applicationnumber', 'masterpolicynumber', 'policystatus', 'remarks', 'partner_code', 'deletion_status', 'source_application'])  # Talend trims these on read
    # --- tMap tMap_3
    _m = df_row7.alias('row7')
    df_out1 = _m.select(
    F.col("row7.auditid").alias('auditid'),
    F.col("row7.applicationnumber").alias('applicationnumber'),
    F.col("row7.masterpolicynumber").alias('masterpolicynumber'),
    F.col("row7.policystatus").alias('policystatus'),
    F.col("row7.remarks").alias('remarks'),
    F.col("row7.riskinceptiondate").alias('riskinceptiondate'),
    F.col("row7.riskexpirydate").alias('riskexpirydate'),
    F.col("row7.createddate").alias('createddate'),
    F.col("row7.updateddate").alias('updateddate'),
    F.col("row7.partner_code").alias('partner_code'),
    F.col("row7.replicationdatetime").alias('replicationdatetime'),
    F.col("row7.deletion_status").alias('deletion_status'),
    F.col("row7.source_application").alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_out1, ['auditid', 'partner_code'], case_sensitive=False)
    df_row4 = _uniq
    # --- tPostgresqlOutput tDBOutput_8 (infinity_policy_shadow_merged_table)
    _t = f"nivabupa_{env}_infinity_catalog.nivabupa_infinity_raw.infinity_policy_shadow_merged_table"
    create_table_if_not_exists(df_row4.select(F.col("auditid").alias("auditid"), F.col("applicationnumber").alias("applicationnumber"), F.col("masterpolicynumber").alias("masterpolicynumber"), F.col("policystatus").alias("policystatus"), F.col("remarks").alias("remarks"), F.col("riskinceptiondate").alias("riskinceptiondate"), F.col("riskexpirydate").alias("riskexpirydate"), F.col("createddate").alias("createddate"), F.col("updateddate").alias("updateddate"), F.col("partner_code").alias("partner_code"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t)
    _res = write_delta(df_row4.select(F.col("auditid").alias("auditid"), F.col("applicationnumber").alias("applicationnumber"), F.col("masterpolicynumber").alias("masterpolicynumber"), F.col("policystatus").alias("policystatus"), F.col("remarks").alias("remarks"), F.col("riskinceptiondate").alias("riskinceptiondate"), F.col("riskexpirydate").alias("riskexpirydate"), F.col("createddate").alias("createddate"), F.col("updateddate").alias("updateddate"), F.col("partner_code").alias("partner_code"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT', keys=['auditid', 'partner_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (bank)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row11 = by_position(read_sql(f"""
SELECT
  `AuditId` AS auditid,
  `ApplicationNumber` AS applicationnumber,
  'NA' AS masterpolicynumber,
  `PolicyStatus` AS policystatus,
  `Remarks` AS remarks,
  `RiskInceptionDate` AS riskinceptiondate,
  `RiskExpiryDate` AS riskexpirydate,
  `CreatedDate` AS createddate,
  `UpdatedDate` AS updateddate,
  '{context.partner_code}' AS partner_code,
  `REPLICATIONDATETIME` AS replicationdatetime,
  'N' AS deletion_status,
  'Infinity' AS source_application
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.`{context.source_table_name}`
WHERE
  (
    `UpdatedDate` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `CreatedDate` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['auditid', 'applicationnumber', 'masterpolicynumber', 'policystatus', 'remarks', 'riskinceptiondate', 'riskexpirydate', 'createddate', 'updateddate', 'partner_code', 'replicationdatetime', 'deletion_status', 'source_application'])
    df_row11 = talend_schema(df_row11, [('auditid', 'String'), ('applicationnumber', 'String'), ('masterpolicynumber', 'String'), ('policystatus', 'String'), ('remarks', 'String'), ('riskinceptiondate', 'Date'), ('riskexpirydate', 'Date'), ('createddate', 'Date'), ('updateddate', 'Date'), ('partner_code', 'String'), ('replicationdatetime', 'Date'), ('deletion_status', 'String'), ('source_application', 'String')])
    df_row11 = java_trim(df_row11, ['auditid', 'applicationnumber', 'masterpolicynumber', 'policystatus', 'remarks', 'partner_code', 'deletion_status', 'source_application'])  # Talend trims these on read
    # --- tMap tMap_1
    _m = df_row11.alias('row11')
    df_copyOfout1 = _m.select(
    F.col("row11.auditid").alias('auditid'),
    F.col("row11.applicationnumber").alias('applicationnumber'),
    F.col("row11.masterpolicynumber").alias('masterpolicynumber'),
    F.col("row11.policystatus").alias('policystatus'),
    F.col("row11.remarks").alias('remarks'),
    F.col("row11.riskinceptiondate").alias('riskinceptiondate'),
    F.col("row11.riskexpirydate").alias('riskexpirydate'),
    F.col("row11.createddate").alias('createddate'),
    F.col("row11.updateddate").alias('updateddate'),
    F.col("row11.partner_code").alias('partner_code'),
    F.col("row11.replicationdatetime").alias('replicationdatetime'),
    F.col("row11.deletion_status").alias('deletion_status'),
    F.col("row11.source_application").alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tUniqRow tUniqRow_3
    _uniq, _dups = tUniqRow(df_copyOfout1, ['auditid', 'partner_code'], case_sensitive=False)
    df_row12 = _uniq
    # --- tPostgresqlOutput tDBOutput_1 (infinity_policy_shadow_merged_table)
    _t = f"nivabupa_{env}_infinity_catalog.nivabupa_infinity_raw.infinity_policy_shadow_merged_table"
    _res = write_delta(df_row12.select(F.col("auditid").alias("auditid"), F.col("applicationnumber").alias("applicationnumber"), F.col("masterpolicynumber").alias("masterpolicynumber"), F.col("policystatus").alias("policystatus"), F.col("remarks").alias("remarks"), F.col("riskinceptiondate").alias("riskinceptiondate"), F.col("riskexpirydate").alias("riskexpirydate"), F.col("createddate").alias("createddate"), F.col("updateddate").alias("updateddate"), F.col("partner_code").alias("partner_code"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE_OR_INSERT', keys=['auditid', 'partner_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v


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
