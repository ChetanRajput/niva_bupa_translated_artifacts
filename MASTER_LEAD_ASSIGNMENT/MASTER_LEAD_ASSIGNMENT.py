# Databricks notebook source
# Translated from Talend job MASTER_LEAD_ASSIGNMENT 1.2 (MASTER_LEAD_ASSIGNMENT/process/MASTER_LEAD_ASSIGNMENT_1.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'MASTER_LEAD_ASSIGNMENT'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'last_load_date': 'String',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbserver': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbserver': 'String',
 'toemail': 'String',
 'max_rejection_id': 'Integer',
 'rejected_count': 'Integer',
 'rejection_reason': 'String',
 'config_file_path': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'control_table': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': '',
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'last_load_date': '',
 'load_from_date': '01-01-1900 00:00',
 'source_system': 'godseye',
 'source_table_name': '',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'godseye',
 'sourcedbserver': '172.23.119.185',
 'startdateload': '',
 'starttime': None,
 'table_name': '',
 'target_table_name': 'lead_assignment',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_presales',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': '',
 'config_file_path': '"/home/nivanewbi/context_lead_assignment_master.csv"',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'control_table': 'control_prod'}  # non-secret values from the Talend context file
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
    sj_tJava_8()  # COMPONENT_OK tPrejob_1 -> tJava_8

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_1 -> tDBInput_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_2 -> tDBInput_4
    sj_tJava_3()  # SUBJOB_OK tJava_2 -> tJava_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_3 -> tJava_9
        sj_tJava_9()
    if context.incrementalload:  # RunIf tJava_3 -> tJava_10
        sj_tJava_10()
    sj_tJava_7()  # SUBJOB_OK tJava_3 -> tJava_7

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_4 -> tDBInput_2
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_2
    sj_tJava_6()  # SUBJOB_OK tJava_5 -> tJava_6

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    print(jstr(jconcat('Finished Job : ', jobName)))
    if context.incrementalload:  # RunIf tJava_6 -> tJava_13
        sj_tJava_13()
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_12
        sj_tJava_12()

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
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
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_1
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tJavaRow tJavaRow_1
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
    # --- tSendMail tSendMail_1
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1
    sj_tJava_4()  # SUBJOB_OK tJava_7 -> tJava_4

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = False
    context.source_table_name = 'agent_lead_mapping'
    sj_tDBConnection_1()  # COMPONENT_OK tJava_8 -> tDBConnection_1
    sj_tJava_1()  # SUBJOB_OK tJava_8 -> tJava_1

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_5()  # COMPONENT_OK tJava_9 -> tDBInput_5
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_2

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_6()  # COMPONENT_OK tJava_10 -> tDBInput_6
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_10 -> tSetGlobalVar_1

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  job_name = '{jobName}' AND table_name = '{context.source_table_name}' AND status = 'success'
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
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
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_16()  # COMPONENT_OK tJavaRow_2 -> tJava_16

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = (globalMap.get('tDBOutput_10_NB_LINE_UPDATED') + globalMap.get('tDBOutput_10_NB_LINE_INSERTED'))
    globalMap['record_count_updated'] = 0

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_1 -> tJava_11
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_11 -> tSendMail_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (lead_Assignment_master_stg)
    # schema cur_presales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`last_update_datetime_src`) AS last_load_date
FROM `nivabupa_{env}_presales_catalog`.nivabupa_presales_curated.`{context.target_table_name}`
"""), ['last_load_date'])
    df_row7 = talend_schema(df_row7, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        print(jstr(jconcat('last_load_date: ', context.last_load_date)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_8_NB_LINE_INSERTED') + globalMap.get('tDBOutput_9_NB_LINE_INSERTED')) > 0):  # RunIf tJava_12 -> tDBInput_3
        sj_tDBInput_3()

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (log_db)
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
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row17 = talend_schema(df_row17, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row17.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row17 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = (globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_9_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_3 -> tSendMail_4

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_11_NB_LINE_INSERTED') + globalMap.get('tDBOutput_12_NB_LINE_INSERTED')) > 0):  # RunIf tJava_13 -> tDBInput_7
        sj_tDBInput_7()

def sj_tSetGlobalVar_3():
    """Talend subjob starting at tSetGlobalVar_3."""
    globalMap["__current_component"] = 'tSetGlobalVar_3'
    # --- tSetGlobalVar tSetGlobalVar_3
    # tSetGlobalVar tSetGlobalVar_3 is deactivated in Talend
    pass

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    # tJava tJava_14 is deactivated in Talend
    pass
    # SUBJOB_OK -> tSetGlobalVar_3 is deactivated

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (log_db)
    df_row12 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
"""), ['max_id'])
    df_row12 = talend_schema(df_row12, [('max_id', 'Integer')])
    globalMap["tDBInput_4_NB_LINE"] = df_row12.count()
    # --- tJavaRow tJavaRow_3 (max_rejection_id)
    _rows_out = []
    for _r in df_row12.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row12 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_15()  # COMPONENT_ERROR tDBConnection_2 -> tJava_15
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_15 -> tSendMail_3

def sj_tJava_16():
    """Talend subjob starting at tJava_16."""
    globalMap["__current_component"] = 'tJava_16'
    # --- tJava tJava_16
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_16 -> tFixedFlowInput_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ods_data_load_status"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tJava_17():
    """Talend subjob starting at tJava_17."""
    globalMap["__current_component"] = 'tJava_17'
    # --- tJava tJava_17
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (postgre_101)
    # schema godseye resolved at translation time from context.sourcedbmainschema
    # schema godseye resolved at translation time from context.sourcedbmainschema
    # schema godseye resolved at translation time from context.sourcedbmainschema
    # schema godseye resolved at translation time from context.sourcedbmainschema
    df_row15 = by_position(read_sql(f"""
WITH RankedData AS (
  SELECT DISTINCT
    (
      alm.`lead_id`
    ) AS lead_id,
    alm.`agent_id` AS agent_code_lead_assigned,
    au.`name` AS agent_name_lead_assigned,
    CAST(alm.`created_at` AS DATE) AS lead_assigned_date,
    CONCAT(
      DATE_FORMAT(CAST(alm.`created_at` AS TIMESTAMP), 'HH:mm:ss'),
      CASE
        WHEN PMOD(UNIX_MICROS(CAST(alm.`created_at` AS TIMESTAMP)), 1000000) = 0
        THEN ''
        ELSE CONCAT(
          '.',
          TRIM(TRAILING '0' FROM LPAD(
            CAST(PMOD(UNIX_MICROS(CAST(alm.`created_at` AS TIMESTAMP)), 1000000) AS STRING),
            6,
            '0'
          ))
        )
      END
    ) AS lead_assigned_time,
    CAST(alm.`updated_at` AS DATE) AS lead_assigned_updated_date,
    CONCAT(
      DATE_FORMAT(CAST(alm.`updated_at` AS TIMESTAMP), 'HH:mm:ss'),
      CASE
        WHEN PMOD(UNIX_MICROS(CAST(alm.`updated_at` AS TIMESTAMP)), 1000000) = 0
        THEN ''
        ELSE CONCAT(
          '.',
          TRIM(TRAILING '0' FROM LPAD(
            CAST(PMOD(UNIX_MICROS(CAST(alm.`updated_at` AS TIMESTAMP)), 1000000) AS STRING),
            6,
            '0'
          ))
        )
      END
    ) AS lead_assigned_updated_time,
    alm.`is_active` AS lead_assigned_agent_active,
    COALESCE(alm.`group_id`, '0') AS lead_assigned_agent_group,
    gm.`name` AS lead_assigned_group_name,
    au.`employee_code` AS emp_code,
    au.`name` AS emp_name,
    alm.`created_at` AS create_datetime_src,
    alm.`updated_at` AS last_update_datetime_src,
    alm.`created_by_id` AS agent_code_created_by,
    au1.`name` AS agent_name_created_by,
    DATE_FORMAT(CAST(alm.etl_load_date AS TIMESTAMP), 'yyyy-MM-dd hh:MM:ss') AS rds,
    RANK() OVER (
      PARTITION BY alm.`lead_id`, alm.`group_id`, alm.`created_at`
      ORDER BY alm.`updated_at` DESC NULLS FIRST
    ) AS rnk
  FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.agent_lead_mapping AS ALM
  LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.auth_user AS AU
    ON AU.id = ALM.`agent_id`
  LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.auth_user AS AU1
    ON AU1.id = ALM.`created_by_id`
  LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.group_master AS GM
    ON GM.id = ALM.`group_id`
)
SELECT
  *,
  CAST(TO_TIMESTAMP(rds, 'yyyy-M-d H:m:s') AS TIMESTAMP) AS repliciation_datetime_src
FROM RankedData
WHERE
  rnk = 1
"""), ['lead_id', 'agent_code_lead_assigned', 'agent_name_lead_assigned', 'lead_assigned_date', 'lead_assigned_time', 'lead_assigned_updated_date', 'lead_assigned_updated_time', 'lead_assigned_agent_active', 'lead_assigned_agent_group', 'lead_assigned_group_name', 'emp_code', 'emp_name', 'create_datetime_src', 'last_update_datetime_src', 'agent_code_created_by', 'agent_name_created_by', 'rds', 'rnk', 'repliciation_datetime_src'])
    df_row15 = talend_schema(df_row15, [('lead_id', 'String'), ('agent_code_lead_assigned', 'String'), ('agent_name_lead_assigned', 'String'), ('lead_assigned_date', 'Date'), ('lead_assigned_time', 'Date'), ('lead_assigned_updated_date', 'Date'), ('lead_assigned_updated_time', 'Date'), ('lead_assigned_agent_active', 'String'), ('lead_assigned_agent_group', 'String'), ('lead_assigned_group_name', 'String'), ('emp_code', 'String'), ('emp_name', 'String'), ('create_datetime_src', 'Date'), ('last_update_datetime_src', 'Date'), ('agent_code_created_by', 'String'), ('agent_name_created_by', 'String'), ('rds', 'String'), ('rnk', 'Integer'), ('repliciation_datetime_src', 'Date')])
    df_row15 = java_trim(df_row15, ['lead_id', 'agent_code_lead_assigned', 'agent_name_lead_assigned', 'lead_assigned_agent_active', 'lead_assigned_agent_group', 'lead_assigned_group_name', 'emp_code', 'emp_name', 'agent_code_created_by', 'agent_name_created_by', 'rds'])  # Talend trims these on read
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_row15, ['lead_id', 'lead_assigned_agent_group', 'create_datetime_src'], case_sensitive=False)
    df_row1 = _uniq
    # --- tMap tMap_2
    _m = df_row1.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row1')
    _m = _m.withColumn("__var_lead_id_flag", F.when(ISNULL(F.col("row1.lead_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_assignedcreatedate_flag", F.when(ISNULL(F.col("row1.lead_assigned_date")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_leadassignedtime_flag", F.when(ISNULL(F.col("row1.lead_assigned_time")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_updateddate_flag", F.when(ISNULL(F.col("row1.lead_assigned_updated_date")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_updatedtime_flag", F.when(ISNULL(F.col("row1.lead_assigned_updated_time")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_empcode_flag", F.when(ISNULL(F.col("row1.emp_code")), F.lit(True)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_empname_flag", F.when(ISNULL(F.col("row1.emp_name")), F.lit(True)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_leadassignedgroup_flag", F.when(ISNULL(F.col("row1.lead_assigned_agent_group")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_assigneddate_flag", F.when(ISNULL(F.col("row1.lead_assigned_date")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row1.lead_assigned_date"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_assigneddatetime_flag", F.when(ISNULL(F.col("row1.lead_assigned_time")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row1.lead_assigned_time"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_createdatetimesrc_flag", F.when(ISNULL(F.col("row1.create_datetime_src")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row1.create_datetime_src"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_lastupdatesrc_flag", F.when(ISNULL(F.col("row1.last_update_datetime_src")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row1.last_update_datetime_src"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_replication_flag", F.when(ISNULL(F.col("row1.repliciation_datetime_src")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row1.repliciation_datetime_src"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_lead_id_msg", F.when((F.col("__var_lead_id_flag") == F.lit(False)), F.lit('lead_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_assignedcreatedate_msg", F.when((F.col("__var_assignedcreatedate_flag") == F.lit(False)), F.lit('lead_assigned_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_leadassignedtime_msg", F.when((F.col("__var_leadassignedtime_flag") == F.lit(False)), F.lit('lead_assigned_time')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_leadassignedgroup_msg", F.when((F.col("__var_leadassignedgroup_flag") == F.lit(False)), F.lit('lead_assigned_agent_group')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_assigneddate_msg", F.when((F.col("__var_assigneddate_flag") == F.lit(False)), F.lit('lead_assigned_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_assigneddatetime_msg", F.when((F.col("__var_assigneddatetime_flag") == F.lit(False)), F.lit('lead_assigned_time')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_updateddate_msg", F.when((F.col("__var_updateddate_flag") == F.lit(False)), F.lit('lead_assigned_updated_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_updatedtime_msg", F.when((F.col("__var_updatedtime_flag") == F.lit(False)), F.lit('lead_assigned_updated_time')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_createdatetimesrc_msg", F.when((F.col("__var_createdatetimesrc_flag") == F.lit(False)), F.lit('create_datetime_src')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_lastupdatesrc_msg", F.when((F.col("__var_lastupdatesrc_flag") == F.lit(False)), F.lit('')).otherwise(F.lit('last_update_datetime_src')))
    _m = _m.withColumn("__var_replication_msg", F.when((F.col("__var_replication_flag") == F.lit(False)), F.lit('repliciation_datetime_src')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_empcode_msg", F.when((F.col("__var_empcode_flag") == F.lit(False)), F.lit('')).otherwise(F.lit('emp_code')))
    _m = _m.withColumn("__var_empname_msg", F.when((F.col("__var_empname_flag") == F.lit(False)), F.lit('')).otherwise(F.lit('emp_name')))
    _m = _m.withColumn("__var_identifier", F.when((((((((((((((F.col("__var_lead_id_flag") == F.lit(True)) & (F.col("__var_assignedcreatedate_flag") == F.lit(True))) & (F.col("__var_leadassignedtime_flag") == F.lit(True))) & (F.col("__var_updateddate_flag") == F.lit(True))) & (F.col("__var_updatedtime_flag") == F.lit(True))) & (F.col("__var_empcode_flag") == F.lit(True))) & (F.col("__var_empname_flag") == F.lit(True))) & (F.col("__var_leadassignedgroup_flag") == F.lit(True))) & (F.col("__var_assigneddate_flag") == F.lit(True))) & (F.col("__var_assigneddatetime_flag") == F.lit(True))) & (F.col("__var_createdatetimesrc_flag") == F.lit(True))) & (F.col("__var_lastupdatesrc_flag") == F.lit(True))) & F.col("__var_replication_flag")), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_lead_id_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_lead_id_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_assignedcreatedate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_assignedcreatedate_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_leadassignedtime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_leadassignedtime_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_leadassignedgroup_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_leadassignedgroup_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_assigneddate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_assigneddate_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_assigneddatetime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_assigneddatetime_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_createdatetimesrc_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_createdatetimesrc_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_lastupdatesrc_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_lastupdatesrc_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_replication_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_replication_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_updateddate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_updateddate_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_empcode_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_empcode_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_empname_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_empname_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_updatedtime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_updatedtime_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & F.col("__var_rejection_reason").contains(F.lit('invalid format'))), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_lead_id_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_lead_id_msg"))), F.when((F.col("__var_assignedcreatedate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_assignedcreatedate_msg")))), F.when((F.col("__var_leadassignedtime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_leadassignedtime_msg")))), F.when((F.col("__var_leadassignedgroup_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_leadassignedgroup_msg")))), F.when((F.col("__var_assigneddate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_assigneddate_msg")))), F.when((F.col("__var_assigneddatetime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_assigneddatetime_msg")))), F.when((F.col("__var_createdatetimesrc_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_createdatetimesrc_msg")))), F.when((F.col("__var_lastupdatesrc_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_lastupdatesrc_msg")))), F.when((F.col("__var_replication_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_replication_msg")))), F.when((F.col("__var_updateddate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_updateddate_msg")))), F.when((F.col("__var_empcode_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_empcode_msg")))), F.when((F.col("__var_empname_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_empname_msg")))), F.when((F.col("__var_updatedtime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_updatedtime_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_validation_Records = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row1.lead_id").alias('lead_id'),
    F.col("row1.agent_code_lead_assigned").alias('agent_code_lead_assigned'),
    F.col("row1.agent_name_lead_assigned").alias('agent_name_lead_assigned'),
    F.col("row1.lead_assigned_date").alias('lead_assigned_date'),
    F.col("row1.lead_assigned_time").alias('lead_assigned_time'),
    F.col("row1.lead_assigned_updated_date").alias('lead_assigned_updated_date'),
    F.col("row1.lead_assigned_updated_time").alias('lead_assigned_updated_time'),
    F.col("row1.lead_assigned_agent_active").alias('lead_assigned_agent_active'),
    F.col("row1.lead_assigned_agent_group").alias('lead_assigned_agent_group'),
    F.col("row1.lead_assigned_group_name").alias('lead_assigned_group_name'),
    F.col("row1.emp_code").alias('emp_code'),
    F.col("row1.emp_name").alias('emp_name'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.last_update_datetime_src").alias('last_update_datetime_src'),
    F.col("row1.repliciation_datetime_src").alias('repliciation_datetime_src'),
    getCurrentDate().alias('create_datetime'),
    getCurrentDate().alias('last_update_datetime'),
    F.col("row1.agent_code_created_by").alias('agent_code_created_by'),
    F.col("row1.agent_name_created_by").alias('agent_name_created_by'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    df_mandatory_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row1.lead_id").alias('lead_id'),
    F.col("row1.lead_assigned_date").alias('lead_assigned_date'),
    F.col("row1.lead_assigned_agent_group").alias('lead_assigned_agent_group'),
    F.col("row1.emp_code").alias('emp_code'),
    F.col("row1.emp_name").alias('emp_name'),
    F.col("row1.lead_assigned_updated_date").alias('lead_assigned_updated_date'),
    F.col("row1.lead_assigned_updated_time").alias('lead_assigned_updated_time')
)
    df_invalid_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row1.lead_id").alias('lead_id'),
    F.col("row1.lead_assigned_date").alias('lead_assigned_date'),
    F.col("row1.lead_assigned_agent_group").alias('lead_assigned_agent_group'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.last_update_datetime_src").alias('last_update_datetime_src'),
    F.col("row1.repliciation_datetime_src").alias('repliciation_datetime_src')
)
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_presales_catalog.nivabupa_presales_curated.{context.target_table_name}"
    _res = write_delta(df_validation_Records.select(F.col("lead_id").alias("lead_id"), F.col("agent_code_lead_assigned").alias("agent_code_lead_assigned"), F.col("agent_name_lead_assigned").alias("agent_name_lead_assigned"), F.col("lead_assigned_date").alias("lead_assigned_date"), F.col("lead_assigned_time").alias("lead_assigned_time"), F.col("lead_assigned_updated_date").alias("lead_assigned_updated_date"), F.col("lead_assigned_updated_time").alias("lead_assigned_updated_time"), F.col("lead_assigned_agent_active").alias("lead_assigned_agent_active"), F.col("lead_assigned_agent_group").alias("lead_assigned_agent_group"), F.col("lead_assigned_group_name").alias("lead_assigned_group_name"), F.col("emp_code").alias("emp_code"), F.col("emp_name").alias("emp_name"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("last_update_datetime_src").alias("last_update_datetime_src"), F.col("repliciation_datetime_src").alias("repliciation_datetime_src"), F.col("create_datetime").alias("create_datetime"), F.col("last_update_datetime").alias("last_update_datetime"), F.col("agent_code_created_by").alias("agent_code_created_by"), F.col("agent_name_created_by").alias("agent_name_created_by"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT', keys=['lead_id', 'lead_assigned_agent_group', 'create_datetime_src'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row2 = write_json_field(df_mandatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('lead_id', 'lead_id', True), ('lead_assigned_date', 'lead_assigned_date', False), ('lead_assigned_agent_group', 'lead_assigned_agent_group', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out1 = _m.select(
    F.col("row2.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row2.source_field").alias('source_field'),
    F.col("row2.root").alias('rejected_record'),
    F.col("row2.rejection_reason").alias('rejection_reason'),
    F.lit('MASTER_LEAD_ASSIGNMENT').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out1.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row8 = write_json_field(df_invalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('lead_assigned_date', 'lead_assigned_date', False), ('lead_assigned_agent_group', 'lead_assigned_agent_group', False), ('lead_id', 'lead_id', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    df_copyOfout1_0 = _m.select(
    F.col("row8.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row8.source_field").alias('source_field'),
    F.col("row8.root").alias('rejected_record'),
    F.col("row8.rejection_reason").alias('rejection_reason'),
    F.lit('MASTER_LEAD_ASSIGNMENT').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout1_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (postgre_101)
    # schema godseye resolved at translation time from context.sourcedbmainschema
    # schema godseye resolved at translation time from context.sourcedbmainschema
    # schema godseye resolved at translation time from context.sourcedbmainschema
    # schema godseye resolved at translation time from context.sourcedbmainschema
    df_row16 = by_position(read_sql(f"""
WITH RankedData AS (
  SELECT DISTINCT
    (
      alm.`lead_id`
    ) AS lead_id,
    alm.`agent_id` AS agent_code_lead_assigned,
    au.`name` AS agent_name_lead_assigned,
    CAST(alm.`created_at` AS DATE) AS lead_assigned_date,
    CONCAT(
      DATE_FORMAT(CAST(alm.`created_at` AS TIMESTAMP), 'HH:mm:ss'),
      CASE
        WHEN PMOD(UNIX_MICROS(CAST(alm.`created_at` AS TIMESTAMP)), 1000000) = 0
        THEN ''
        ELSE CONCAT(
          '.',
          TRIM(TRAILING '0' FROM LPAD(
            CAST(PMOD(UNIX_MICROS(CAST(alm.`created_at` AS TIMESTAMP)), 1000000) AS STRING),
            6,
            '0'
          ))
        )
      END
    ) AS lead_assigned_time,
    CAST(alm.`updated_at` AS DATE) AS lead_assigned_updated_date,
    CONCAT(
      DATE_FORMAT(CAST(alm.`updated_at` AS TIMESTAMP), 'HH:mm:ss'),
      CASE
        WHEN PMOD(UNIX_MICROS(CAST(alm.`updated_at` AS TIMESTAMP)), 1000000) = 0
        THEN ''
        ELSE CONCAT(
          '.',
          TRIM(TRAILING '0' FROM LPAD(
            CAST(PMOD(UNIX_MICROS(CAST(alm.`updated_at` AS TIMESTAMP)), 1000000) AS STRING),
            6,
            '0'
          ))
        )
      END
    ) AS lead_assigned_updated_time,
    alm.`is_active` AS lead_assigned_agent_active,
    COALESCE(alm.`group_id`, '0') AS lead_assigned_agent_group,
    gm.`name` AS lead_assigned_group_name,
    au.`employee_code` AS emp_code,
    au.`name` AS emp_name,
    alm.`created_at` AS create_datetime_src,
    alm.`updated_at` AS last_update_datetime_src,
    alm.`created_by_id` AS agent_code_created_by,
    au1.`name` AS agent_name_created_by,
    DATE_FORMAT(CAST(alm.etl_load_date AS TIMESTAMP), 'yyyy-MM-dd hh:MM:ss') AS rds,
    RANK() OVER (
      PARTITION BY alm.`lead_id`, alm.`group_id`, alm.`created_at`
      ORDER BY alm.`updated_at` DESC NULLS FIRST
    ) AS rnk
  FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.agent_lead_mapping AS ALM
  LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.auth_user AS AU
    ON AU.id = ALM.`agent_id`
  LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.auth_user AS AU1
    ON AU1.id = ALM.`created_by_id`
  LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.group_master AS GM
    ON GM.id = ALM.`group_id`
  WHERE
    alm.`updated_at` > '{context.last_load_date}'
)
SELECT
  *,
  CAST(TO_TIMESTAMP(rds, 'yyyy-M-d H:m:s') AS TIMESTAMP) AS repliciation_datetime_src
FROM RankedData
WHERE
  rnk = 1
"""), ['lead_id', 'agent_code_lead_assigned', 'agent_name_lead_assigned', 'lead_assigned_date', 'lead_assigned_time', 'lead_assigned_updated_date', 'lead_assigned_updated_time', 'lead_assigned_agent_active', 'lead_assigned_agent_group', 'lead_assigned_group_name', 'emp_code', 'emp_name', 'create_datetime_src', 'last_update_datetime_src', 'agent_code_created_by', 'agent_name_created_by', 'rds', 'rnk', 'repliciation_datetime_src'])
    df_row16 = talend_schema(df_row16, [('lead_id', 'String'), ('agent_code_lead_assigned', 'String'), ('agent_name_lead_assigned', 'String'), ('lead_assigned_date', 'Date'), ('lead_assigned_time', 'Date'), ('lead_assigned_updated_date', 'Date'), ('lead_assigned_updated_time', 'Date'), ('lead_assigned_agent_active', 'String'), ('lead_assigned_agent_group', 'String'), ('lead_assigned_group_name', 'String'), ('emp_code', 'String'), ('emp_name', 'String'), ('create_datetime_src', 'Date'), ('last_update_datetime_src', 'Date'), ('agent_code_created_by', 'String'), ('agent_name_created_by', 'String'), ('rds', 'String'), ('rnk', 'Integer'), ('repliciation_datetime_src', 'Date')])
    df_row16 = java_trim(df_row16, ['lead_id', 'agent_code_lead_assigned', 'agent_name_lead_assigned', 'lead_assigned_agent_active', 'lead_assigned_agent_group', 'lead_assigned_group_name', 'emp_code', 'emp_name', 'agent_code_created_by', 'agent_name_created_by', 'rds'])  # Talend trims these on read
    # --- tUniqRow tUniqRow_2
    _uniq, _dups = tUniqRow(df_row16, ['lead_id', 'lead_assigned_agent_group', 'create_datetime_src'], case_sensitive=False)
    df_row11 = _uniq
    # --- tMap tMap_5
    _m = df_row11.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row11')
    _m = _m.withColumn("__var_lead_id_flag", F.when(ISNULL(F.col("row11.lead_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_assignedcreatedate_flag", F.when(ISNULL(F.col("row11.lead_assigned_date")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_leadassignedtime_flag", F.when(ISNULL(F.col("row11.lead_assigned_time")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_updateddate_flag", F.when(ISNULL(F.col("row11.lead_assigned_updated_date")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_updatedtime_flag", F.when(ISNULL(F.col("row11.lead_assigned_updated_time")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_empcode_flag", F.when(ISNULL(F.col("row11.emp_code")), F.lit(True)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_empname_flag", F.when(ISNULL(F.col("row11.emp_name")), F.lit(True)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_leadassignedgroup_flag", F.when(ISNULL(F.col("row11.lead_assigned_agent_group")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_assigneddate_flag", F.when(ISNULL(F.col("row11.lead_assigned_date")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row11.lead_assigned_date"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_assigneddatetime_flag", F.when(ISNULL(F.col("row11.lead_assigned_time")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row11.lead_assigned_time"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_createdatetimesrc_flag", F.when(ISNULL(F.col("row11.create_datetime_src")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row11.create_datetime_src"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_lastupdatesrc_flag", F.when(ISNULL(F.col("row11.last_update_datetime_src")), F.lit(True)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_replication_flag", F.when(ISNULL(F.col("row11.repliciation_datetime_src")), F.lit(True)).otherwise(isDate(F.coalesce(F.date_format(F.col("row11.repliciation_datetime_src"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy')))
    _m = _m.withColumn("__var_lead_id_msg", F.when((F.col("__var_lead_id_flag") == F.lit(False)), F.lit('lead_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_assignedcreatedate_msg", F.when((F.col("__var_assignedcreatedate_flag") == F.lit(False)), F.lit('lead_assigned_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_leadassignedtime_msg", F.when((F.col("__var_leadassignedtime_flag") == F.lit(False)), F.lit('lead_assigned_time')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_leadassignedgroup_msg", F.when((F.col("__var_leadassignedgroup_flag") == F.lit(False)), F.lit('lead_assigned_agent_group')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_assigneddate_msg", F.when((F.col("__var_assigneddate_flag") == F.lit(False)), F.lit('lead_assigned_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_assigneddatetime_msg", F.when((F.col("__var_assigneddatetime_flag") == F.lit(False)), F.lit('lead_assigned_time')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_updateddate_msg", F.when((F.col("__var_updateddate_flag") == F.lit(False)), F.lit('lead_assigned_updated_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_updatedtime_msg", F.when((F.col("__var_updatedtime_flag") == F.lit(False)), F.lit('lead_assigned_updated_time')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_createdatetimesrc_msg", F.when((F.col("__var_createdatetimesrc_flag") == F.lit(False)), F.lit('create_datetime_src')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_lastupdatesrc_msg", F.when((F.col("__var_lastupdatesrc_flag") == F.lit(False)), F.lit('')).otherwise(F.lit('last_update_datetime_src')))
    _m = _m.withColumn("__var_replication_msg", F.when((F.col("__var_replication_flag") == F.lit(False)), F.lit('repliciation_datetime_src')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_empcode_msg", F.when((F.col("__var_empcode_flag") == F.lit(False)), F.lit('')).otherwise(F.lit('emp_code')))
    _m = _m.withColumn("__var_empname_msg", F.when((F.col("__var_empname_flag") == F.lit(False)), F.lit('')).otherwise(F.lit('emp_name')))
    _m = _m.withColumn("__var_identifier", F.when((((((((((((((F.col("__var_lead_id_flag") == F.lit(True)) & (F.col("__var_assignedcreatedate_flag") == F.lit(True))) & (F.col("__var_leadassignedtime_flag") == F.lit(True))) & (F.col("__var_updateddate_flag") == F.lit(True))) & (F.col("__var_updatedtime_flag") == F.lit(True))) & (F.col("__var_empcode_flag") == F.lit(True))) & (F.col("__var_empname_flag") == F.lit(True))) & (F.col("__var_leadassignedgroup_flag") == F.lit(True))) & (F.col("__var_assigneddate_flag") == F.lit(True))) & (F.col("__var_assigneddatetime_flag") == F.lit(True))) & (F.col("__var_createdatetimesrc_flag") == F.lit(True))) & (F.col("__var_lastupdatesrc_flag") == F.lit(True))) & F.col("__var_replication_flag")), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_lead_id_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_lead_id_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_assignedcreatedate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_assignedcreatedate_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_leadassignedtime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_leadassignedtime_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_leadassignedgroup_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_leadassignedgroup_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_assigneddate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_assigneddate_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_assigneddatetime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_assigneddatetime_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_createdatetimesrc_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_createdatetimesrc_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_lastupdatesrc_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_lastupdatesrc_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_replication_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_replication_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_updateddate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_updateddate_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_empcode_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_empcode_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_empname_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_empname_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_updatedtime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_updatedtime_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & F.col("__var_rejection_reason").contains(F.lit('invalid format'))), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_lead_id_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_lead_id_msg"))), F.when((F.col("__var_assignedcreatedate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_assignedcreatedate_msg")))), F.when((F.col("__var_leadassignedtime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_leadassignedtime_msg")))), F.when((F.col("__var_leadassignedgroup_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_leadassignedgroup_msg")))), F.when((F.col("__var_assigneddate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_assigneddate_msg")))), F.when((F.col("__var_assigneddatetime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_assigneddatetime_msg")))), F.when((F.col("__var_createdatetimesrc_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_createdatetimesrc_msg")))), F.when((F.col("__var_lastupdatesrc_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_lastupdatesrc_msg")))), F.when((F.col("__var_replication_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_replication_msg")))), F.when((F.col("__var_updateddate_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_updateddate_msg")))), F.when((F.col("__var_empcode_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_empcode_msg")))), F.when((F.col("__var_empname_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_empname_msg")))), F.when((F.col("__var_updatedtime_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_updatedtime_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_copyOfvalidation_Records = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row11.lead_id").alias('lead_id'),
    F.col("row11.agent_code_lead_assigned").alias('agent_code_lead_assigned'),
    F.col("row11.agent_name_lead_assigned").alias('agent_name_lead_assigned'),
    F.col("row11.lead_assigned_date").alias('lead_assigned_date'),
    F.col("row11.lead_assigned_time").alias('lead_assigned_time'),
    F.col("row11.lead_assigned_updated_date").alias('lead_assigned_updated_date'),
    F.col("row11.lead_assigned_updated_time").alias('lead_assigned_updated_time'),
    F.col("row11.lead_assigned_agent_active").alias('lead_assigned_agent_active'),
    F.col("row11.lead_assigned_agent_group").alias('lead_assigned_agent_group'),
    F.col("row11.lead_assigned_group_name").alias('lead_assigned_group_name'),
    F.col("row11.emp_code").alias('emp_code'),
    F.col("row11.emp_name").alias('emp_name'),
    F.col("row11.create_datetime_src").alias('create_datetime_src'),
    F.col("row11.last_update_datetime_src").alias('last_update_datetime_src'),
    F.col("row11.repliciation_datetime_src").alias('repliciation_datetime_src'),
    getCurrentDate().alias('create_datetime'),
    getCurrentDate().alias('last_update_datetime'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    df_copyOfmandatory_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row11.lead_id").alias('lead_id'),
    F.col("row11.lead_assigned_date").alias('lead_assigned_date'),
    F.col("row11.lead_assigned_agent_group").alias('lead_assigned_agent_group'),
    F.col("row11.emp_code").alias('emp_code'),
    F.col("row11.emp_name").alias('emp_name'),
    F.col("row11.lead_assigned_updated_date").alias('lead_assigned_updated_date'),
    F.col("row11.lead_assigned_updated_time").alias('lead_assigned_updated_time')
)
    df_copyOfinvalid_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row11.lead_id").alias('lead_id'),
    F.col("row11.lead_assigned_date").alias('lead_assigned_date'),
    F.col("row11.lead_assigned_agent_group").alias('lead_assigned_agent_group'),
    F.col("row11.create_datetime_src").alias('create_datetime_src'),
    F.col("row11.last_update_datetime_src").alias('last_update_datetime_src'),
    F.col("row11.repliciation_datetime_src").alias('repliciation_datetime_src')
)
    # --- tPostgresqlOutput tDBOutput_10
    _t = f"nivabupa_{env}_presales_catalog.nivabupa_presales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfvalidation_Records.select(F.col("lead_id").alias("lead_id"), F.col("agent_code_lead_assigned").alias("agent_code_lead_assigned"), F.col("agent_name_lead_assigned").alias("agent_name_lead_assigned"), F.col("lead_assigned_date").alias("lead_assigned_date"), F.col("lead_assigned_time").alias("lead_assigned_time"), F.col("lead_assigned_updated_date").alias("lead_assigned_updated_date"), F.col("lead_assigned_updated_time").alias("lead_assigned_updated_time"), F.col("lead_assigned_agent_active").alias("lead_assigned_agent_active"), F.col("lead_assigned_agent_group").alias("lead_assigned_agent_group"), F.col("lead_assigned_group_name").alias("lead_assigned_group_name"), F.col("emp_code").alias("emp_code"), F.col("emp_name").alias("emp_name"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("last_update_datetime_src").alias("last_update_datetime_src"), F.col("repliciation_datetime_src").alias("repliciation_datetime_src"), F.col("create_datetime").alias("create_datetime"), F.col("last_update_datetime").alias("last_update_datetime"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT_OR_UPDATE', keys=['lead_id', 'lead_assigned_agent_group', 'create_datetime_src'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_3
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row13 = write_json_field(df_copyOfmandatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('lead_id', 'lead_id', True), ('lead_assigned_date', 'lead_assigned_date', False), ('lead_assigned_agent_group', 'lead_assigned_agent_group', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_6
    _m = df_row13.alias('row13')
    df_copyOfout1_1 = _m.select(
    F.col("row13.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row13.source_field").alias('source_field'),
    F.col("row13.root").alias('rejected_record'),
    F.col("row13.rejection_reason").alias('rejection_reason'),
    F.lit('MASTER_LEAD_ASSIGNMENT').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_11
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout1_1.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_4
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row14 = write_json_field(df_copyOfinvalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('lead_assigned_date', 'lead_assigned_date', False), ('lead_assigned_agent_group', 'lead_assigned_agent_group', False), ('lead_id', 'lead_id', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_7
    _m = df_row14.alias('row14')
    df_copyOfcopyOfout1_0 = _m.select(
    F.col("row14.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row14.source_field").alias('source_field'),
    F.col("row14.root").alias('rejected_record'),
    F.col("row14.rejection_reason").alias('rejection_reason'),
    F.lit('MASTER_LEAD_ASSIGNMENT').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_12
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfout1_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_4_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_1_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (log_db)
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
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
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
        context.rejected_count = (globalMap.get('tDBOutput_11_NB_LINE_INSERTED') + globalMap.get('tDBOutput_12_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_7 -> tSendMail_5

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_4_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_10_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, sj_tJava_17, ):
        try:
            _sj()
        except Exception as _exc:
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
