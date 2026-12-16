# Databricks notebook source
# Translated from Talend job policy_issuance_analysis 0.18 (policy_issuance_analysis/process/policy_issuance_analysis_0.18.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_issuance_analysis'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'sourcedbserver': 'String',
 'targetdbserver': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'saltkey': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'insert_count': 'Integer',
 'update_count': 'Integer',
 'last_load_date': 'String',
 'config_file_path': 'String',
 'target_table_name': 'String',
 'source_table_name': 'String',
 'source_system': 'String',
 'load_from_date': 'String',
 'targetetlerrorlogschema': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'table_name': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema': 'String',
 'sourcedbdatabase': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'incremental_end_datetime': 'String',
 'output': 'String',
 'cn': 'Integer',
 'schema1': 'String',
 'schema2': 'String',
 'schema3': 'String',
 'last_load_date2': 'String',
 'targetdbmainschema1': 'String',
 'targetdbmainschema2': 'String',
 'target_table_name_temp': 'String',
 'sourcedbmainschema3': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': None,
 'toemail': None,
 'sourcedbserver': '172.23.119.185',
 'targetdbserver': '172.23.119.186',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_operations',
 'targetdblogschema': 'log_db',
 'saltkey': None,
 'dbdatabase': None,
 'dbschema': None,
 'dbservicename': None,
 'insert_count': None,
 'update_count': None,
 'last_load_date': None,
 'config_file_path': '"/home/nivanewbi/policy_issuance_analysis.txt"',
 'target_table_name': 'policy_issuance_analysis',
 'source_table_name': None,
 'source_system': 'MAXIMUS',
 'load_from_date': '2025-07-01 00:00:00',
 'targetetlerrorlogschema': None,
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'table_name': None,
 'source_system2': None,
 'sourcedbmainschema2': 'UNO',
 'endtime': None,
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbdatabase': 'postgres',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'incremental_end_datetime': None,
 'output': None,
 'cn': None,
 'schema1': None,
 'schema2': None,
 'schema3': None,
 'last_load_date2': None,
 'targetdbmainschema1': 'cur_sales',
 'targetdbmainschema2': 'cur_mdm_master',
 'target_table_name_temp': 'policy_issuance_analysis_delta',
 'sourcedbmainschema3': 'HUMS'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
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
    sj_tJava_1()  # COMPONENT_OK tPrejob_1 -> tJava_1

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = True
    context.source_table_name = 'policy_master'
    context.target_table_name = 'policy_issuance_analysis'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_1 -> tJava_3

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # COMPONENT_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_2 -> tJava_4
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (log_db)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_1()  # COMPONENT_ERROR tDBConnection_3 -> tDie_1
        raise

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_10()  # SUBJOB_OK tJava_3 -> tJava_10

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
    MAX(CAST(created_date AS DATE)) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
  UNION ALL
  SELECT
    MAX(last_load_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
) AS ab /* select '2025-02-25 15:00:00' as last_load_date */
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
    sj_tJava_5()  # COMPONENT_OK tJavaRow_1 -> tJava_5

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    try:
        # --- tSendMail tSendMail_1
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_2()  # COMPONENT_ERROR tSendMail_1 -> tDie_2
        raise

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_4 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    try:
        # --- tSendMail tSendMail_2
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_3()  # COMPONENT_ERROR tSendMail_2 -> tDie_3
        raise

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1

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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_6 -> tJava_8
        sj_tJava_8()
    sj_tJava_9()  # SUBJOB_OK tJava_6 -> tJava_9

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row1 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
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
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_out10.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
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
    # --- tJavaRow tJavaRow_3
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

def sj_tPostjob_2():
    """Talend subjob starting at tPostjob_2."""
    globalMap["__current_component"] = 'tPostjob_2'
    # --- tPostjob tPostjob_2
    # tPostjob tPostjob_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # COMPONENT_OK tPostjob_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_5()  # SUBJOB_OK tDBClose_4 -> tDBClose_5

def sj_tDBClose_5():
    """Talend subjob starting at tDBClose_5."""
    globalMap["__current_component"] = 'tDBClose_5'
    # --- tPostgresqlClose tDBClose_5 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_5: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_20()  # COMPONENT_OK tJava_7 -> tDBInput_20
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_6()  # COMPONENT_OK tJava_8 -> tDBInput_6
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_5_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_5_NB_LINE_UPDATED')

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_2
    sj_tJava_11()  # SUBJOB_OK tJava_9 -> tJava_11

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row3.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_17():
    """Talend subjob starting at tJava_17."""
    globalMap["__current_component"] = 'tJava_17'
    # --- tJava tJava_17
    pass  # only comments
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_17 -> tFixedFlowInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tDBInput_20():
    """Talend subjob starting at tDBInput_20."""
    globalMap["__current_component"] = 'tDBInput_20'
    # --- tPostgresqlInput tDBInput_12 (parameter)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row18 = by_position(read_sql(f"""
SELECT
  key,
  lookup,
  parameter,
  name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  parameter.key = 'CRM' AND parameter.lookup = 'Mode of Payment'
"""), ['key', 'lookup', 'parameter', 'name'])
    df_row18 = talend_schema(df_row18, [('key', 'String'), ('lookup', 'String'), ('parameter', 'String'), ('name', 'String')])
    # --- tPostgresqlInput tDBInput_16 (mbh_policyBase_policynumber)
    # schema UNO resolved at translation time from context.sourcedbmainschema2
    df_row20 = by_position(read_sql(f"""
WITH PolicyCTE AS (
  SELECT
    mbh_policynumber,
    mbh_modeofpayment,
    `CreatedOn`,
    ROW_NUMBER() OVER (PARTITION BY mbh_policynumber ORDER BY `CreatedOn` DESC NULLS FIRST) AS row_num
  FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_policyBase
  WHERE
    mbh_modeofpayment IS NOT NULL AND mbh_policynumber IS NOT NULL
)
SELECT
  *
FROM PolicyCTE
WHERE
  row_num = 1
"""), ['mbh_policynumber', 'mbh_modeofpayment', 'CreatedOn'])
    df_row20 = talend_schema(df_row20, [('mbh_policynumber', 'String'), ('mbh_modeofpayment', 'String'), ('CreatedOn', 'Date')])
    # --- tPostgresqlInput tDBInput_17 (mbh_policyBase_appliactionid)
    # schema UNO resolved at translation time from context.sourcedbmainschema2
    df_row19 = by_position(read_sql(f"""
WITH PolicyCTE AS (
  SELECT
    mbh_applicationid,
    mbh_modeofpayment,
    `CreatedOn`,
    ROW_NUMBER() OVER (PARTITION BY mbh_applicationid ORDER BY `CreatedOn` DESC NULLS FIRST) AS row_num
  FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_policyBase
  WHERE
    mbh_modeofpayment IS NOT NULL AND mbh_applicationid IS NOT NULL
)
SELECT
  *
FROM PolicyCTE
WHERE
  row_num = 1
"""), ['mbh_applicationid', 'mbh_modeofpayment', 'CreatedOn'])
    df_row19 = talend_schema(df_row19, [('mbh_applicationid', 'String'), ('mbh_modeofpayment', 'String'), ('CreatedOn', 'Date')])
    # --- tPostgresqlInput tDBInput_18 (smsnew)
    # schema cur_sales resolved at translation time from context.targetdbmainschema1
    # schema log_db resolved at translation time from context.targetdblogschema
    df_smsnew = by_position(read_sql(f"""
SELECT
  policy_number,
  cont_no,
  MIN(upd_date) AS min_sms_date,
  MAX(upd_date) AS max_sms_date
FROM (
  SELECT
    a.policy_number,
    b.cont_no,
    b.upd_date,
    a.policy_issuance_date
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
  LEFT JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_issuance_analysis_delta AS b
    ON b.cont_no = a.cont_no
  WHERE
    b.upd_date > a.policy_issuance_date AND msg_id = 'S0014'
) AS jj
GROUP BY
  cont_no,
  policy_number
ORDER BY
  policy_number NULLS LAST
"""), ['policy_number', 'cont_no', 'min_sms_date', 'max_sms_date'])
    df_smsnew = talend_schema(df_smsnew, [('policy_number', 'String'), ('cont_no', 'String'), ('min_sms_date', 'Date'), ('max_sms_date', 'Date')])
    # --- tPostgresqlInput tDBInput_19 (application_workflow_Online_Dedupe_EM)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_application_workflow_online_Dedupe_EM = by_position(read_sql(f"""
WITH online_dedupe_cte AS (
  SELECT
    application_workflow_Online_Dedupe_EM.`application_form_id`,
    application_workflow_Online_Dedupe_EM.`work_item_auto_manaul`,
    ROW_NUMBER() OVER (
      PARTITION BY application_workflow_Online_Dedupe_EM.`application_form_id`
      ORDER BY application_workflow_Online_Dedupe_EM.`wrok_item_entry_date` DESC NULLS FIRST
    ) AS rn_online_dedupe
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_Online_Dedupe_EM
  WHERE
    application_workflow_Online_Dedupe_EM.`application_status` = 'Online_Dedupe_EM'
    AND application_workflow_Online_Dedupe_EM.`source_application` = 'WDMS-Remarks'
    AND application_workflow_Online_Dedupe_EM.`application_form_id` IS NOT NULL
)
SELECT
  *
FROM online_dedupe_cte
WHERE
  online_dedupe_cte.rn_online_dedupe = 1
"""), ['application_form_id', 'work_item_auto_manaul'])
    df_application_workflow_online_Dedupe_EM = talend_schema(df_application_workflow_online_Dedupe_EM, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer')])
    # --- tPostgresqlInput tDBInput_20 (policy_master)
    df_row15 = by_position(read_sql(f"""
WITH application_cte AS (
  SELECT
    application_id,
    application_form_id,
    application_number,
    port_flag,
    stp_nstp,
    updated_date,
    ROW_NUMBER() OVER (PARTITION BY application_id ORDER BY create_datetime_src DESC NULLS FIRST) AS rwn
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
)
SELECT
  pm.application_id,
  pm.application_no,
  pm.policy_number,
  pm.policy_issuance_date,
  pm.create_datetime_src,
  pm.replicationdatetime,
  pm.upd_datetime_src,
  am.application_form_id,
  pm.cont_no,
  pm.cont_yymm,
  pm.business_type,
  am.application_number,
  pm.agent_code,
  pm.net_premium,
  pm.sub_channel_name,
  pm.i_branch_name,
  pm.branch_location,
  am.port_flag,
  am.stp_nstp
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pm
LEFT JOIN application_cte AS am
  ON pm.application_id = am.application_id AND am.rwn = 1
WHERE
  pm.business_model = 'B2C'
  AND pm.application_id IS NOT NULL
  AND CAST(pm.`policy_issuance_date` AS DATE) >= (
    CURRENT_DATE - CAST('2 months' AS INTERVAL)
  )
"""), ['application_id', 'application_no', 'policy_number', 'policy_issuance_date', 'create_datetime_src', 'replicationdatetime', 'upd_datetime_src', 'application_form_id', 'cont_no', 'cont_yymm', 'business_type', 'application_number', 'agent_code', 'net_premium', 'sub_channel_name', 'i_branch_name', 'branch_location', 'port_flag', 'stp_nstp'])
    df_row15 = talend_schema(df_row15, [('application_id', 'String'), ('application_no', 'String'), ('policy_number', 'String'), ('policy_issuance_date', 'Date'), ('create_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('upd_datetime_src', 'Date'), ('application_form_id', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('business_type', 'String'), ('application_number', 'String'), ('agent_code', 'String'), ('net_premium', 'BigDecimal'), ('sub_channel_name', 'String'), ('i_branch_name', 'String'), ('branch_location', 'String'), ('port_flag', 'String'), ('stp_nstp', 'String')])
    # --- tPostgresqlInput tDBInput_21 (application_workflow_kyc)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_application_workflow_kyc = by_position(read_sql(f"""
WITH kyc_cte AS (
  SELECT
    application_workflow_kyc.`application_form_id`,
    application_workflow_kyc.`work_item_auto_manaul`,
    ROW_NUMBER() OVER (
      PARTITION BY application_workflow_kyc.`application_form_id`
      ORDER BY application_workflow_kyc.`wrok_item_entry_date` DESC NULLS FIRST
    ) AS rn_kyc
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_kyc
  WHERE
    application_workflow_kyc.`application_status` = 'KYC'
    AND application_workflow_kyc.`source_application` = 'WDMS-Remarks'
    AND application_workflow_kyc.`application_form_id` IS NOT NULL
)
SELECT
  *
FROM kyc_cte
WHERE
  kyc_cte.rn_kyc = 1
"""), ['application_form_id', 'work_item_auto_manaul'])
    df_application_workflow_kyc = talend_schema(df_application_workflow_kyc, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer')])
    # --- tPostgresqlInput tDBInput_22 (application_workflow_Dedupe_Online_application)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_application_workflow_Dedupe_Online_application = by_position(read_sql(f"""
WITH dedupe_online_cte AS (
  SELECT
    application_workflow_Dedupe_Online_application.`application_form_id`,
    application_workflow_Dedupe_Online_application.`work_item_auto_manaul`,
    ROW_NUMBER() OVER (
      PARTITION BY application_workflow_Dedupe_Online_application.`application_form_id`
      ORDER BY application_workflow_Dedupe_Online_application.`wrok_item_entry_date` DESC NULLS FIRST
    ) AS rn_dedupe_online
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_Dedupe_Online_application
  WHERE
    application_workflow_Dedupe_Online_application.`application_status` = 'Dedupe on Online Applications'
    AND application_workflow_Dedupe_Online_application.`source_application` = 'WDMS-Remarks'
    AND application_workflow_Dedupe_Online_application.`application_form_id` IS NOT NULL
)
SELECT
  *
FROM dedupe_online_cte
WHERE
  dedupe_online_cte.rn_dedupe_online = 1
"""), ['application_form_id', 'work_item_auto_manaul'])
    df_application_workflow_Dedupe_Online_application = talend_schema(df_application_workflow_Dedupe_Online_application, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer')])
    # --- tPostgresqlInput tDBInput_23 (application_workflow_HUMS)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_application_workflow_HUMS = by_position(read_sql(f"""
SELECT
  p.`name`,
  application_workflow_HUMS.`application_form_id`
FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_HUMS
JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter AS p
  ON application_workflow_HUMS.`application_status` = p.`lookup`
  AND p.`key` = 'Level2_STP_NSTP'
WHERE
  application_workflow_HUMS.`source_application` = 'HUMS-Underwriting'
"""), ['name', 'application_form_id'])
    df_application_workflow_HUMS = talend_schema(df_application_workflow_HUMS, [('name', 'String'), ('application_form_id', 'String')])
    # --- tPostgresqlInput tDBInput_24 (smsrenewal)
    # schema cur_sales resolved at translation time from context.targetdbmainschema1
    # schema log_db resolved at translation time from context.targetdblogschema
    df_smsrenewal = by_position(read_sql(f"""
SELECT
  policy_number,
  cont_no,
  MIN(upd_date) AS min_sms_date,
  MAX(upd_date) AS max_sms_date
FROM (
  SELECT
    a.policy_number,
    b.cont_no,
    b.upd_date,
    a.policy_issuance_date
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
  LEFT JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_issuance_analysis_delta AS b
    ON b.cont_no = a.cont_no
  WHERE
    b.upd_date > a.policy_issuance_date AND msg_id = 'S0034'
) AS jj
GROUP BY
  cont_no,
  policy_number
ORDER BY
  policy_number NULLS LAST
"""), ['policy_number', 'cont_no', 'min_sms_date', 'max_sms_date'])
    df_smsrenewal = talend_schema(df_smsrenewal, [('policy_number', 'String'), ('cont_no', 'String'), ('min_sms_date', 'Date'), ('max_sms_date', 'Date')])
    # --- tPostgresqlInput tDBInput_25 (application_workflow_Online_QC_OTC)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_application_workflow_Online_QC_OTC = by_position(read_sql(f"""
WITH qc_otc_cte AS (
  SELECT
    application_workflow_Online_QC_OTC.`application_form_id`,
    application_workflow_Online_QC_OTC.`work_item_auto_manaul`,
    ROW_NUMBER() OVER (
      PARTITION BY application_workflow_Online_QC_OTC.`application_form_id`
      ORDER BY application_workflow_Online_QC_OTC.`wrok_item_entry_date` DESC NULLS FIRST
    ) AS rn_qc_otc /* \"application_workflow_Online_QC_OTC\".\"wrok_item_entry_date\", */
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_Online_QC_OTC
  WHERE
    application_workflow_Online_QC_OTC.`application_status` = 'Online QC_OTC'
    AND application_workflow_Online_QC_OTC.`source_application` = 'WDMS-Remarks'
    AND application_workflow_Online_QC_OTC.`application_form_id` IS NOT NULL
)
SELECT
  *
FROM qc_otc_cte
WHERE
  qc_otc_cte.rn_qc_otc = 1
"""), ['application_form_id', 'work_item_auto_manaul'])
    df_application_workflow_Online_QC_OTC = talend_schema(df_application_workflow_Online_QC_OTC, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer')])
    # --- tPostgresqlInput tDBInput_26 (MR_MRFPCPXLS01_HIST)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_MR_MRFPCPXLS01_HIST = by_position(read_sql(f"""
WITH occupation_cte AS (
  SELECT
    hist.`POLICY_NO`,
    ROW_NUMBER() OVER (PARTITION BY hist.`POLICY_NO` ORDER BY hist.`CRT_DATE` DESC NULLS FIRST) AS rn_occ /* \"hist\".\"CRT_DATE\" AS occupation_crt_date, */
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MRFPCPXLS01_HIST AS hist
  WHERE
    hist.`OCCUPATION` = 'NSTP' AND hist.`POLICY_NO` IS NOT NULL
)
SELECT
  *
FROM occupation_cte
WHERE
  occupation_cte.rn_occ = 1
"""), ['POLICY_NO'])
    df_MR_MRFPCPXLS01_HIST = talend_schema(df_MR_MRFPCPXLS01_HIST, [('POLICY_NO', 'String')])
    # --- tPostgresqlInput tDBInput_27 (TELE_DOCSAPP_DATA)
    # schema HUMS resolved at translation time from context.sourcedbmainschema3
    df_TELE_DOCSAPP_DATA = by_position(read_sql(f"""
SELECT
  `APPLICATION_NO`,
  `APPLICATION_ID`,
  ROW_NUMBER() OVER (ORDER BY `INSERTED_DATE` DESC NULLS FIRST) AS rank
FROM `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_TELE_DOCSAPP_DATA
"""), ['APPLICATION_NO', 'APPLICATION_ID'])
    df_TELE_DOCSAPP_DATA = talend_schema(df_TELE_DOCSAPP_DATA, [('APPLICATION_NO', 'String'), ('APPLICATION_ID', 'String')])
    # --- tPostgresqlInput tDBInput_28 (parameter)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row21 = by_position(read_sql(f"""
SELECT
  key,
  lookup,
  parameter,
  name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  parameter.key = 'CRM' AND parameter.lookup = 'Mode of Payment'
"""), ['key', 'lookup', 'parameter', 'name'])
    df_row21 = talend_schema(df_row21, [('key', 'String'), ('lookup', 'String'), ('parameter', 'String'), ('name', 'String')])
    # --- tPostgresqlInput tDBInput_3 (financialreceiptdetails)
    df_row4 = by_position(read_sql(f"""
SELECT
  application_id,
  datasource,
  receipt_id,
  receipt_date
FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY application_id ORDER BY receipt_date ASC NULLS LAST) AS rn
  FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceiptdetails
  WHERE
    datasource = 'Libra'
) AS sub
WHERE
  rn = 1
"""), ['application_id', 'datasource', 'receipt_id', 'receipt_date'])
    df_row4 = talend_schema(df_row4, [('application_id', 'String'), ('datasource', 'String'), ('receipt_id', 'String'), ('receipt_date', 'Date')])
    # --- tPostgresqlInput tDBInput_37 (application_workflow_Online_Dedupe_EM_prev)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_row33 = by_position(read_sql(f"""
WITH online_dedupe_cte AS (
  SELECT
    `application_form_id`,
    `work_item_auto_manaul`,
    CASE
      WHEN TRIM(COALESCE(user_id, '')) = ''
      OR TRIM(COALESCE(user_id, '')) = 'DedupeEM_AutoUser'
      THEN 0
      ELSE 1
    END AS user_id_flag,
    ROW_NUMBER() OVER (
      PARTITION BY `application_form_id`
      ORDER BY `wrok_item_entry_date` DESC NULLS FIRST
    ) AS rn_online_dedupe
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_Online_Dedupe_EM_prev
  WHERE
    `previous_application_status` = 'Online_Dedupe_EM'
    AND `source_application` = 'WDMS-Remarks'
    AND `application_form_id` IS NOT NULL
)
SELECT
  application_form_id,
  work_item_auto_manaul,
  user_id_flag
FROM online_dedupe_cte
WHERE
  online_dedupe_cte.rn_online_dedupe = 1
"""), ['application_form_id', 'work_item_auto_manaul', 'user_id_flag'])
    df_row33 = talend_schema(df_row33, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer'), ('user_id_flag', 'String')])
    # --- tPostgresqlInput tDBInput_39 (BF_SETTLEMENT)
    df_row35 = by_position(read_sql(f"""
SELECT
  cont_no,
  cont_yymm,
  settlement_datetime
FROM (
  SELECT
    a.`CONT_NO` AS cont_no,
    a.`CONT_YYMM` AS cont_yymm,
    CASE
      WHEN LENGTH(`SETTLE_DATETIME`) < 24
      THEN `SETTLE_DATE`
      WHEN TRIM(SUBSTRING(`SETTLE_DATETIME`, 23, 2)) = 'PM'
      AND TRIM(SUBSTRING(`SETTLE_DATETIME`, 14, 2)) <> '12'
      THEN CAST((
        TRIM(SUBSTRING(`SETTLE_DATETIME`, 1, 11)) || ' ' || CAST((
          CAST(TRIM(SUBSTRING(`SETTLE_DATETIME`, 14, 2)) AS INT) + 12
        ) AS STRING) || TRIM(SUBSTRING(`SETTLE_DATETIME`, 16, 6))
      ) AS TIMESTAMP)
      WHEN TRIM(SUBSTRING(`SETTLE_DATETIME`, 23, 2)) = 'AM'
      AND TRIM(SUBSTRING(`SETTLE_DATETIME`, 14, 2)) = '12'
      THEN CAST((
        TRIM(SUBSTRING(`SETTLE_DATETIME`, 1, 11)) || ' ' || CAST('00' AS STRING) || TRIM(SUBSTRING(`SETTLE_DATETIME`, 16, 6))
      ) AS TIMESTAMP)
      ELSE CAST((
        TRIM(SUBSTRING(`SETTLE_DATETIME`, 1, 11)) || ' ' || TRIM(SUBSTRING(`SETTLE_DATETIME`, 14, 8))
      ) AS TIMESTAMP)
    END AS settlement_datetime,
    ROW_NUMBER() OVER (PARTITION BY a.`CONT_NO`, a.`CONT_YYMM` ORDER BY a.`CRT_DATE` ASC NULLS LAST) AS rownum
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_SETTLEMENT AS a
  INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_TXN AS c
    ON a.`CONT_NO` = c.`CONT_NO`
    AND a.`CONT_YYMM` = c.`CONT_YYMM`
    AND a.`SETTLED_DOC_NO` = c.`DOC_NO`
  WHERE
    CAST(a.`SETTLE_DATE` AS DATE) >= '2025-04-01'
    AND a.`CONT_NO` LIKE '3%'
    AND TRIM(c.`DOC_TYPE`) = 'IV'
    AND c.`DOC_STATUS` = 'F'
) AS ab
WHERE
  rownum = 1
"""), ['cont_no', 'cont_yymm', 'settlement_datetime'])
    df_row35 = talend_schema(df_row35, [('cont_no', 'String'), ('cont_yymm', 'String'), ('settlement_datetime', 'Date')])
    # --- tPostgresqlInput tDBInput_4 (financialreceipt)
    df_row8 = by_position(read_sql(f"""
SELECT
  receipt_id,
  mode_of_payment
FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt
"""), ['receipt_id', 'mode_of_payment'])
    df_row8 = talend_schema(df_row8, [('receipt_id', 'String'), ('mode_of_payment', 'String')])
    # --- tMap tMap_3
    _m = df_row15.alias('row15')
    _lk = df_application_workflow_kyc.alias('application_workflow_kyc')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.application_form_id")).eqNullSafe(F.col("application_workflow_kyc.application_form_id")), 'left')
    _lk = df_application_workflow_HUMS.alias('application_workflow_HUMS')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.application_form_id")).eqNullSafe(F.col("application_workflow_HUMS.application_form_id")), 'left')
    _lk = df_application_workflow_online_Dedupe_EM.alias('application_workflow_online_Dedupe_EM')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.application_form_id")).eqNullSafe(F.col("application_workflow_online_Dedupe_EM.application_form_id")), 'left')
    _lk = df_row33.alias('row33')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.application_form_id")).eqNullSafe(F.col("row33.application_form_id")), 'left')
    _lk = df_application_workflow_Dedupe_Online_application.alias('application_workflow_Dedupe_Online_application')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.application_form_id")).eqNullSafe(F.col("application_workflow_Dedupe_Online_application.application_form_id")), 'left')
    _lk = df_application_workflow_Online_QC_OTC.alias('application_workflow_Online_QC_OTC')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.application_form_id")).eqNullSafe(F.col("application_workflow_Online_QC_OTC.application_form_id")), 'left')
    _lk = df_MR_MRFPCPXLS01_HIST.alias('MR_MRFPCPXLS01_HIST')
    _lk = dedupe_lookup(_lk, ['POLICY_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.policy_number")).eqNullSafe(F.col("MR_MRFPCPXLS01_HIST.POLICY_NO")), 'left')
    _lk = df_TELE_DOCSAPP_DATA.alias('TELE_DOCSAPP_DATA')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.application_id")).eqNullSafe(F.col("TELE_DOCSAPP_DATA.APPLICATION_ID")), 'left')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['mbh_applicationid'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.application_id")).eqNullSafe(F.col("row19.mbh_applicationid")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row19.mbh_modeofpayment")).eqNullSafe(F.col("row18.parameter")), 'left')
    _lk = df_row20.alias('row20')
    _lk = dedupe_lookup(_lk, ['mbh_policynumber'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.policy_number")).eqNullSafe(F.col("row20.mbh_policynumber")), 'left')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row20.mbh_modeofpayment")).eqNullSafe(F.col("row21.parameter")), 'left')
    _lk = df_smsrenewal.alias('smsrenewal')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.cont_no")).eqNullSafe(F.col("smsrenewal.cont_no")), 'left')
    _lk = df_smsnew.alias('smsnew')
    _lk = dedupe_lookup(_lk, ['policy_number', 'cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.policy_number")).eqNullSafe(F.col("smsnew.policy_number")) & (F.col("row15.cont_no")).eqNullSafe(F.col("smsnew.cont_no")), 'left')
    _lk = df_row4.alias('row4')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.application_id")).eqNullSafe(F.col("row4.application_id")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['receipt_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.receipt_id")).eqNullSafe(F.col("row8.receipt_id")), 'left')
    _lk = df_row35.alias('row35')
    _lk = dedupe_lookup(_lk, ['cont_no', 'cont_yymm'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row15.cont_no")).eqNullSafe(F.col("row35.cont_no")) & (F.col("row15.cont_yymm")).eqNullSafe(F.col("row35.cont_yymm")), 'left')
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("application_workflow_kyc.application_form_id")), F.lit('NO')).otherwise(F.lit('YES')))
    _m = _m.withColumn("__var_var2", F.when(ISNULL(F.col("application_workflow_online_Dedupe_EM.application_form_id")), F.lit('NO')).otherwise(F.lit('YES')))
    _m = _m.withColumn("__var_var3", F.when(ISNULL(F.col("application_workflow_Dedupe_Online_application.application_form_id")), F.lit('NO')).otherwise(F.lit('YES')))
    _m = _m.withColumn("__var_var4", F.when(ISNULL(F.col("application_workflow_Online_QC_OTC.application_form_id")), F.lit('NO')).otherwise(F.lit('YES')))
    _m = _m.withColumn("__var_var5", F.when((F.coalesce(F.col("row15.business_type") == F.lit('RENEWAL'), F.lit(False)) & F.col("row21.name").isNotNull()), F.col("row21.name")).otherwise(F.when((F.coalesce(F.col("row15.business_type") == F.lit('RENEWAL'), F.lit(False)) & F.col("row21.name").isNull()), F.col("row18.name")).otherwise(F.lit('N/A'))))
    _m = _m.withColumn("__var_var6", F.when(ISNULL(F.col("row33.application_form_id")), F.lit('NO')).otherwise(F.lit('YES')))
    _m = _m.withColumn("__var_user_id_flag", F.when((ISNULL(F.col("row33.user_id_flag")) | F.coalesce(F.lit('0') == F.col("row33.user_id_flag"), F.lit(False))), F.lit('0')).otherwise(F.lit('1')))
    df_copyOfout1 = _m.select(
    F.col("row15.application_id").alias('application_id'),
    F.col("row15.application_no").alias('application_number'),
    F.col("row15.policy_number").alias('policy_number'),
    F.col("row15.policy_issuance_date").alias('policy_issuance_date'),
    F.when(ISNULL(F.col("TELE_DOCSAPP_DATA.APPLICATION_ID")), F.lit('NO')).otherwise(F.lit('YES')).alias('tele_uw_flag'),
    F.col("__var_var1").alias('kyc_flag'),
    F.when(F.coalesce(F.col("__var_var1") == F.lit('YES'), F.lit(False)), F.when(F.coalesce(UPCASE(TRIM(F.col("row15.agent_code"))) == F.lit('BNK0090001'), F.lit(False)), F.lit(0)).otherwise(F.when(F.coalesce(UPCASE(TRIM(F.col("row15.agent_code"))) == F.lit('BNK0030001'), F.lit(False)), F.lit(1)).otherwise(F.when((F.coalesce(UPCASE(TRIM(F.col("row15.agent_code"))) == F.lit('BNK0040001'), F.lit(False)) & (jcompare_col(F.col("row15.net_premium"), F.lit(Decimal(str(16949)))) >= F.lit(0))), F.lit(1)).otherwise(F.when((F.coalesce(UPCASE(TRIM(F.col("row15.sub_channel_name"))) == F.lit('ACE'), F.lit(False)) & F.coalesce(UPCASE(TRIM(F.when(F.col("row15.i_branch_name").isNotNull(), F.col("row15.branch_location")).otherwise(F.col("row15.i_branch_name")))).isin(F.lit('LUCKNOW'), F.lit('ALLAHABAD')), F.lit(False))), F.lit(1)).otherwise(F.lit(0)))))).otherwise(F.lit(0)).alias('kyc_touch_value'),
    F.col("__var_var2").alias('online_dedupe_em_flag'),
    F.when(F.coalesce(F.col("__var_var2") == F.lit('YES'), F.lit(False)), F.when(F.coalesce(F.lit('0') == F.col("__var_user_id_flag"), F.lit(False)), F.lit(0)).otherwise(F.lit(1))).otherwise(F.lit(0)).alias('online_dedupe_em_value'),
    F.col("__var_var3").alias('dedupe_on_online_applications_flag'),
    F.when(F.coalesce(F.col("__var_var3") == F.lit('YES'), F.lit(False)), F.when(F.coalesce(F.col("row15.business_type") == F.lit('RENEWAL'), F.lit(False)), F.lit(1)).otherwise(F.when(F.coalesce(F.col("row15.business_type") == F.lit('NEW'), F.lit(False)), F.lit(0)).otherwise(F.lit(0)))).otherwise(F.lit(0)).alias('dedupe_on_online_applications_value'),
    F.col("__var_var4").alias('online_qc_otc_flag'),
    F.when(F.coalesce(F.col("__var_var4") == F.lit('YES'), F.lit(False)), F.when(((F.col("row8.mode_of_payment").isNotNull() & F.coalesce(F.col("row8.mode_of_payment") == F.lit('Cheque/DD'), F.lit(False))) | (F.col("row8.mode_of_payment").isNotNull() & F.coalesce(F.col("row8.mode_of_payment") == F.lit('Cash'), F.lit(False)))), F.lit(1)).otherwise(F.when((F.col("row15.port_flag").isNotNull() & F.coalesce(F.upper(TRIM(F.col("row15.port_flag"))) == F.lit('YES'), F.lit(False))), F.lit(1)).otherwise(F.when((jcompare_col(F.col("row15.net_premium"), F.lit(Decimal(str(100000)))) > F.lit(0)), F.lit(1)).otherwise(F.when((F.col("row15.stp_nstp").isNotNull() & F.coalesce(F.col("row15.stp_nstp") == F.lit('Non-STP'), F.lit(False))), F.lit(1)).otherwise(F.when((F.col("row15.stp_nstp").isNotNull() & F.coalesce(F.col("row15.stp_nstp") == F.lit('STP'), F.lit(False))), F.lit(0)).otherwise(F.lit(0))))))).otherwise(F.lit(0)).alias('online_qc_otc_value'),
    F.when(ISNULL(F.col("MR_MRFPCPXLS01_HIST.POLICY_NO")), F.lit(0)).otherwise(F.lit(1)).alias('extract_qc_value'),
    F.col("application_workflow_HUMS.name").alias('medical_nonmedical'),
    F.lit('N').alias('deletion_status'),
    F.lit('MAXIMUS').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row15.create_datetime_src").alias('create_datetime_src'),
    F.col("row15.replicationdatetime").alias('replicationdatetime'),
    F.col("row15.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row15.cont_no").alias('cont_no'),
    F.col("__var_var5").alias('crm_mode_of_payment'),
    F.when(F.coalesce(F.col("row15.business_type") == F.lit('NEW'), F.lit(False)), F.col("smsnew.min_sms_date")).otherwise(F.when(F.coalesce(F.col("row15.business_type") == F.lit('RENEWAL'), F.lit(False)), F.col("smsrenewal.min_sms_date")).otherwise(F.lit(None))).alias('earliest_sms_date'),
    F.when(F.coalesce(F.col("row15.business_type") == F.lit('NEW'), F.lit(False)), F.col("smsnew.max_sms_date")).otherwise(F.when(F.coalesce(F.col("row15.business_type") == F.lit('RENEWAL'), F.lit(False)), F.col("smsrenewal.max_sms_date")).otherwise(F.lit(None))).alias('latest_sms_date'),
    F.col("row35.settlement_datetime").alias('settlement_datetime')
)
    # --- tPostgresqlOutput tDBOutput_10 (policy_issuance_analysis)
    _t = f"nivabupa_{env}_operations_catalog.nivabupa_operations_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1.select(F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("policy_number").alias("policy_number"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("tele_uw_flag").alias("tele_uw_flag"), F.col("kyc_flag").alias("kyc_flag"), F.col("kyc_touch_value").alias("kyc_touch_value"), F.col("online_dedupe_em_flag").alias("online_dedupe_em_flag"), F.col("online_dedupe_em_value").alias("online_dedupe_em_value"), F.col("dedupe_on_online_applications_flag").alias("dedupe_on_online_applications_flag"), F.col("dedupe_on_online_applications_value").alias("dedupe_on_online_applications_value"), F.col("online_qc_otc_flag").alias("online_qc_otc_flag"), F.col("online_qc_otc_value").alias("online_qc_otc_value"), F.col("extract_qc_value").alias("extract_qc_value"), F.col("medical_nonmedical").alias("medical_nonmedical"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("cont_no").alias("cont_no"), F.col("crm_mode_of_payment").alias("crm_mode_of_payment"), F.col("earliest_sms_date").alias("earliest_sms_date"), F.col("latest_sms_date").alias("latest_sms_date"), F.col("settlement_datetime").alias("settlement_datetime")), _t, 'INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    try:
        tDie('The job has failed due to a connection error', 4)
    except Exception as _die:
        sj_tLogCatcher_1(_die)
        job_exit(4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    try:
        tDie('The job has failed due to a connection error', 4)
    except Exception as _die:
        sj_tLogCatcher_1(_die)
        job_exit(4)

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    try:
        tDie('The job has failed due to a connection error', 4)
    except Exception as _die:
        sj_tLogCatcher_1(_die)
        job_exit(4)

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tDBInput_13()  # COMPONENT_OK tJava_11 -> tDBInput_13
    sj_tJava_17()  # SUBJOB_OK tJava_11 -> tJava_17

def sj_tDBInput_13():
    """Talend subjob starting at tDBInput_13."""
    globalMap["__current_component"] = 'tDBInput_13'
    # --- tPostgresqlInput tDBInput_13 (policy_issuance_analysis)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_row17 = by_position(read_sql(f"""
SELECT
  MAX(upd_datetime_src) AS last_load_date
FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.`{context.target_table_name}` /* WHERE source_application='MAXIMUS' */
"""), ['last_load_date'])
    df_row17 = talend_schema(df_row17, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row17.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row17 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '2020-04-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tDie_4():
    """Talend subjob starting at tDie_4."""
    globalMap["__current_component"] = 'tDie_4'
    # --- tDie tDie_4
    try:
        tDie('this job has been failed', 4)
    except Exception as _die:
        sj_tLogCatcher_1(_die)
        job_exit(4)

def sj_tDie_5():
    """Talend subjob starting at tDie_5."""
    globalMap["__current_component"] = 'tDie_5'
    # --- tDie tDie_5
    tDie('this job has been failed', 4)

def sj_tDie_6():
    """Talend subjob starting at tDie_6."""
    globalMap["__current_component"] = 'tDie_6'
    # --- tDie tDie_6
    tDie('this job has been failed', 4)

def sj_tDie_7():
    """Talend subjob starting at tDie_7."""
    globalMap["__current_component"] = 'tDie_7'
    # --- tDie tDie_7
    tDie('this job has been failed', 4)

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (SY_SMS_TXN)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  `CONT_NO` AS cont_no,
  `UPD_DATE` AS upd_date,
  `MSG_ID` AS msg_id
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SMS_TXN
WHERE
  `MSG_ID` IN ('S0014', 'S0034')
"""), ['cont_no', 'upd_date', 'msg_id'])
    df_row7 = talend_schema(df_row7, [('cont_no', 'String'), ('upd_date', 'Date'), ('msg_id', 'String')])
    # --- tPostgresqlOutput tDBOutput_8 (policy_issuance_analysis_temp)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.target_table_name_temp}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row7.select(F.col("cont_no").alias("cont_no"), F.col("upd_date").alias("upd_date"), F.col("msg_id").alias("msg_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_10 -> tDBInput_2
    sj_tJava_6()  # SUBJOB_OK tJava_10 -> tJava_6

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_10 (row16)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row16 = by_position(read_sql(f"""
SELECT
  p.`name`,
  application_workflow_HUMS.`application_form_id`
FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_HUMS
JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter AS p
  ON application_workflow_HUMS.`application_status` = p.`lookup`
  AND p.`key` = 'Level2_STP_NSTP'
WHERE
  application_workflow_HUMS.`source_application` = 'HUMS-Underwriting'
"""), ['name', 'application_form_id'])
    df_row16 = talend_schema(df_row16, [('name', 'String'), ('application_form_id', 'String')])
    # --- tPostgresqlInput tDBInput_11 (financialreceiptdetails)
    df_row22 = by_position(read_sql(f"""
SELECT
  application_id,
  datasource,
  receipt_id,
  receipt_date
FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY application_id ORDER BY receipt_date ASC NULLS LAST) AS rn
  FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceiptdetails
  WHERE
    datasource = 'Libra'
) AS sub
WHERE
  rn = 1
"""), ['application_id', 'datasource', 'receipt_id', 'receipt_date'])
    df_row22 = talend_schema(df_row22, [('application_id', 'String'), ('datasource', 'String'), ('receipt_id', 'String'), ('receipt_date', 'Date')])
    # --- tPostgresqlInput tDBInput_14 (row23)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row23 = by_position(read_sql(f"""
WITH occupation_cte AS (
  SELECT
    hist.`POLICY_NO`,
    ROW_NUMBER() OVER (PARTITION BY hist.`POLICY_NO` ORDER BY hist.`CRT_DATE` DESC NULLS FIRST) AS rn_occ /* \"hist\".\"CRT_DATE\" AS occupation_crt_date, */
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MRFPCPXLS01_HIST AS hist
  WHERE
    hist.`OCCUPATION` = 'NSTP' AND hist.`POLICY_NO` IS NOT NULL
)
SELECT
  *
FROM occupation_cte
WHERE
  occupation_cte.rn_occ = 1
"""), ['POLICY_NO'])
    df_row23 = talend_schema(df_row23, [('POLICY_NO', 'String')])
    # --- tPostgresqlInput tDBInput_15 (financialreceipt)
    df_row24 = by_position(read_sql(f"""
SELECT
  receipt_id,
  mode_of_payment
FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt
"""), ['receipt_id', 'mode_of_payment'])
    df_row24 = talend_schema(df_row24, [('receipt_id', 'String'), ('mode_of_payment', 'String')])
    # --- tPostgresqlInput tDBInput_29 (row25)
    # schema HUMS resolved at translation time from context.sourcedbmainschema3
    df_row25 = by_position(read_sql(f"""
SELECT
  `APPLICATION_NO`,
  `APPLICATION_ID`,
  ROW_NUMBER() OVER (ORDER BY `INSERTED_DATE` DESC NULLS FIRST) AS rank
FROM `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_TELE_DOCSAPP_DATA
"""), ['APPLICATION_NO', 'APPLICATION_ID'])
    df_row25 = talend_schema(df_row25, [('APPLICATION_NO', 'String'), ('APPLICATION_ID', 'String')])
    # --- tPostgresqlInput tDBInput_30 (parameter)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row26 = by_position(read_sql(f"""
SELECT
  key,
  lookup,
  parameter,
  name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  parameter.key = 'CRM' AND parameter.lookup = 'Mode of Payment'
"""), ['key', 'lookup', 'parameter', 'name'])
    df_row26 = talend_schema(df_row26, [('key', 'String'), ('lookup', 'String'), ('parameter', 'String'), ('name', 'String')])
    # --- tPostgresqlInput tDBInput_31 (mbh_policyBase_appliactionid)
    # schema UNO resolved at translation time from context.sourcedbmainschema2
    df_row27 = by_position(read_sql(f"""
WITH PolicyCTE AS (
  SELECT
    mbh_applicationid,
    mbh_modeofpayment,
    `CreatedOn`,
    ROW_NUMBER() OVER (PARTITION BY mbh_applicationid ORDER BY `CreatedOn` DESC NULLS FIRST) AS row_num
  FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_policyBase
  WHERE
    mbh_modeofpayment IS NOT NULL AND mbh_applicationid IS NOT NULL
)
SELECT
  *
FROM PolicyCTE
WHERE
  row_num = 1
"""), ['mbh_applicationid', 'mbh_modeofpayment', 'CreatedOn'])
    df_row27 = talend_schema(df_row27, [('mbh_applicationid', 'String'), ('mbh_modeofpayment', 'String'), ('CreatedOn', 'Date')])
    # --- tPostgresqlInput tDBInput_32 (mbh_policyBase_policynumber)
    # schema UNO resolved at translation time from context.sourcedbmainschema2
    df_row28 = by_position(read_sql(f"""
WITH PolicyCTE AS (
  SELECT
    mbh_policynumber,
    mbh_modeofpayment,
    `CreatedOn`,
    ROW_NUMBER() OVER (PARTITION BY mbh_policynumber ORDER BY `CreatedOn` DESC NULLS FIRST) AS row_num
  FROM `nivabupa_{env}_uno_catalog`.nivabupa_uno_raw.mbh_policyBase
  WHERE
    mbh_modeofpayment IS NOT NULL AND mbh_policynumber IS NOT NULL
)
SELECT
  *
FROM PolicyCTE
WHERE
  row_num = 1
"""), ['mbh_policynumber', 'mbh_modeofpayment', 'CreatedOn'])
    df_row28 = talend_schema(df_row28, [('mbh_policynumber', 'String'), ('mbh_modeofpayment', 'String'), ('CreatedOn', 'Date')])
    # --- tPostgresqlInput tDBInput_33 (row29)
    # schema cur_sales resolved at translation time from context.targetdbmainschema1
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row29 = by_position(read_sql(f"""
SELECT
  policy_number,
  cont_no,
  MIN(upd_date) AS min_sms_date,
  MAX(upd_date) AS max_sms_date
FROM (
  SELECT
    a.policy_number,
    b.cont_no,
    b.upd_date,
    a.policy_issuance_date
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
  LEFT JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_issuance_analysis_delta AS b
    ON b.cont_no = a.cont_no
  WHERE
    b.upd_date > a.policy_issuance_date AND msg_id = 'S0034'
) AS jj
GROUP BY
  cont_no,
  policy_number
ORDER BY
  policy_number NULLS LAST
"""), ['policy_number', 'cont_no', 'min_sms_date', 'max_sms_date'])
    df_row29 = talend_schema(df_row29, [('policy_number', 'String'), ('cont_no', 'String'), ('min_sms_date', 'Date'), ('max_sms_date', 'Date')])
    # --- tPostgresqlInput tDBInput_34 (row30)
    # schema cur_sales resolved at translation time from context.targetdbmainschema1
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row30 = by_position(read_sql(f"""
SELECT
  policy_number,
  cont_no,
  MIN(upd_date) AS min_sms_date,
  MAX(upd_date) AS max_sms_date
FROM (
  SELECT
    a.policy_number,
    b.cont_no,
    b.upd_date,
    a.policy_issuance_date
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS a
  LEFT JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_issuance_analysis_delta AS b
    ON b.cont_no = a.cont_no
  WHERE
    b.upd_date > a.policy_issuance_date AND msg_id = 'S0014'
) AS jj
GROUP BY
  cont_no,
  policy_number
ORDER BY
  policy_number NULLS LAST
"""), ['policy_number', 'cont_no', 'min_sms_date', 'max_sms_date'])
    df_row30 = talend_schema(df_row30, [('policy_number', 'String'), ('cont_no', 'String'), ('min_sms_date', 'Date'), ('max_sms_date', 'Date')])
    # --- tPostgresqlInput tDBInput_35 (parameter)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row31 = by_position(read_sql(f"""
SELECT
  key,
  lookup,
  parameter,
  name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  parameter.key = 'CRM' AND parameter.lookup = 'Mode of Payment'
"""), ['key', 'lookup', 'parameter', 'name'])
    df_row31 = talend_schema(df_row31, [('key', 'String'), ('lookup', 'String'), ('parameter', 'String'), ('name', 'String')])
    # --- tPostgresqlInput tDBInput_36 (application_workflow_Online_Dedupe_EM_prev)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_row32 = by_position(read_sql(f"""
WITH online_dedupe_cte AS (
  SELECT
    `application_form_id`,
    `work_item_auto_manaul`,
    CASE
      WHEN TRIM(COALESCE(user_id, '')) = ''
      OR TRIM(COALESCE(user_id, '')) = 'DedupeEM_AutoUser'
      THEN 0
      ELSE 1
    END AS user_id_flag,
    ROW_NUMBER() OVER (
      PARTITION BY `application_form_id`
      ORDER BY `wrok_item_entry_date` DESC NULLS FIRST
    ) AS rn_online_dedupe
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_Online_Dedupe_EM_prev
  WHERE
    `previous_application_status` = 'Online_Dedupe_EM'
    AND `source_application` = 'WDMS-Remarks'
    AND `application_form_id` IS NOT NULL
)
SELECT
  application_form_id,
  work_item_auto_manaul,
  user_id_flag
FROM online_dedupe_cte
WHERE
  online_dedupe_cte.rn_online_dedupe = 1
"""), ['application_form_id', 'work_item_auto_manaul', 'user_id_flag'])
    df_row32 = talend_schema(df_row32, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer'), ('user_id_flag', 'String')])
    # --- tPostgresqlInput tDBInput_38 (BF_SETTLEMENT)
    df_row34 = by_position(read_sql(f"""
SELECT
  cont_no,
  cont_yymm,
  settlement_datetime
FROM (
  SELECT
    a.`CONT_NO` AS cont_no,
    a.`CONT_YYMM` AS cont_yymm,
    CASE
      WHEN LENGTH(`SETTLE_DATETIME`) < 24
      THEN `SETTLE_DATE`
      WHEN TRIM(SUBSTRING(`SETTLE_DATETIME`, 23, 2)) = 'PM'
      AND TRIM(SUBSTRING(`SETTLE_DATETIME`, 14, 2)) <> '12'
      THEN CAST((
        TRIM(SUBSTRING(`SETTLE_DATETIME`, 1, 11)) || ' ' || CAST((
          CAST(TRIM(SUBSTRING(`SETTLE_DATETIME`, 14, 2)) AS INT) + 12
        ) AS STRING) || TRIM(SUBSTRING(`SETTLE_DATETIME`, 16, 6))
      ) AS TIMESTAMP)
      WHEN TRIM(SUBSTRING(`SETTLE_DATETIME`, 23, 2)) = 'AM'
      AND TRIM(SUBSTRING(`SETTLE_DATETIME`, 14, 2)) = '12'
      THEN CAST((
        TRIM(SUBSTRING(`SETTLE_DATETIME`, 1, 11)) || ' ' || CAST('00' AS STRING) || TRIM(SUBSTRING(`SETTLE_DATETIME`, 16, 6))
      ) AS TIMESTAMP)
      ELSE CAST((
        TRIM(SUBSTRING(`SETTLE_DATETIME`, 1, 11)) || ' ' || TRIM(SUBSTRING(`SETTLE_DATETIME`, 14, 8))
      ) AS TIMESTAMP)
    END AS settlement_datetime,
    ROW_NUMBER() OVER (PARTITION BY a.`CONT_NO`, a.`CONT_YYMM` ORDER BY a.`CRT_DATE` ASC NULLS LAST) AS rownum
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_SETTLEMENT AS a
  INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_TXN AS c
    ON a.`CONT_NO` = c.`CONT_NO`
    AND a.`CONT_YYMM` = c.`CONT_YYMM`
    AND a.`SETTLED_DOC_NO` = c.`DOC_NO`
  WHERE
    CAST(a.`SETTLE_DATE` AS DATE) >= '2025-04-01'
    AND a.`CONT_NO` LIKE '3%'
    AND TRIM(c.`DOC_TYPE`) = 'IV'
    AND c.`DOC_STATUS` = 'F'
) AS ab
WHERE
  rownum = 1
"""), ['cont_no', 'cont_yymm', 'settlement_datetime'])
    df_row34 = talend_schema(df_row34, [('cont_no', 'String'), ('cont_yymm', 'String'), ('settlement_datetime', 'Date')])
    # --- tPostgresqlInput tDBInput_5 (application_workflow_Online_Dedupe_EM)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_row9 = by_position(read_sql(f"""
WITH online_dedupe_cte AS (
  SELECT
    application_workflow_Online_Dedupe_EM.`application_form_id`,
    application_workflow_Online_Dedupe_EM.`work_item_auto_manaul`,
    ROW_NUMBER() OVER (
      PARTITION BY application_workflow_Online_Dedupe_EM.`application_form_id`
      ORDER BY application_workflow_Online_Dedupe_EM.`wrok_item_entry_date` DESC NULLS FIRST
    ) AS rn_online_dedupe
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_Online_Dedupe_EM
  WHERE
    application_workflow_Online_Dedupe_EM.`application_status` = 'Online_Dedupe_EM'
    AND application_workflow_Online_Dedupe_EM.`source_application` = 'WDMS-Remarks'
    AND application_workflow_Online_Dedupe_EM.`application_form_id` IS NOT NULL
)
SELECT
  *
FROM online_dedupe_cte
WHERE
  online_dedupe_cte.rn_online_dedupe = 1
"""), ['application_form_id', 'work_item_auto_manaul'])
    df_row9 = talend_schema(df_row9, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer')])
    # --- tPostgresqlInput tDBInput_6 (policy_master)
    df_row11 = by_position(read_sql(f"""
WITH application_cte AS (
  SELECT
    application_id,
    application_form_id,
    application_number,
    port_flag,
    stp_nstp,
    updated_date,
    ROW_NUMBER() OVER (PARTITION BY application_id ORDER BY create_datetime_src DESC NULLS FIRST) AS rwn
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
)
SELECT
  pm.application_id,
  pm.application_no,
  pm.policy_number,
  pm.policy_issuance_date,
  pm.create_datetime_src,
  pm.replicationdatetime,
  pm.upd_datetime_src,
  am.application_form_id,
  pm.cont_no,
  pm.cont_yymm,
  pm.business_type,
  am.application_number,
  pm.agent_code,
  pm.net_premium,
  pm.sub_channel_name,
  pm.i_branch_name,
  pm.branch_location,
  am.port_flag,
  am.stp_nstp
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pm
LEFT JOIN application_cte AS am
  ON pm.application_id = am.application_id AND am.rwn = 1
WHERE
  pm.business_model = 'B2C'
  AND pm.application_id IS NOT NULL
  AND /* AND pm.policy_issuance_date>='2025-10-03 00:00:00' */ (
    pm.`upd_date` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR pm.`creation_date_and_time` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR pm.`policy_issuance_date` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR am.`updated_date` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['application_id', 'application_no', 'policy_number', 'policy_issuance_date', 'create_datetime_src', 'replicationdatetime', 'upd_datetime_src', 'application_form_id', 'cont_no', 'cont_yymm', 'business_type', 'application_number', 'agent_code', 'net_premium', 'sub_channel_name', 'i_branch_name', 'branch_location', 'port_flag', 'stp_nstp'])
    df_row11 = talend_schema(df_row11, [('application_id', 'String'), ('application_no', 'String'), ('policy_number', 'String'), ('policy_issuance_date', 'Date'), ('create_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('upd_datetime_src', 'Date'), ('application_form_id', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('business_type', 'String'), ('application_number', 'String'), ('agent_code', 'String'), ('net_premium', 'BigDecimal'), ('sub_channel_name', 'String'), ('i_branch_name', 'String'), ('branch_location', 'String'), ('port_flag', 'String'), ('stp_nstp', 'String')])
    # --- tPostgresqlInput tDBInput_7 (row12)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_row12 = by_position(read_sql(f"""
WITH qc_otc_cte AS (
  SELECT
    application_workflow_Online_QC_OTC.`application_form_id`,
    application_workflow_Online_QC_OTC.`work_item_auto_manaul`,
    ROW_NUMBER() OVER (
      PARTITION BY application_workflow_Online_QC_OTC.`application_form_id`
      ORDER BY application_workflow_Online_QC_OTC.`wrok_item_entry_date` DESC NULLS FIRST
    ) AS rn_qc_otc /* \"application_workflow_Online_QC_OTC\".\"wrok_item_entry_date\", */
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_Online_QC_OTC
  WHERE
    application_workflow_Online_QC_OTC.`application_status` = 'Online QC_OTC'
    AND application_workflow_Online_QC_OTC.`source_application` = 'WDMS-Remarks'
    AND application_workflow_Online_QC_OTC.`application_form_id` IS NOT NULL
)
SELECT
  *
FROM qc_otc_cte
WHERE
  qc_otc_cte.rn_qc_otc = 1
"""), ['application_form_id', 'work_item_auto_manaul'])
    df_row12 = talend_schema(df_row12, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer')])
    # --- tPostgresqlInput tDBInput_8 (row13)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_row13 = by_position(read_sql(f"""
WITH kyc_cte AS (
  SELECT
    application_workflow_kyc.`application_form_id`,
    application_workflow_kyc.`work_item_auto_manaul`,
    ROW_NUMBER() OVER (
      PARTITION BY application_workflow_kyc.`application_form_id`
      ORDER BY application_workflow_kyc.`wrok_item_entry_date` DESC NULLS FIRST
    ) AS rn_kyc
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_kyc
  WHERE
    application_workflow_kyc.`application_status` = 'KYC'
    AND application_workflow_kyc.`source_application` = 'WDMS-Remarks'
    AND application_workflow_kyc.`application_form_id` IS NOT NULL
)
SELECT
  *
FROM kyc_cte
WHERE
  kyc_cte.rn_kyc = 1
"""), ['application_form_id', 'work_item_auto_manaul'])
    df_row13 = talend_schema(df_row13, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer')])
    # --- tPostgresqlInput tDBInput_9 (row14)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_row14 = by_position(read_sql(f"""
WITH dedupe_online_cte AS (
  SELECT
    application_workflow_Dedupe_Online_application.`application_form_id`,
    application_workflow_Dedupe_Online_application.`work_item_auto_manaul`,
    ROW_NUMBER() OVER (
      PARTITION BY application_workflow_Dedupe_Online_application.`application_form_id`
      ORDER BY application_workflow_Dedupe_Online_application.`wrok_item_entry_date` DESC NULLS FIRST
    ) AS rn_dedupe_online
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow AS application_workflow_Dedupe_Online_application
  WHERE
    application_workflow_Dedupe_Online_application.`application_status` = 'Dedupe on Online Applications'
    AND application_workflow_Dedupe_Online_application.`source_application` = 'WDMS-Remarks'
    AND application_workflow_Dedupe_Online_application.`application_form_id` IS NOT NULL
)
SELECT
  *
FROM dedupe_online_cte
WHERE
  dedupe_online_cte.rn_dedupe_online = 1
"""), ['application_form_id', 'work_item_auto_manaul'])
    df_row14 = talend_schema(df_row14, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer')])
    # --- tMap tMap_2
    _m = df_row11.alias('row11')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.application_form_id")).eqNullSafe(F.col("row13.application_form_id")), 'left')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.application_form_id")).eqNullSafe(F.col("row16.application_form_id")), 'left')
    _lk = df_row9.alias('row9')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.application_form_id")).eqNullSafe(F.col("row9.application_form_id")), 'left')
    _lk = df_row32.alias('row32')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.application_form_id")).eqNullSafe(F.col("row32.application_form_id")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.application_form_id")).eqNullSafe(F.col("row14.application_form_id")), 'left')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.application_form_id")).eqNullSafe(F.col("row12.application_form_id")), 'left')
    _lk = df_row23.alias('row23')
    _lk = dedupe_lookup(_lk, ['POLICY_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.policy_number")).eqNullSafe(F.col("row23.POLICY_NO")), 'left')
    _lk = df_row25.alias('row25')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.application_id")).eqNullSafe(F.col("row25.APPLICATION_ID")), 'left')
    _lk = df_row27.alias('row27')
    _lk = dedupe_lookup(_lk, ['mbh_applicationid'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.application_id")).eqNullSafe(F.col("row27.mbh_applicationid")), 'left')
    _lk = df_row26.alias('row26')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row27.mbh_modeofpayment")).eqNullSafe(F.col("row26.parameter")), 'left')
    _lk = df_row28.alias('row28')
    _lk = dedupe_lookup(_lk, ['mbh_policynumber'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.policy_number")).eqNullSafe(F.col("row28.mbh_policynumber")), 'left')
    _lk = df_row31.alias('row31')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row28.mbh_modeofpayment")).eqNullSafe(F.col("row31.parameter")), 'left')
    _lk = df_row29.alias('row29')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.cont_no")).eqNullSafe(F.col("row29.cont_no")), 'left')
    _lk = df_row30.alias('row30')
    _lk = dedupe_lookup(_lk, ['policy_number', 'cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.policy_number")).eqNullSafe(F.col("row30.policy_number")) & (F.col("row11.cont_no")).eqNullSafe(F.col("row30.cont_no")), 'left')
    _lk = df_row22.alias('row22')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.application_id")).eqNullSafe(F.col("row22.application_id")), 'left')
    _lk = df_row24.alias('row24')
    _lk = dedupe_lookup(_lk, ['receipt_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row22.receipt_id")).eqNullSafe(F.col("row24.receipt_id")), 'left')
    _lk = df_row34.alias('row34')
    _lk = dedupe_lookup(_lk, ['cont_no', 'cont_yymm'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.cont_no")).eqNullSafe(F.col("row34.cont_no")) & (F.col("row11.cont_yymm")).eqNullSafe(F.col("row34.cont_yymm")), 'left')
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("row13.application_form_id")), F.lit('NO')).otherwise(F.lit('YES')))
    _m = _m.withColumn("__var_var2", F.when(ISNULL(F.col("row9.application_form_id")), F.lit('NO')).otherwise(F.lit('YES')))
    _m = _m.withColumn("__var_var3", F.when(ISNULL(F.col("row14.application_form_id")), F.lit('NO')).otherwise(F.lit('YES')))
    _m = _m.withColumn("__var_var4", F.when(ISNULL(F.col("row12.application_form_id")), F.lit('NO')).otherwise(F.lit('YES')))
    _m = _m.withColumn("__var_var5", F.when((F.coalesce(F.col("row11.business_type") == F.lit('RENEWAL'), F.lit(False)) & F.col("row31.name").isNotNull()), F.col("row31.name")).otherwise(F.when((F.coalesce(F.col("row11.business_type") == F.lit('RENEWAL'), F.lit(False)) & F.col("row31.name").isNull()), F.col("row26.name")).otherwise(F.lit('N/A'))))
    _m = _m.withColumn("__var_var6", F.when(ISNULL(F.col("row32.application_form_id")), F.lit('NO')).otherwise(F.lit('YES')))
    _m = _m.withColumn("__var_user_id_flag", F.when((ISNULL(F.col("row32.user_id_flag")) | F.coalesce(F.lit('0') == F.col("row32.user_id_flag"), F.lit(False))), F.lit('0')).otherwise(F.lit('1')))
    df_copyOfcopyOfout1 = _m.select(
    F.col("row11.application_id").alias('application_id'),
    F.col("row11.application_no").alias('application_number'),
    F.col("row11.policy_number").alias('policy_number'),
    F.col("row11.policy_issuance_date").alias('policy_issuance_date'),
    F.when(ISNULL(F.col("row25.APPLICATION_ID")), F.lit('NO')).otherwise(F.lit('YES')).alias('tele_uw_flag'),
    F.col("__var_var1").alias('kyc_flag'),
    F.when(F.coalesce(F.col("__var_var1") == F.lit('YES'), F.lit(False)), F.when(F.coalesce(UPCASE(TRIM(F.col("row11.agent_code"))) == F.lit('BNK0090001'), F.lit(False)), F.lit(0)).otherwise(F.when(F.coalesce(UPCASE(TRIM(F.col("row11.agent_code"))) == F.lit('BNK0030001'), F.lit(False)), F.lit(1)).otherwise(F.when((F.coalesce(UPCASE(TRIM(F.col("row11.agent_code"))) == F.lit('BNK0040001'), F.lit(False)) & (jcompare_col(F.col("row11.net_premium"), F.lit(Decimal(str(16949)))) >= F.lit(0))), F.lit(1)).otherwise(F.when((F.coalesce(UPCASE(TRIM(F.col("row11.sub_channel_name"))) == F.lit('ACE'), F.lit(False)) & F.coalesce(UPCASE(TRIM(F.when(F.col("row11.i_branch_name").isNotNull(), F.col("row11.branch_location")).otherwise(F.col("row11.i_branch_name")))).isin(F.lit('LUCKNOW'), F.lit('ALLAHABAD')), F.lit(False))), F.lit(1)).otherwise(F.lit(0)))))).otherwise(F.lit(0)).alias('kyc_touch_value'),
    F.col("__var_var2").alias('online_dedupe_em_flag'),
    F.when(F.coalesce(F.col("__var_var2") == F.lit('YES'), F.lit(False)), F.when(F.coalesce(F.lit('0') == F.col("__var_user_id_flag"), F.lit(False)), F.lit(0)).otherwise(F.lit(1))).otherwise(F.lit(0)).alias('online_dedupe_em_value'),
    F.col("__var_var3").alias('dedupe_on_online_applications_flag'),
    F.when(F.coalesce(F.col("__var_var3") == F.lit('YES'), F.lit(False)), F.when(F.coalesce(F.col("row11.business_type") == F.lit('RENEWAL'), F.lit(False)), F.lit(1)).otherwise(F.when(F.coalesce(F.col("row11.business_type") == F.lit('NEW'), F.lit(False)), F.lit(0)).otherwise(F.lit(0)))).otherwise(F.lit(0)).alias('dedupe_on_online_applications_value'),
    F.col("__var_var4").alias('online_qc_otc_flag'),
    F.when(F.coalesce(F.col("__var_var4") == F.lit('YES'), F.lit(False)), F.when(((F.col("row24.mode_of_payment").isNotNull() & F.coalesce(F.col("row24.mode_of_payment") == F.lit('Cheque/DD'), F.lit(False))) | (F.col("row24.mode_of_payment").isNotNull() & F.coalesce(F.col("row24.mode_of_payment") == F.lit('Cash'), F.lit(False)))), F.lit(1)).otherwise(F.when((F.col("row11.port_flag").isNotNull() & F.coalesce(F.upper(TRIM(F.col("row11.port_flag"))) == F.lit('YES'), F.lit(False))), F.lit(1)).otherwise(F.when((jcompare_col(F.col("row11.net_premium"), F.lit(Decimal(str(100000)))) > F.lit(0)), F.lit(1)).otherwise(F.when((F.col("row11.stp_nstp").isNotNull() & F.coalesce(F.col("row11.stp_nstp") == F.lit('Non-STP'), F.lit(False))), F.lit(1)).otherwise(F.when((F.col("row11.stp_nstp").isNotNull() & F.coalesce(F.col("row11.stp_nstp") == F.lit('STP'), F.lit(False))), F.lit(0)).otherwise(F.lit(0))))))).otherwise(F.lit(0)).alias('online_qc_otc_value'),
    F.when(ISNULL(F.col("row23.POLICY_NO")), F.lit(0)).otherwise(F.lit(1)).alias('extract_qc_value'),
    F.col("row16.name").alias('medical_nonmedical'),
    F.lit('N').alias('deletion_status'),
    F.lit('MAXIMUS').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row11.create_datetime_src").alias('create_datetime_src'),
    F.col("row11.replicationdatetime").alias('replicationdatetime'),
    F.col("row11.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row11.cont_no").alias('cont_no'),
    F.col("__var_var5").alias('crm_mode_of_payment'),
    F.when(F.coalesce(F.col("row11.business_type") == F.lit('NEW'), F.lit(False)), F.col("row30.min_sms_date")).otherwise(F.when(F.coalesce(F.col("row11.business_type") == F.lit('RENEWAL'), F.lit(False)), F.col("row29.min_sms_date")).otherwise(F.lit(None))).alias('earliest_sms_date'),
    F.when(F.coalesce(F.col("row11.business_type") == F.lit('NEW'), F.lit(False)), F.col("row30.max_sms_date")).otherwise(F.when(F.coalesce(F.col("row11.business_type") == F.lit('RENEWAL'), F.lit(False)), F.col("row29.max_sms_date")).otherwise(F.lit(None))).alias('latest_sms_date'),
    F.col("row34.settlement_datetime").alias('settlement_datetime')
)
    # --- tPostgresqlOutput tDBOutput_5 (policy_issuance_analysis)
    _t = f"nivabupa_{env}_operations_catalog.nivabupa_operations_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("policy_number").alias("policy_number"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("tele_uw_flag").alias("tele_uw_flag"), F.col("kyc_flag").alias("kyc_flag"), F.col("kyc_touch_value").alias("kyc_touch_value"), F.col("online_dedupe_em_flag").alias("online_dedupe_em_flag"), F.col("online_dedupe_em_value").alias("online_dedupe_em_value"), F.col("dedupe_on_online_applications_flag").alias("dedupe_on_online_applications_flag"), F.col("dedupe_on_online_applications_value").alias("dedupe_on_online_applications_value"), F.col("online_qc_otc_flag").alias("online_qc_otc_flag"), F.col("online_qc_otc_value").alias("online_qc_otc_value"), F.col("extract_qc_value").alias("extract_qc_value"), F.col("medical_nonmedical").alias("medical_nonmedical"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("cont_no").alias("cont_no"), F.col("crm_mode_of_payment").alias("crm_mode_of_payment"), F.col("earliest_sms_date").alias("earliest_sms_date"), F.col("latest_sms_date").alias("latest_sms_date"), F.col("settlement_datetime").alias("settlement_datetime")), _t, 'INSERT_OR_UPDATE', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, ):
        try:
            _sj()
        except Exception as _exc:
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_2()
    if _failed:
        raise _failed[0]


run_job(main)
