# Databricks notebook source
# Translated from Talend job application_member_underwriting_ohi 1.6 (OHI JOBS/application_member_underwriting_ohi/process/application_member_underwriting_ohi_1.6.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'application_member_underwriting_ohi'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'dbclass': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'saltkey': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'toemail': 'String',
 'last_load_date': 'String',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'incremental_end_datetime': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'config_file_path': 'String',
 'environment': 'String',
 'last_load_date_main': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'dbclass': None,
 'dbdatabase': None,
 'dbschema': None,
 'dbservicename': None,
 'enddateload': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'saltkey': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'toemail': None,
 'last_load_date': None,
 'load_from_date': None,
 'source_system': 'OHI_POLICY',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'OHI_POLICY',
 'table_name': None,
 'target_table_name': 'application_member_underwriting',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_application_member_underwriting_ohi.csv"',
 'environment': 'prod',
 'last_load_date_main': None}  # non-secret values from the Talend context file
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
    sj_tJava_1()  # COMPONENT_OK tPrejob_1 -> tJava_1

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = False
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    context.source_table_name = 'mbh_policyBase'
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_4()  # SUBJOB_OK tJava_1 -> tJava_4

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (data_lake)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # SUBJOB_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_1()  # COMPONENT_OK tSendMail_1 -> tDie_1

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # SUBJOB_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_2()  # COMPONENT_OK tSendMail_2 -> tDie_2

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_4 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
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
) AS ab /* select '2026-05-26 00:00:00' as last_load_date */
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

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1
    sj_tJava_12()  # SUBJOB_OK tJava_5 -> tJava_12

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_2
    sj_tJava_10()  # SUBJOB_OK tJava_8 -> tJava_10

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date_main),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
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
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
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
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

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

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('connection failed', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('connection failed', 4)

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_6 -> tDBInput_4
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_6
        sj_tJava_6()
    if context.incrementalload:  # RunIf tJava_7 -> tJava_9
        sj_tJava_9()
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_26()  # COMPONENT_OK tJava_9 -> tDBInput_26
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_8_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_8_NB_LINE_UPDATED')

def sj_tDBInput_26():
    """Talend subjob starting at tDBInput_26."""
    globalMap["__current_component"] = 'tDBInput_26'
    # --- tPostgresqlInput tDBInput_26
    df_row22 = by_position(read_sql(f"""
WITH INCREMENTAL_IDS AS (
  SELECT
    `APPLICATION_ID` AS base_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    `VERSION` = 1 AND is_deleted = 'N' AND etl_update_date >= '{context.last_load_date}'
  UNION ALL
  SELECT
    p.`APPLICATION_ID` AS base_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND enr.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  SELECT
    p.`APPLICATION_ID` AS base_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_UWDECISION_BV AS uwd
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
    ON uwd.`BASE_TABLE_ID` = enr.`ID` AND enr.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    uwd.is_deleted = 'N' AND uwd.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  SELECT
    p.`APPLICATION_ID` AS base_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV AS uwd
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
    ON uwd.`BASE_TABLE_ID` = enr.`ID` AND enr.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    uwd.is_deleted = 'N' AND uwd.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  SELECT
    p.`APPLICATION_ID` AS base_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS ie
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
    ON ie.`ID` = enr.`INSE_ID`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND ie.etl_update_date >= '{context.last_load_date}'
)
SELECT DISTINCT
  base_id
FROM INCREMENTAL_IDS
"""), ['base_id'])
    df_row22 = talend_schema(df_row22, [('base_id', 'String')])
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.application_member_uw_ohi_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("base_id").alias("base_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_2()  # SUBJOB_OK tDBInput_26 -> tDBInput_2

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (data_lake_log_db)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # SUBJOB_ERROR tDBConnection_4 -> tJava_11
        raise

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_4()  # COMPONENT_OK tJava_11 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_3()  # COMPONENT_OK tSendMail_4 -> tDie_3

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('connection failed', 4)

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_27()  # COMPONENT_OK tJava_12 -> tDBInput_27
    sj_tJava_7()  # SUBJOB_OK tJava_12 -> tJava_7

def sj_tDBInput_27():
    """Talend subjob starting at tDBInput_27."""
    globalMap["__current_component"] = 'tDBInput_27'
    # --- tPostgresqlInput tDBInput_27 (ohi_orchestrator)
    df_row23 = by_position(read_sql(f"""
SELECT
  MIN(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_orchestrator
WHERE
  active_flag = 1
  AND t_schema_name = 'OHI_POLICY'
  AND t_table_name IN (
    'POL_POLICIES_BV',
    'POL_POLICY_ENROLLMENTS_DR_UWDECISION_BV',
    'POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV',
    'POL_POLICY_ENROLLMENTS_BV',
    'OHI_INSURABLE_ENTITIES_BV'
  )
"""), ['last_load_date'])
    df_row23 = talend_schema(df_row23, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row23.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row23 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date_main = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date_main = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (ENROLLMENTS_DR_UWDECISION_BV)
    df_row1 = by_position(read_sql(f"""
WITH `BASE_POLICIES` /* AND \"APPLICATION_ID\"='810006050050' */ AS (
  SELECT
    `ID`,
    `APPLICATION_ID`,
    `POLICY_NUMBER`,
    ROW_NUMBER() OVER (
      PARTITION BY `CODE`
      ORDER BY CASE
        WHEN `IND_LAST_APPROVED_VERSION` = 'Y'
        THEN 1
        WHEN `VERSION` = 1
        THEN 2
        ELSE 3
      END NULLS LAST
    ) AS rn
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N' AND `UW_REMARK_MESSAGE` IS NOT NULL
), `UWDECISION_BV` AS (
  SELECT
    `ID`,
    `BASE_TABLE_ID`,
    `UW_DECISION_TYPE`,
    `UW_INTERIM_DECISION`,
    `UW_FINAL_DECISION`,
    `UW_CLINICAL_REQ_DESCR`,
    `UW_CLINICAL_REQ`,
    `UW_OTHER_REQ`,
    `UW_COREASON`,
    `UW_PUBLIC_COMMENT`,
    `UW_DEC_REASON`,
    `UW_ACC_REASON`,
    `UW_NON_CLINICAL_REQ_DESCR`,
    `UW_DECISION_TIME_STAMP`,
    RANK() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `ID` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_UWDECISION_BV
  WHERE
    is_deleted = 'N'
), `EXCLUSIONDETAILS_BV` AS (
  SELECT
    `BASE_TABLE_ID`,
    CASE
      WHEN COUNT(`EXCLUSION_TYPE_DESCR`) = 0
      THEN NULL
      ELSE ARRAY_JOIN(
        TRANSFORM(
          ARRAY_SORT(
            COLLECT_LIST(
              STRUCT(`EXCLUSION_START_DATE` AS k0, CAST(`EXCLUSION_TYPE_DESCR` AS STRING) AS v)
            )
          ),
          x -> x.v
        ),
        '~ '
      )
    END AS `EXCLUSION_TYPE_DESCR`,
    CASE
      WHEN COUNT(`EXCLUSION_DESCR_DESCR`) = 0
      THEN NULL
      ELSE ARRAY_JOIN(
        TRANSFORM(
          ARRAY_SORT(
            COLLECT_LIST(
              STRUCT(`EXCLUSION_START_DATE` AS k0, CAST(`EXCLUSION_DESCR_DESCR` AS STRING) AS v)
            )
          ),
          x -> x.v
        ),
        '~ '
      )
    END AS `EXCLUSION_DESCR_DESCR`,
    CASE
      WHEN COUNT(CASE WHEN `EXCLUSION_TYPE` = 'PMNT_EXCL' THEN `EXCLUSION_DESCR_DESCR` END) = 0
      THEN NULL
      ELSE ARRAY_JOIN(
        TRANSFORM(
          ARRAY_SORT(
            COLLECT_LIST(
              STRUCT(
                `EXCLUSION_START_DATE` AS k0,
                CAST(CASE WHEN `EXCLUSION_TYPE` = 'PMNT_EXCL' THEN `EXCLUSION_DESCR_DESCR` END AS STRING) AS v
              )
            )
          ),
          x -> x.v
        ),
        '~ '
      )
    END AS `PERMANENT_EXCLUSION`,
    CASE
      WHEN COUNT(CASE WHEN `EXCLUSION_TYPE` = 'DAY1_PED' THEN `EXCLUSION_DESCR_DESCR` END) = 0
      THEN NULL
      ELSE ARRAY_JOIN(
        TRANSFORM(
          ARRAY_SORT(
            COLLECT_LIST(
              STRUCT(
                `EXCLUSION_START_DATE` AS k0,
                CAST(CASE WHEN `EXCLUSION_TYPE` = 'DAY1_PED' THEN `EXCLUSION_DESCR_DESCR` END AS STRING) AS v
              )
            )
          ),
          x -> x.v
        ),
        '~ '
      )
    END AS `DAY1_PED_EXCLUSION`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV
  WHERE
    is_deleted = 'N'
  GROUP BY
    `BASE_TABLE_ID`
)
SELECT
  CAST(`P`.`APPLICATION_ID` AS STRING) AS application_number,
  CAST(`IE`.`CODE` AS STRING) AS member_no,
  `PE`.`UW_SYSTEM_REMARKS` AS uw_system_remarks,
  `PE`.`UW_PRIVATE_REMARKS` AS uw_private_remarks,
  `PE`.`UW_SYSTEM_DECISION` AS uw_system_decision,
  `UWD`.`UW_DECISION_TYPE` AS uw_decision_type,
  `UWD`.`UW_INTERIM_DECISION` AS uw_interim_decision,
  `UWD`.`UW_FINAL_DECISION` AS uw_final_decision,
  `UWD`.`UW_CLINICAL_REQ_DESCR` AS uw_clinical_req_descr,
  `UWD`.`UW_CLINICAL_REQ` AS uw_clinical_req,
  `UWD`.`UW_OTHER_REQ` AS uw_other_req,
  `UWD`.`UW_COREASON` AS uw_coreason,
  `UWD`.`UW_PUBLIC_COMMENT` AS uw_public_comment,
  `UWD`.`UW_DEC_REASON` AS uw_dec_reason,
  `UWD`.`UW_ACC_REASON` AS uw_acc_reason,
  `UWD`.`UW_DECISION_TIME_STAMP` AS uw_decision_timestamp,
  `UWD`.`UW_NON_CLINICAL_REQ_DESCR` AS uw_non_clinical_req,
  `EXCL`.`EXCLUSION_TYPE_DESCR` AS exclusion_type_descr,
  `EXCL`.`EXCLUSION_DESCR_DESCR` AS exclusion_descr_descr,
  `EXCL`.`PERMANENT_EXCLUSION` AS permanent_exclusion,
  `EXCL`.`DAY1_PED_EXCLUSION` AS day1_ped_exclution,
  `PE`.`CREATION_DATE` AS create_datetime_src,
  `PE`.`LAST_UPDATED_DATE` AS upd_datetime_src
FROM `BASE_POLICIES` AS `P`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
  ON `P`.`ID` = `PE`.`POLI_ID` AND `PE`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
  ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
LEFT JOIN `UWDECISION_BV` AS `UWD`
  ON `PE`.`ID` = `UWD`.`BASE_TABLE_ID` AND `UWD`.`RN` = 1
LEFT JOIN `EXCLUSIONDETAILS_BV` AS `EXCL`
  ON `PE`.`ID` = `EXCL`.`BASE_TABLE_ID`
WHERE
  `P`.rn = 1 AND `IE`.`CODE` IS NOT NULL
"""), ['application_number', 'member_no', 'uw_system_remarks', 'uw_private_remarks', 'uw_system_decision', 'uw_decision_type', 'uw_interim_decision', 'uw_final_decision', 'uw_clinical_req_descr', 'uw_clinical_req', 'uw_other_req', 'uw_coreason', 'uw_public_comment', 'uw_dec_reason', 'uw_acc_reason', 'uw_decision_timestamp', 'uw_non_clinical_req', 'exclusion_type_descr', 'exclusion_descr_descr', 'permanent_exclusion', 'day1_ped_exclution', 'create_datetime_src', 'upd_datetime_src'])
    df_row1 = talend_schema(df_row1, [('application_number', 'String'), ('member_no', 'String'), ('uw_system_remarks', 'String'), ('uw_private_remarks', 'String'), ('uw_system_decision', 'String'), ('uw_decision_type', 'String'), ('uw_interim_decision', 'String'), ('uw_final_decision', 'String'), ('uw_clinical_req_descr', 'String'), ('uw_clinical_req', 'String'), ('uw_other_req', 'String'), ('uw_coreason', 'String'), ('uw_public_comment', 'String'), ('uw_dec_reason', 'String'), ('uw_acc_reason', 'String'), ('uw_decision_timestamp', 'Date'), ('uw_non_clinical_req', 'String'), ('exclusion_type_descr', 'String'), ('exclusion_descr_descr', 'String'), ('permanent_exclusion', 'String'), ('day1_ped_exclution', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.member_no").alias('member_no'),
    F.col("row1.uw_system_remarks").alias('uw_system_remarks'),
    F.col("row1.uw_private_remarks").alias('uw_private_remarks'),
    F.col("row1.uw_system_decision").alias('uw_system_decision'),
    F.col("row1.uw_decision_type").alias('uw_decision_type'),
    F.col("row1.uw_interim_decision").alias('uw_interim_decision'),
    F.col("row1.uw_final_decision").alias('uw_final_decision'),
    F.col("row1.uw_clinical_req_descr").alias('uw_clinical_req_descr'),
    F.col("row1.uw_clinical_req").alias('uw_clinical_req'),
    F.col("row1.uw_other_req").alias('uw_other_req'),
    F.col("row1.uw_coreason").alias('uw_coreason'),
    F.col("row1.uw_public_comment").alias('uw_public_comment'),
    F.col("row1.uw_dec_reason").alias('uw_dec_reason'),
    F.col("row1.uw_acc_reason").alias('uw_acc_reason'),
    F.col("row1.uw_decision_timestamp").alias('uw_decision_timestamp'),
    F.col("row1.uw_non_clinical_req").alias('uw_non_clinical_req'),
    F.col("row1.exclusion_type_descr").alias('exclusion_type_descr'),
    F.col("row1.exclusion_descr_descr").alias('exclusion_descr_descr'),
    F.col("row1.permanent_exclusion").alias('permanent_exclusion'),
    F.col("row1.day1_ped_exclution").alias('day1_ped_exclution'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_2 (application_member_uw)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("application_number").alias("application_number"), F.col("member_no").alias("member_no"), F.col("uw_system_remarks").alias("uw_system_remarks"), F.col("uw_private_remarks").alias("uw_private_remarks"), F.col("uw_system_decision").alias("uw_system_decision"), F.col("uw_decision_type").alias("uw_decision_type"), F.col("uw_interim_decision").alias("uw_interim_decision"), F.col("uw_final_decision").alias("uw_final_decision"), F.col("uw_clinical_req_descr").alias("uw_clinical_req_descr"), F.col("uw_clinical_req").alias("uw_clinical_req"), F.col("uw_other_req").alias("uw_other_req"), F.col("uw_coreason").alias("uw_coreason"), F.col("uw_public_comment").alias("uw_public_comment"), F.col("uw_dec_reason").alias("uw_dec_reason"), F.col("uw_acc_reason").alias("uw_acc_reason"), F.col("uw_decision_timestamp").alias("uw_decision_timestamp"), F.col("uw_non_clinical_req").alias("uw_non_clinical_req"), F.col("exclusion_type_descr").alias("exclusion_type_descr"), F.col("exclusion_descr_descr").alias("exclusion_descr_descr"), F.col("permanent_exclusion").alias("permanent_exclusion"), F.col("day1_ped_exclution").alias("day1_ped_exclution"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (ENROLLMENTS_DR_UWDECISION_BV)
    df_row2 = by_position(read_sql(f"""
WITH `POL_BASE` /* AND \"APPLICATION_ID\"='810006050050' */ AS (
  SELECT
    `ID`,
    `CODE`,
    `APPLICATION_ID`,
    `POLICY_NUMBER`,
    `VERSION`,
    `STATUS`,
    MIN(`VERSION`) OVER (PARTITION BY `POLICY_NUMBER`) AS `MIN_VERSION`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N' AND `UW_REMARK_MESSAGE` IS NOT NULL
), `BASE_POLICIES` AS (
  SELECT
    `ID`,
    `APPLICATION_ID`,
    `POLICY_NUMBER`,
    ROW_NUMBER() OVER (
      PARTITION BY `POLICY_NUMBER`
      ORDER BY CASE
        WHEN `STATUS` = 'APPROVED'
        THEN 1
        WHEN `VERSION` = `MIN_VERSION`
        THEN 2
        ELSE 3
      END NULLS LAST, `VERSION` DESC NULLS FIRST
    ) AS rn
  FROM `POL_BASE`
), `UWDECISION_BV` AS (
  SELECT
    `ID`,
    `BASE_TABLE_ID`,
    `UW_DECISION_TYPE`,
    `UW_INTERIM_DECISION`,
    `UW_FINAL_DECISION`,
    `UW_CLINICAL_REQ_DESCR`,
    `UW_CLINICAL_REQ`,
    `UW_OTHER_REQ`,
    `UW_COREASON`,
    `UW_PUBLIC_COMMENT`,
    `UW_DEC_REASON`,
    `UW_ACC_REASON`,
    `UW_NON_CLINICAL_REQ_DESCR`,
    `UW_DECISION_TIME_STAMP`,
    RANK() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `ID` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_UWDECISION_BV
  WHERE
    is_deleted = 'N'
), `EXCLUSIONDETAILS_BV` AS (
  SELECT
    `BASE_TABLE_ID`,
    CASE
      WHEN COUNT(`EXCLUSION_TYPE_DESCR`) = 0
      THEN NULL
      ELSE ARRAY_JOIN(
        TRANSFORM(
          ARRAY_SORT(
            COLLECT_LIST(
              STRUCT(`EXCLUSION_START_DATE` AS k0, CAST(`EXCLUSION_TYPE_DESCR` AS STRING) AS v)
            )
          ),
          x -> x.v
        ),
        '~ '
      )
    END AS `EXCLUSION_TYPE_DESCR`,
    CASE
      WHEN COUNT(`EXCLUSION_DESCR_DESCR`) = 0
      THEN NULL
      ELSE ARRAY_JOIN(
        TRANSFORM(
          ARRAY_SORT(
            COLLECT_LIST(
              STRUCT(`EXCLUSION_START_DATE` AS k0, CAST(`EXCLUSION_DESCR_DESCR` AS STRING) AS v)
            )
          ),
          x -> x.v
        ),
        '~ '
      )
    END AS `EXCLUSION_DESCR_DESCR`,
    CASE
      WHEN COUNT(CASE WHEN `EXCLUSION_TYPE` = 'PMNT_EXCL' THEN `EXCLUSION_DESCR_DESCR` END) = 0
      THEN NULL
      ELSE ARRAY_JOIN(
        TRANSFORM(
          ARRAY_SORT(
            COLLECT_LIST(
              STRUCT(
                `EXCLUSION_START_DATE` AS k0,
                CAST(CASE WHEN `EXCLUSION_TYPE` = 'PMNT_EXCL' THEN `EXCLUSION_DESCR_DESCR` END AS STRING) AS v
              )
            )
          ),
          x -> x.v
        ),
        '~ '
      )
    END AS `PERMANENT_EXCLUSION`,
    CASE
      WHEN COUNT(CASE WHEN `EXCLUSION_TYPE` = 'DAY1_PED' THEN `EXCLUSION_DESCR_DESCR` END) = 0
      THEN NULL
      ELSE ARRAY_JOIN(
        TRANSFORM(
          ARRAY_SORT(
            COLLECT_LIST(
              STRUCT(
                `EXCLUSION_START_DATE` AS k0,
                CAST(CASE WHEN `EXCLUSION_TYPE` = 'DAY1_PED' THEN `EXCLUSION_DESCR_DESCR` END AS STRING) AS v
              )
            )
          ),
          x -> x.v
        ),
        '~ '
      )
    END AS `DAY1_PED_EXCLUSION`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV
  WHERE
    is_deleted = 'N'
  GROUP BY
    `BASE_TABLE_ID`
)
SELECT
  CAST(`P`.`APPLICATION_ID` AS STRING) AS application_number,
  CAST(`IE`.`CODE` AS STRING) AS member_no,
  `PE`.`UW_SYSTEM_REMARKS` AS uw_system_remarks,
  `PE`.`UW_PRIVATE_REMARKS` AS uw_private_remarks,
  `PE`.`UW_SYSTEM_DECISION` AS uw_system_decision,
  `UWD`.`UW_DECISION_TYPE` AS uw_decision_type,
  `UWD`.`UW_INTERIM_DECISION` AS uw_interim_decision,
  `UWD`.`UW_FINAL_DECISION` AS uw_final_decision,
  `UWD`.`UW_CLINICAL_REQ_DESCR` AS uw_clinical_req_descr,
  `UWD`.`UW_CLINICAL_REQ` AS uw_clinical_req,
  `UWD`.`UW_OTHER_REQ` AS uw_other_req,
  `UWD`.`UW_COREASON` AS uw_coreason,
  `UWD`.`UW_PUBLIC_COMMENT` AS uw_public_comment,
  `UWD`.`UW_DEC_REASON` AS uw_dec_reason,
  `UWD`.`UW_ACC_REASON` AS uw_acc_reason,
  `UWD`.`UW_DECISION_TIME_STAMP` AS uw_decision_timestamp,
  `UWD`.`UW_NON_CLINICAL_REQ_DESCR` AS uw_non_clinical_req,
  `EXCL`.`EXCLUSION_TYPE_DESCR` AS exclusion_type_descr,
  `EXCL`.`EXCLUSION_DESCR_DESCR` AS exclusion_descr_descr,
  `EXCL`.`PERMANENT_EXCLUSION` AS permanent_exclusion,
  `EXCL`.`DAY1_PED_EXCLUSION` AS day1_ped_exclution,
  `PE`.`CREATION_DATE` AS create_datetime_src,
  `PE`.`LAST_UPDATED_DATE` AS upd_datetime_src
FROM `BASE_POLICIES` AS `P`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
  ON `P`.`ID` = `PE`.`POLI_ID` AND `PE`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
  ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
LEFT JOIN `UWDECISION_BV` AS `UWD`
  ON `PE`.`ID` = `UWD`.`BASE_TABLE_ID` AND `UWD`.`RN` = 1
LEFT JOIN `EXCLUSIONDETAILS_BV` AS `EXCL`
  ON `PE`.`ID` = `EXCL`.`BASE_TABLE_ID`
WHERE
  `P`.rn = 1
  AND `IE`.`CODE` IS NOT NULL
  AND CAST(`P`.`APPLICATION_ID` AS STRING) IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.application_member_uw_ohi_incremental_id
  )
"""), ['application_number', 'member_no', 'uw_system_remarks', 'uw_private_remarks', 'uw_system_decision', 'uw_decision_type', 'uw_interim_decision', 'uw_final_decision', 'uw_clinical_req_descr', 'uw_clinical_req', 'uw_other_req', 'uw_coreason', 'uw_public_comment', 'uw_dec_reason', 'uw_acc_reason', 'uw_decision_timestamp', 'uw_non_clinical_req', 'exclusion_type_descr', 'exclusion_descr_descr', 'permanent_exclusion', 'day1_ped_exclution', 'create_datetime_src', 'upd_datetime_src'])
    df_row2 = talend_schema(df_row2, [('application_number', 'String'), ('member_no', 'String'), ('uw_system_remarks', 'String'), ('uw_private_remarks', 'String'), ('uw_system_decision', 'String'), ('uw_decision_type', 'String'), ('uw_interim_decision', 'String'), ('uw_final_decision', 'String'), ('uw_clinical_req_descr', 'String'), ('uw_clinical_req', 'String'), ('uw_other_req', 'String'), ('uw_coreason', 'String'), ('uw_public_comment', 'String'), ('uw_dec_reason', 'String'), ('uw_acc_reason', 'String'), ('uw_decision_timestamp', 'Date'), ('uw_non_clinical_req', 'String'), ('exclusion_type_descr', 'String'), ('exclusion_descr_descr', 'String'), ('permanent_exclusion', 'String'), ('day1_ped_exclution', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date')])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_copyOfout1_0 = _m.select(
    F.col("row2.application_number").alias('application_number'),
    F.col("row2.member_no").alias('member_no'),
    F.col("row2.uw_system_remarks").alias('uw_system_remarks'),
    F.col("row2.uw_private_remarks").alias('uw_private_remarks'),
    F.col("row2.uw_system_decision").alias('uw_system_decision'),
    F.col("row2.uw_decision_type").alias('uw_decision_type'),
    F.col("row2.uw_interim_decision").alias('uw_interim_decision'),
    F.col("row2.uw_final_decision").alias('uw_final_decision'),
    F.col("row2.uw_clinical_req_descr").alias('uw_clinical_req_descr'),
    F.col("row2.uw_clinical_req").alias('uw_clinical_req'),
    F.col("row2.uw_other_req").alias('uw_other_req'),
    F.col("row2.uw_coreason").alias('uw_coreason'),
    F.col("row2.uw_public_comment").alias('uw_public_comment'),
    F.col("row2.uw_dec_reason").alias('uw_dec_reason'),
    F.col("row2.uw_acc_reason").alias('uw_acc_reason'),
    F.col("row2.uw_decision_timestamp").alias('uw_decision_timestamp'),
    F.col("row2.uw_non_clinical_req").alias('uw_non_clinical_req'),
    F.col("row2.exclusion_type_descr").alias('exclusion_type_descr'),
    F.col("row2.exclusion_descr_descr").alias('exclusion_descr_descr'),
    F.col("row2.permanent_exclusion").alias('permanent_exclusion'),
    F.col("row2.day1_ped_exclution").alias('day1_ped_exclution'),
    F.col("row2.create_datetime_src").alias('create_datetime_src'),
    F.col("row2.upd_datetime_src").alias('upd_datetime_src'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_8 (application_member_uw)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1_0.select(F.col("application_number").alias("application_number"), F.col("member_no").alias("member_no"), F.col("uw_system_remarks").alias("uw_system_remarks"), F.col("uw_private_remarks").alias("uw_private_remarks"), F.col("uw_system_decision").alias("uw_system_decision"), F.col("uw_decision_type").alias("uw_decision_type"), F.col("uw_interim_decision").alias("uw_interim_decision"), F.col("uw_final_decision").alias("uw_final_decision"), F.col("uw_clinical_req_descr").alias("uw_clinical_req_descr"), F.col("uw_clinical_req").alias("uw_clinical_req"), F.col("uw_other_req").alias("uw_other_req"), F.col("uw_coreason").alias("uw_coreason"), F.col("uw_public_comment").alias("uw_public_comment"), F.col("uw_dec_reason").alias("uw_dec_reason"), F.col("uw_acc_reason").alias("uw_acc_reason"), F.col("uw_decision_timestamp").alias("uw_decision_timestamp"), F.col("uw_non_clinical_req").alias("uw_non_clinical_req"), F.col("exclusion_type_descr").alias("exclusion_type_descr"), F.col("exclusion_descr_descr").alias("exclusion_descr_descr"), F.col("permanent_exclusion").alias("permanent_exclusion"), F.col("day1_ped_exclution").alias("day1_ped_exclution"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE_OR_INSERT', keys=['application_number', 'member_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v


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
