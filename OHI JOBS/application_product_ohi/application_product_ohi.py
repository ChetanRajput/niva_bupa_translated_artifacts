# Databricks notebook source
# Translated from Talend job application_product_ohi 1.0 (OHI JOBS/application_product_ohi/process/application_product_ohi_1.0.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'application_product_ohi'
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
 'target_table_name': 'application_product',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_application_product_ohi.csv"',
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
) AS ab /* select '2026-03-25 00:00:00' as last_load_date */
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
    if context.incrementalload:  # RunIf tJava_7 -> tJava_9
        sj_tJava_9()
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_6
        sj_tJava_6()
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_13 (DM_RIDER)
    df_row18 = by_position(read_sql(f"""
SELECT DISTINCT
  PEPB.`CODE` AS `DM_RIDER`,
  A.`APPLICATION_ID` AS `APPLICATION_ID`
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS A
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS B
  ON A.`ID` = B.`POLI_ID`
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS C
  ON B.`INSE_ID` = C.`ID`
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS D
  ON C.`CODE` = D.`CODE`
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS PPEPB
  ON B.`ID` = PPEPB.`POEN_ID`
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS PEPB
  ON PEPB.`ID` = PPEPB.`ENPR_ID`
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS PPVB
  ON PPEPB.`ID` = PPVB.`POEP_ID`
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_ALIASES_BV AS PPAB
  ON PPAB.`ID` = PPVB.`PARA_ID`
WHERE
  PPAB.`CODE` = 'DM_ANNUAL_LIMIT'
"""), ['DM_RIDER', 'APPLICATION_ID'])
    df_row18 = talend_schema(df_row18, [('DM_RIDER', 'String'), ('APPLICATION_ID', 'String')])
    # --- tPostgresqlInput tDBInput_14
    df_row19 = by_position(read_sql(f"""
SELECT DISTINCT
  PPEB.`POLI_ID`,
  PAB.`CODE` AS ped_flag
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PPEB
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS PPEPB
  ON PPEB.`ID` = PPEPB.`POEN_ID` AND PPEPB.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ADD_ONS_BV AS PPAOB
  ON PPEPB.`ID` = PPAOB.`POEP_ID` AND PPAOB.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ADD_ONS_BV AS PAB
  ON PPAOB.`ADDO_ID` = PAB.`ID` AND PAB.is_deleted = 'N'
WHERE
  PPEB.is_deleted = 'N' AND PAB.`CODE` = 'DAY_1_PED'
"""), ['POLI_ID', 'ped_flag'])
    df_row19 = talend_schema(df_row19, [('POLI_ID', 'BigDecimal'), ('ped_flag', 'String')])
    # --- tPostgresqlInput tDBInput_2 (ENROLLMENT_PRODUCTS)
    df_row2 = by_position(read_sql(f"""
SELECT DISTINCT
  a.`POLI_ID`,
  c.`PRODUCT_ID` AS product_code,
  C.`CODE` AS name_of_the_product,
  C.`DESCR` AS plan_variant
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS b
  ON a.`ID` = b.`POEN_ID` AND b.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS C
  ON b.`ENPR_ID` = c.`ID` AND c.is_deleted = 'N'
WHERE
  a.is_deleted = 'N'
"""), ['POLI_ID', 'product_code', 'name_of_the_product', 'plan_variant'])
    df_row2 = talend_schema(df_row2, [('POLI_ID', 'BigDecimal'), ('product_code', 'String'), ('name_of_the_product', 'String'), ('plan_variant', 'String')])
    # --- tPostgresqlInput tDBInput_3 (eldest_member_age)
    df_row7 = by_position(read_sql(f"""
SELECT
  `PE`.`POLI_ID`,
  MAX(CAST(`PE`.`AGE` AS DECIMAL)) AS eldest_member_age
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
  ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
/* WHERE \"PE\".\"POLI_ID\"='5667342890614' */
GROUP BY
  `PE`.`POLI_ID`
"""), ['POLI_ID', 'eldest_member_age'])
    df_row7 = talend_schema(df_row7, [('POLI_ID', 'BigDecimal'), ('eldest_member_age', 'Integer')])
    # --- tPostgresqlInput tDBInput_4 (POL_POLICIES_BV)
    df_row1 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    `ID`,
    `CODE`,
    CASE
      WHEN COALESCE(`RENEWAL_VERSION`, 0) > 0
      THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
      ELSE CAST(`APPLICATION_ID` AS STRING)
    END AS application_id,
    CAST(`APPLICATION_ID` AS STRING) AS application_number,
    `PLAN_NAME` AS product_desc,
    `POLICY_FREQUENCY_DESCR` AS payment_frequency,
    `POLICY_TERM` AS policy_tenure,
    `CREATION_DATE` AS create_datetime_src,
    `LAST_UPDATED_DATE` AS upd_datetime_src,
    `IS_ACH_SIOPTED_DESCR` AS si_mandate,
    `ROOM_RENT_MODIFICATION` AS room_rent,
    `RENEWAL_VERSION`,
    ROW_NUMBER() OVER (
      PARTITION BY `CODE`
      ORDER BY CASE
        WHEN `IND_LAST_APPROVED_VERSION` = 'Y'
        THEN 1
        WHEN `VERSION` = 1
        THEN 2
        ELSE 3
      END NULLS LAST
    ) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
  WHERE
    P.is_deleted = 'N' AND NOT CAST(P.`APPLICATION_ID` AS STRING) IN (99999999999999)
) AS `AB`
WHERE
  `RN` = 1
"""), ['ID', 'CODE', 'application_id', 'application_number', 'product_desc', 'payment_frequency', 'policy_tenure', 'create_datetime_src', 'upd_datetime_src', 'si_mandate', 'room_rent', 'RENEWAL_VERSION', 'RN'])
    df_row1 = talend_schema(df_row1, [('ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('application_id', 'String'), ('application_number', 'String'), ('product_desc', 'String'), ('payment_frequency', 'String'), ('policy_tenure', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('si_mandate', 'String'), ('room_rent', 'String'), ('RENEWAL_VERSION', 'BigDecimal'), ('RN', 'Integer')])
    # --- tPostgresqlInput tDBInput_5 (proposor_age)
    df_row8 = by_position(read_sql(f"""
WITH `ACTIVE_CONTR_PERIOD` AS (
  SELECT
    `POLI_ID`,
    `START_DATE`,
    `END_DATE`
  FROM (
    SELECT
      `POLI_ID`,
      `START_DATE`,
      `END_DATE`,
      ROW_NUMBER() OVER (PARTITION BY `POLI_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_CONTR_PERIODS_BV
    WHERE
      (
        `END_DATE` IS NULL OR CURRENT_DATE <= `END_DATE`
      ) AND is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
)
SELECT
  a.`POLI_ID`,
  b.`DATE_OF_BIRTH`,
  c.`START_DATE`,
  (
    CASE
      WHEN c.`START_DATE` >= b.`DATE_OF_BIRTH`
      THEN YEAR(c.`START_DATE`) - YEAR(b.`DATE_OF_BIRTH`) - CASE
        WHEN DATE_FORMAT(c.`START_DATE`, 'MMddHHmmss') < DATE_FORMAT(b.`DATE_OF_BIRTH`, 'MMddHHmmss')
        THEN 1
        ELSE 0
      END
      ELSE -(
        YEAR(b.`DATE_OF_BIRTH`) - YEAR(c.`START_DATE`) - CASE
          WHEN DATE_FORMAT(b.`DATE_OF_BIRTH`, 'MMddHHmmss') < DATE_FORMAT(c.`START_DATE`, 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
      )
    END
  ) AS proposor_age
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS b
  ON a.`RELA_ID_PERS` = b.`ID` AND b.is_deleted = 'N'
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS c
  ON a.`POLI_ID` = c.`POLI_ID`
WHERE
  a.is_deleted = 'N' /* AND a.\"POLI_ID\"='5667342890614' */
"""), ['POLI_ID', 'DATE_OF_BIRTH', 'START_DATE', 'proposor_age'])
    df_row8 = talend_schema(df_row8, [('POLI_ID', 'BigDecimal'), ('DATE_OF_BIRTH', 'Date'), ('START_DATE', 'Date'), ('proposor_age', 'Integer')])
    # --- tPostgresqlInput tDBInput_6 (SUM_INSURED)
    df_row11 = by_position(read_sql(f"""
WITH `POL_VERSION` AS (
  SELECT
    `POL_POLICIES_BV`.`ID`,
    `POL_POLICIES_BV`.`CODE`,
    ROW_NUMBER() OVER (
      PARTITION BY `POL_POLICIES_BV`.`CODE`
      ORDER BY (
        CASE
          WHEN `POL_POLICIES_BV`.`IND_LAST_APPROVED_VERSION` = CAST('Y' AS STRING)
          THEN 1
          WHEN `POL_POLICIES_BV`.`VERSION` = CAST('1' AS DECIMAL)
          THEN 2
          ELSE 3
        END
      ) NULLS LAST
    ) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    `POL_POLICIES_BV`.is_deleted = 'N'
    AND NOT `POL_POLICIES_BV`.`APPLICATION_ID` IN (99999999999999)
), `POL_POLICY_ENROLLMENTS_BV` AS (
  SELECT
    *
  FROM (
    SELECT
      `ID`,
      `POLI_ID`,
      ROW_NUMBER() OVER (PARTITION BY `POLI_ID` ORDER BY `LAST_UPDATED_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV
    WHERE
      is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
)
SELECT
  pol.`CODE`,
  d.`AMOUNT` AS `SUM_INSURED`,
  d.`AMOUNT` AS `floater_sum_insured`
FROM `POL_VERSION` AS pol
LEFT JOIN `POL_POLICY_ENROLLMENTS_BV` AS b
  ON pol.`ID` = b.`POLI_ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS c
  ON b.`ID` = c.`POEN_ID` AND c.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS d
  ON c.`ID` = d.`POEP_ID`
  AND d.`PARA_ID` = CAST('215689595' AS DECIMAL)
  AND d.is_deleted = 'N'
WHERE
  pol.`RN` = 1
"""), ['CODE', 'SUM_INSURED', 'floater_sum_insured'])
    df_row11 = talend_schema(df_row11, [('CODE', 'BigDecimal'), ('SUM_INSURED', 'BigDecimal'), ('floater_sum_insured', 'BigDecimal')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row2.POLI_ID")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row7.POLI_ID")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row8.POLI_ID")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.CODE")).eqNullSafe(F.col("row11.CODE")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['DM_RIDER'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_number")).eqNullSafe(F.col("row18.DM_RIDER")), 'left')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row19.POLI_ID")), 'left')
    df_out1 = _m.select(
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.product_desc").alias('product_desc'),
    F.col("row1.payment_frequency").alias('payment_frequency'),
    F.col("row1.policy_tenure").alias('policy_tenure'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row2.product_code").alias('product_code'),
    F.col("row7.eldest_member_age").alias('eldest_member_age'),
    F.col("row8.START_DATE").alias('policy_start_date'),
    F.col("row8.proposor_age").alias('proposor_age'),
    F.col("row11.SUM_INSURED").alias('individual_sum_insured'),
    F.lit('NA').alias('plan_id'),
    F.lit('OHI').alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row2.name_of_the_product").alias('name_of_the_product'),
    F.col("row2.name_of_the_product").alias('product_genre'),
    F.col("row1.si_mandate").alias('si_mandate'),
    F.col("row2.plan_variant").alias('plan_variant'),
    F.col("row11.floater_sum_insured").alias('floater_sum_insured'),
    F.col("row1.room_rent").alias('room_rent'),
    F.when((F.col("row18.DM_RIDER").isNotNull() & (~(F.length(TRIM(F.col("row18.DM_RIDER"))) == 0))), F.lit('Y')).otherwise(F.lit('N')).alias('dm_rider'),
    F.col("row1.si_mandate").alias('mandate_type'),
    F.col("row11.SUM_INSURED").alias('member_si'),
    F.when(ISNULL(F.col("row19.ped_flag")), F.lit('')).otherwise(F.lit('Yes')).alias('ped_flag')
)
    # --- tPostgresqlOutput tDBOutput_2 (application_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("product_desc").alias("product_desc"), F.col("payment_frequency").alias("payment_frequency"), F.col("policy_tenure").alias("policy_tenure"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("product_code").alias("product_code"), F.col("eldest_member_age").alias("eldest_member_age"), F.col("policy_start_date").alias("policy_start_date"), F.col("proposor_age").alias("proposor_age"), F.col("individual_sum_insured").alias("individual_sum_insured"), F.col("plan_id").alias("plan_id"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("product_genre").alias("product_genre"), F.col("si_mandate").alias("si_mandate"), F.col("plan_variant").alias("plan_variant"), F.col("floater_sum_insured").alias("floater_sum_insured"), F.col("room_rent").alias("room_rent"), F.col("dm_rider").alias("dm_rider"), F.col("mandate_type").alias("mandate_type"), F.col("member_si").alias("member_si"), F.col("ped_flag").alias("ped_flag")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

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
    `ID` AS base_id,
    `CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    `VERSION` = 1 AND is_deleted = 'N' AND etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND enr.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_CONTR_PERIODS_BV AS enr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND enr.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS ie
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
    ON ie.`ID` = enr.`INSE_ID`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND ie.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS c
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
    ON c.`POEN_ID` = enr.`ID` AND enr.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    c.is_deleted = 'N' AND c.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS ep
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS enr
    ON ep.`ID` = enr.`ENPR_ID`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS eb
    ON eb.`ID` = enr.`POEN_ID`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON eb.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ep.is_deleted = 'N' AND ep.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS d
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS c
    ON d.`POEP_ID` = c.`ID` AND c.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
    ON c.`POEN_ID` = enr.`ID` AND enr.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    d.`PARA_ID` = CAST('215689595' AS DECIMAL)
    AND d.is_deleted = 'N'
    AND d.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS ph
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON ph.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ph.is_deleted = 'N' AND ph.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS rel
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS ph
    ON rel.`ID` = ph.`RELA_ID_PERS` AND ph.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON ph.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    rel.is_deleted = 'N' AND rel.etl_update_date >= '{context.last_load_date}'
)
SELECT
  *
FROM INCREMENTAL_IDS
"""), ['base_id', 'base_code'])
    df_row22 = talend_schema(df_row22, [('base_id', 'BigDecimal'), ('base_code', 'BigDecimal')])
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_application_product_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("base_id").alias("base_id"), F.col("base_code").alias("base_code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_7()  # SUBJOB_OK tDBInput_26 -> tDBInput_7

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
    'POL_POLICY_CONTR_PERIODS_BV',
    'POL_POLICYHOLDERS_BV',
    'REL_RELATIONS_BV',
    'POL_POLICY_ENROLLMENTS_BV ',
    'OHI_INSURABLE_ENTITIES_BV',
    'POL_POLICY_ENROLL_PRODUCTS_BV',
    'POL_ENROLLMENT_PRODUCTS_BV',
    'POL_PARAMETER_VALUES_BV'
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

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_10 (SUM_INSURED)
    df_row15 = by_position(read_sql(f"""
WITH `POL_VERSION` AS (
  SELECT
    `POL_POLICIES_BV`.`ID`,
    `POL_POLICIES_BV`.`CODE`,
    ROW_NUMBER() OVER (
      PARTITION BY `POL_POLICIES_BV`.`CODE`
      ORDER BY (
        CASE
          WHEN `POL_POLICIES_BV`.`IND_LAST_APPROVED_VERSION` = CAST('Y' AS STRING)
          THEN 1
          WHEN `POL_POLICIES_BV`.`VERSION` = CAST('1' AS DECIMAL)
          THEN 2
          ELSE 3
        END
      ) NULLS LAST
    ) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    `POL_POLICIES_BV`.is_deleted = 'N'
    AND NOT `POL_POLICIES_BV`.`APPLICATION_ID` IN (99999999999999)
    AND `CODE` IN (
      SELECT
        base_code
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_product_incremental_id
    )
), `POL_POLICY_ENROLLMENTS_BV` AS (
  SELECT
    *
  FROM (
    SELECT
      `ID`,
      `POLI_ID`,
      ROW_NUMBER() OVER (PARTITION BY `POLI_ID` ORDER BY `LAST_UPDATED_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV
    WHERE
      is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
)
SELECT
  pol.`CODE`,
  d.`AMOUNT` AS `SUM_INSURED`,
  d.`AMOUNT` AS `floater_sum_insured`
FROM `POL_VERSION` AS pol
LEFT JOIN `POL_POLICY_ENROLLMENTS_BV` AS b
  ON pol.`ID` = b.`POLI_ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS c
  ON b.`ID` = c.`POEN_ID` AND c.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS d
  ON c.`ID` = d.`POEP_ID`
  AND d.`PARA_ID` = CAST('215689595' AS DECIMAL)
  AND d.is_deleted = 'N'
WHERE
  pol.`RN` = 1
"""), ['CODE', 'SUM_INSURED', 'floater_sum_insured'])
    df_row15 = talend_schema(df_row15, [('CODE', 'BigDecimal'), ('SUM_INSURED', 'BigDecimal'), ('floater_sum_insured', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_11 (DM_RIDER)
    df_row16 = by_position(read_sql(f"""
SELECT DISTINCT
  a.`POLI_ID`,
  c.`PRODUCT_ID` AS product_code,
  C.`CODE` AS name_of_the_product,
  C.`DESCR` AS plan_variant
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS b
  ON a.`ID` = b.`POEN_ID` AND b.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS C
  ON b.`ENPR_ID` = c.`ID` AND c.is_deleted = 'N'
WHERE
  a.is_deleted = 'N'
  AND a.`POLI_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_product_incremental_id
  )
"""), ['POLI_ID', 'product_code', 'name_of_the_product', 'plan_variant'])
    df_row16 = talend_schema(df_row16, [('POLI_ID', 'BigDecimal'), ('product_code', 'String'), ('name_of_the_product', 'String'), ('plan_variant', 'String')])
    # --- tPostgresqlInput tDBInput_12 (DM_RIDER)
    df_row17 = by_position(read_sql(f"""
SELECT DISTINCT
  PEPB.`CODE` AS `DM_RIDER`,
  A.`APPLICATION_ID` AS `APPLICATION_ID`
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS A
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS B
  ON A.`ID` = B.`POLI_ID` AND B.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS C
  ON B.`INSE_ID` = C.`ID` AND C.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS D
  ON C.`CODE` = D.`CODE` AND D.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS PPEPB
  ON B.`ID` = PPEPB.`POEN_ID` AND PPEPB.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS PEPB
  ON PEPB.`ID` = PPEPB.`ENPR_ID` AND PEPB.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS PPVB
  ON PPEPB.`ID` = PPVB.`POEP_ID` AND PPVB.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_ALIASES_BV AS PPAB
  ON PPAB.`ID` = PPVB.`PARA_ID` AND PPAB.is_deleted = 'N'
WHERE
  PPAB.`CODE` = 'DM_ANNUAL_LIMIT'
  AND A.is_deleted = 'N'
  AND A.`ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_product_incremental_id
  )
"""), ['DM_RIDER', 'APPLICATION_ID'])
    df_row17 = talend_schema(df_row17, [('DM_RIDER', 'String'), ('APPLICATION_ID', 'String')])
    # --- tPostgresqlInput tDBInput_15
    df_row20 = by_position(read_sql(f"""
SELECT DISTINCT
  PPEB.`POLI_ID`,
  PAB.`CODE` AS ped_flag
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PPEB
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS PPEPB
  ON PPEB.`ID` = PPEPB.`POEN_ID` AND PPEPB.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ADD_ONS_BV AS PPAOB
  ON PPEPB.`ID` = PPAOB.`POEP_ID` AND PPAOB.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ADD_ONS_BV AS PAB
  ON PPAOB.`ADDO_ID` = PAB.`ID` AND PAB.is_deleted = 'N'
WHERE
  PPEB.is_deleted = 'N'
  AND PAB.`CODE` = 'DAY_1_PED'
  AND PPEB.`POLI_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_product_incremental_id
  )
"""), ['POLI_ID', 'ped_flag'])
    df_row20 = talend_schema(df_row20, [('POLI_ID', 'BigDecimal'), ('ped_flag', 'String')])
    # --- tPostgresqlInput tDBInput_7 (POL_POLICIES_BV)
    df_row12 = by_position(read_sql(f"""
WITH `POL_POLICIES_DERIVED` AS (
  SELECT
    *,
    CASE
      WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
      THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
      ELSE CAST(`APPLICATION_ID` AS STRING)
    END AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
), `POL_POLICIES_BASE` AS (
  SELECT
    `DERIVED_APPLICATION_ID`,
    MIN(`VERSION`) AS `MIN_VERSION`
  FROM `POL_POLICIES_DERIVED`
  WHERE
    NOT CAST(`APPLICATION_ID` AS STRING) IN (99999999999999)
  GROUP BY
    `DERIVED_APPLICATION_ID`
)
SELECT
  P.`ID`,
  P.`CODE`,
  P.`DERIVED_APPLICATION_ID` AS application_id,
  CAST(P.`APPLICATION_ID` AS STRING) AS application_number,
  P.`PLAN_NAME` AS product_desc,
  P.`POLICY_FREQUENCY_DESCR` AS payment_frequency,
  P.`POLICY_TERM` AS policy_tenure,
  P.`CREATION_DATE` AS create_datetime_src,
  P.`LAST_UPDATED_DATE` AS upd_datetime_src,
  P.`IS_ACH_SIOPTED_DESCR` AS si_mandate,
  P.`ROOM_RENT_MODIFICATION` AS room_rent,
  P.`RENEWAL_VERSION`
FROM `POL_POLICIES_DERIVED` AS P
INNER JOIN `POL_POLICIES_BASE` AS BASE
  ON P.`DERIVED_APPLICATION_ID` = BASE.`DERIVED_APPLICATION_ID`
  AND P.`VERSION` = BASE.`MIN_VERSION`
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_product_incremental_id AS b
  ON P.`ID` = b.base_id
WHERE
  NOT CAST(P.`APPLICATION_ID` AS STRING) IN (99999999999999)
"""), ['ID', 'CODE', 'application_id', 'application_number', 'product_desc', 'payment_frequency', 'policy_tenure', 'create_datetime_src', 'upd_datetime_src', 'si_mandate', 'room_rent', 'RENEWAL_VERSION', 'RN'])
    df_row12 = talend_schema(df_row12, [('ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('application_id', 'String'), ('application_number', 'String'), ('product_desc', 'String'), ('payment_frequency', 'String'), ('policy_tenure', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('si_mandate', 'String'), ('room_rent', 'String'), ('RENEWAL_VERSION', 'BigDecimal'), ('RN', 'Integer')])
    # --- tPostgresqlInput tDBInput_8 (proposor_age)
    df_row13 = by_position(read_sql(f"""
WITH `ACTIVE_CONTR_PERIOD` AS (
  SELECT
    `POLI_ID`,
    `START_DATE`,
    `END_DATE`
  FROM (
    SELECT
      `POLI_ID`,
      `START_DATE`,
      `END_DATE`,
      ROW_NUMBER() OVER (PARTITION BY `POLI_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_CONTR_PERIODS_BV
    WHERE
      (
        `END_DATE` IS NULL OR CURRENT_DATE <= `END_DATE`
      )
      AND is_deleted = 'N'
      AND `POLI_ID` IN (
        SELECT
          base_id
        FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_product_incremental_id
      )
  ) AS `AB`
  WHERE
    `RN` = 1
)
SELECT
  a.`POLI_ID`,
  b.`DATE_OF_BIRTH`,
  c.`START_DATE`,
  (
    CASE
      WHEN c.`START_DATE` >= b.`DATE_OF_BIRTH`
      THEN YEAR(c.`START_DATE`) - YEAR(b.`DATE_OF_BIRTH`) - CASE
        WHEN DATE_FORMAT(c.`START_DATE`, 'MMddHHmmss') < DATE_FORMAT(b.`DATE_OF_BIRTH`, 'MMddHHmmss')
        THEN 1
        ELSE 0
      END
      ELSE -(
        YEAR(b.`DATE_OF_BIRTH`) - YEAR(c.`START_DATE`) - CASE
          WHEN DATE_FORMAT(b.`DATE_OF_BIRTH`, 'MMddHHmmss') < DATE_FORMAT(c.`START_DATE`, 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
      )
    END
  ) AS proposor_age
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS b
  ON a.`RELA_ID_PERS` = b.`ID` AND b.is_deleted = 'N'
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS c
  ON a.`POLI_ID` = c.`POLI_ID`
WHERE
  a.is_deleted = 'N'
  AND a.`POLI_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_product_incremental_id
  )
"""), ['POLI_ID', 'DATE_OF_BIRTH', 'START_DATE', 'proposor_age'])
    df_row13 = talend_schema(df_row13, [('POLI_ID', 'BigDecimal'), ('DATE_OF_BIRTH', 'Date'), ('START_DATE', 'Date'), ('proposor_age', 'Integer')])
    # --- tPostgresqlInput tDBInput_9 (eldest_member_age)
    df_row14 = by_position(read_sql(f"""
SELECT
  `PE`.`POLI_ID`,
  MAX(CAST(`PE`.`AGE` AS DECIMAL)) AS eldest_member_age
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
  ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
WHERE
  `PE`.`POLI_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_product_incremental_id
  )
GROUP BY
  `PE`.`POLI_ID`
"""), ['POLI_ID', 'eldest_member_age'])
    df_row14 = talend_schema(df_row14, [('POLI_ID', 'BigDecimal'), ('eldest_member_age', 'Integer')])
    # --- tMap tMap_3
    _m = df_row12.alias('row12')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row12.ID")).eqNullSafe(F.col("row16.POLI_ID")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row12.ID")).eqNullSafe(F.col("row14.POLI_ID")), 'left')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row12.ID")).eqNullSafe(F.col("row13.POLI_ID")), 'left')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row12.CODE")).eqNullSafe(F.col("row15.CODE")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when((F.col("row12.RENEWAL_VERSION").isNotNull() & (jcompare_col(F.col("row12.RENEWAL_VERSION"), F.lit(Decimal(0))) > F.lit(0))), concat_java(concat_java(F.col("row12.application_number"), F.lit('_')), F.col("row12.RENEWAL_VERSION"))).otherwise(F.col("row12.application_number"))).eqNullSafe(F.col("row17.APPLICATION_ID")), 'left')
    _lk = df_row20.alias('row20')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row12.ID")).eqNullSafe(F.col("row20.POLI_ID")), 'left')
    df_copyOfout1_0 = _m.select(
    F.col("row12.application_id").alias('application_id'),
    F.col("row12.application_number").alias('application_number'),
    F.col("row12.product_desc").alias('product_desc'),
    F.col("row12.payment_frequency").alias('payment_frequency'),
    F.col("row12.policy_tenure").alias('policy_tenure'),
    F.col("row12.create_datetime_src").alias('create_datetime_src'),
    F.col("row12.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row16.product_code").alias('product_code'),
    F.col("row14.eldest_member_age").alias('eldest_member_age'),
    F.col("row13.START_DATE").alias('policy_start_date'),
    F.col("row13.proposor_age").alias('proposor_age'),
    F.col("row15.SUM_INSURED").alias('individual_sum_insured'),
    F.lit('NA').alias('plan_id'),
    F.lit('OHI').alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row16.name_of_the_product").alias('name_of_the_product'),
    F.col("row16.name_of_the_product").alias('product_genre'),
    F.col("row12.si_mandate").alias('si_mandate'),
    F.col("row16.plan_variant").alias('plan_variant'),
    F.col("row15.floater_sum_insured").alias('floater_sum_insured'),
    F.col("row12.room_rent").alias('room_rent'),
    F.when((F.col("row17.DM_RIDER").isNotNull() & (~(F.length(TRIM(F.col("row17.DM_RIDER"))) == 0))), F.lit('Y')).otherwise(F.lit('N')).alias('dm_rider'),
    F.col("row12.si_mandate").alias('mandate_type'),
    F.col("row15.SUM_INSURED").alias('member_si'),
    F.when(ISNULL(F.col("row20.ped_flag")), F.lit('')).otherwise(F.lit('Yes')).alias('ped_flag')
)
    # --- tPostgresqlOutput tDBOutput_8 (application_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1_0.select(F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("product_desc").alias("product_desc"), F.col("payment_frequency").alias("payment_frequency"), F.col("policy_tenure").alias("policy_tenure"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("product_code").alias("product_code"), F.col("eldest_member_age").alias("eldest_member_age"), F.col("policy_start_date").alias("policy_start_date"), F.col("proposor_age").alias("proposor_age"), F.col("individual_sum_insured").alias("individual_sum_insured"), F.col("plan_id").alias("plan_id"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("product_genre").alias("product_genre"), F.col("si_mandate").alias("si_mandate"), F.col("plan_variant").alias("plan_variant"), F.col("floater_sum_insured").alias("floater_sum_insured"), F.col("room_rent").alias("room_rent"), F.col("dm_rider").alias("dm_rider"), F.col("mandate_type").alias("mandate_type"), F.col("member_si").alias("member_si"), F.col("ped_flag").alias("ped_flag")), _t, 'UPDATE_OR_INSERT', keys=['application_id'])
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
