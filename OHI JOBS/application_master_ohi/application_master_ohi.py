# Databricks notebook source
# Translated from Talend job application_master_ohi 4.5 (OHI JOBS/application_master_ohi/process/application_master_ohi_4.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'application_master_ohi'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'dbclass': 'String',
 'dbdatabase': 'String',
 'dbdriver': 'String',
 'dbport': 'String',
 'dbschema': 'String',
 'dbserver': 'String',
 'dbservicename': 'String',
 'dbusername': 'String',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'javaurl': 'String',
 'saltkey': 'String',
 'secretkey': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbport': 'String',
 'targetdbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'toemail': 'String',
 'last_load_date': 'String',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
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
 'dbdriver': None,
 'dbport': None,
 'dbschema': None,
 'dbserver': None,
 'dbservicename': None,
 'dbusername': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'javaurl': None,
 'saltkey': None,
 'secretkey': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'consultant.surajvishwakarma@nivabupa.com',
 'last_load_date': None,
 'load_from_date': None,
 'source_system': 'OHI_POLICY',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'OHI_POLICY',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'table_name': None,
 'target_table_name': 'application_master',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_ohi_login_data.csv"',
 'environment': 'prod',
 'last_load_date_main': None}  # non-secret values from the Talend context file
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
) AS ab /* select '2025-08-20 00:00:00' as last_load_date */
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

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_10 (agent_to_channel_temp)
    df_row1 = by_position(read_sql(f"""
SELECT DISTINCT
  UPPER(TRIM(agent_code)) AS agent_code,
  UPPER(TRIM(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
"""), ['agent_code', 'sub_channel_id'])
    df_row1 = talend_schema(df_row1, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_11 (employee_master)
    df_row2 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(employee_code)) AS employee_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'sub_channel_id'])
    df_row2 = talend_schema(df_row2, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_12 (channel_master)
    df_channel = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_channel = talend_schema(df_channel, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_13 (ENROLLMENTS)
    df_row7 = by_position(read_sql(f"""
SELECT DISTINCT
  `ENR`.`POLI_ID`,
  `EP`.`PREVIOUS_INSURER` AS prev_insurer_name,
  `EP`.`POLICY_START_DATE` AS first_policy_start_date
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `ENR`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV AS `EP`
  ON `ENR`.`ID` = `EP`.`BASE_TABLE_ID` AND `EP`.is_deleted = 'N'
WHERE
  `ENR`.is_deleted = 'N'
  AND EXISTS(
    SELECT
      1
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS `P_1`
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE_1`
      ON `P_1`.`OLDEST_MEMBER_ON_POLICY` = `IE_1`.`CODE` AND `IE_1`.is_deleted = 'N'
    WHERE
      `ENR`.`POLI_ID` = `P_1`.`ID`
      AND `ENR`.`INSE_ID` = `IE_1`.`ID`
      AND `P_1`.is_deleted = 'N'
  )
"""), ['POLI_ID', 'prev_insurer_name', 'first_policy_start_date'])
    df_row7 = talend_schema(df_row7, [('POLI_ID', 'BigDecimal'), ('prev_insurer_name', 'String'), ('first_policy_start_date', 'Date')])
    # --- tPostgresqlInput tDBInput_2 (MAIN_AGENTDETAIL)
    df_AGENTDETAIL = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `AGENT_CODE`,
  `AM_RM_CODE`,
  `AM_RM_NAME`,
  `TELESALES_CODE`,
  `TELESALES_NAME`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `START_DATE`,
    `AGENT_CODE`,
    `AM_RM_CODE`,
    `AM_RM_NAME`,
    `TELESALES_CODE`,
    `TELESALES_NAME`,
    ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV
  WHERE
    (
      CAST(`END_DATE` AS DATE) IS NULL OR CURRENT_DATE <= CAST(`END_DATE` AS DATE)
    )
    AND is_deleted = 'N'
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'AM_RM_CODE', 'AM_RM_NAME', 'TELESALES_CODE', 'TELESALES_NAME'])
    df_AGENTDETAIL = talend_schema(df_AGENTDETAIL, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('AM_RM_CODE', 'String'), ('AM_RM_NAME', 'String'), ('TELESALES_CODE', 'String'), ('TELESALES_NAME', 'String')])
    # --- tPostgresqlInput tDBInput_28 (FIN_REGISTRATIONS_BV)
    df_row24 = by_position(read_sql(f"""
SELECT
  `APPLICATION_ID`,
  `PAPER_REMITTANCE_CODE` AS instrument_no,
  `BANK_ACCOUNT_NUMBER` AS instrument_bank_account_no
FROM (
  SELECT
    CAST(`APPLICATION_ID` AS STRING),
    `PAPER_REMITTANCE_CODE`,
    CAST(`BANK_ACCOUNT_NUMBER` AS STRING),
    ROW_NUMBER() OVER (PARTITION BY `APPLICATION_ID` ORDER BY `LAST_UPDATED_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_REGISTRATIONS_BV
  WHERE
    is_deleted = 'N'
) AS `AB`
WHERE
  `RN` = 1
"""), ['APPLICATION_ID', 'instrument_no', 'instrument_bank_account_no'])
    df_row24 = talend_schema(df_row24, [('APPLICATION_ID', 'String'), ('instrument_no', 'String'), ('instrument_bank_account_no', 'String')])
    # --- tPostgresqlInput tDBInput_3 (MAIN_BANCADET)
    df_BANCADET = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `AGENT_CODE`,
  `LG_CODE`,
  `LG_NAME`,
  `SP_CODE`,
  `SP_NAME`,
  `BRANCH_NAME`,
  `BRANCH_CODE`,
  `BANK_CUSTOMER_ID`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `START_DATE`,
    `AGENT_CODE`,
    `LG_CODE`,
    `LG_NAME`,
    `SP_CODE`,
    `SP_NAME`,
    `BRANCH_NAME`,
    `BRANCH_CODE`,
    `BANK_CUSTOMER_ID`,
    ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV
  WHERE
    (
      CAST(`END_DATE` AS DATE) IS NULL OR CURRENT_DATE <= CAST(`END_DATE` AS DATE)
    )
    AND is_deleted = 'N'
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'LG_CODE', 'LG_NAME', 'SP_CODE', 'SP_NAME', 'BRANCH_NAME', 'BRANCH_CODE', 'BANK_CUSTOMER_ID'])
    df_BANCADET = talend_schema(df_BANCADET, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('LG_CODE', 'String'), ('LG_NAME', 'String'), ('SP_CODE', 'String'), ('SP_NAME', 'String'), ('BRANCH_NAME', 'String'), ('BRANCH_CODE', 'String'), ('BANK_CUSTOMER_ID', 'String')])
    # --- tPostgresqlInput tDBInput_31
    df_row27 = by_position(read_sql(f"""
SELECT
  CAST(A.`APPLICATION_ID` AS STRING),
  COUNT(*) AS cnt
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS A
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS B
  ON A.`GID` = B.`POLICY_GID` AND B.is_deleted = 'N'
LEFT OUTER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV AS C
  ON B.`ID` = C.`BASE_TABLE_ID` AND C.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV AS e
  ON B.`ID` = e.`BASE_TABLE_ID` AND e.is_deleted = 'N'
WHERE
  C.`EVENT_CODES` = 'CORR-CASE-CD'
  AND e.`EXC_STATUS_DESCR` <> 'Cleared'
  AND A.is_deleted = 'N'
GROUP BY
  (
    A.`APPLICATION_ID`
  )
ORDER BY
  (
    A.`APPLICATION_ID`
  ) NULLS LAST
"""), ['APPLICATION_ID', 'cnt'])
    df_row27 = talend_schema(df_row27, [('APPLICATION_ID', 'String'), ('cnt', 'Integer')])
    # --- tPostgresqlInput tDBInput_32 (PAS_PRODUCTS_BV)
    df_row28 = by_position(read_sql(f"""
SELECT
  EP.`ID`,
  PP.`CODE` AS product_name
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS EP
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLL_PRODUCT_DETAILS_BV AS EPD
  ON EPD.`ENPR_ID` = EP.`ID` AND EPD.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.PAS_PRODUCTS_BV AS PP
  ON PP.`ID` = EPD.`PROD_ID` AND PP.is_deleted = 'N'
WHERE
  EP.is_deleted = 'N'
"""), ['ID', 'product_name'])
    df_row28 = talend_schema(df_row28, [('ID', 'BigDecimal'), ('product_name', 'String')])
    # --- tPostgresqlInput tDBInput_35 (POL_ATTACHED_POLICY_DATA_BV)
    df_row31 = by_position(read_sql(f"""
WITH `BASE_POLICIES` AS (
  SELECT
    `ID`,
    `CODE`,
    `APPLICATION_ID`,
    `GID`,
    `IND_LAST_APPROVED_VERSION`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    `VERSION` = 1 AND is_deleted = 'N'
), `POL_VERSION` AS (
  SELECT
    `ID`,
    `CODE`,
    `APPLICATION_ID`,
    `GID`,
    `STATUS`,
    `VERSION`,
    `IND_LAST_APPROVED_VERSION`,
    `POLICY_NUMBER`,
    `LAST_UPDATED_DATE`
  FROM (
    SELECT
      *,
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
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
), `ACTIVE_CONTR_PERIOD` AS (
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
), `APP_WF` AS (
  SELECT
    `CURRENT_QC_BUCKET_DESCR`,
    `PREVIOUS_BUCKET_DESCR`,
    `POLICY_GID`,
    `ID`,
    `TIMESTAMP`,
    `TURNAROUND_TIME`
  FROM (
    SELECT
      `A`.`CURRENT_QC_BUCKET_DESCR`,
      `A`.`PREVIOUS_BUCKET_DESCR`,
      `A`.`POLICY_GID`,
      `A`.`ID`,
      `B`.`TIMESTAMP`,
      `B`.`TURNAROUND_TIME`,
      ROW_NUMBER() OVER (PARTITION BY `B`.`BASE_TABLE_ID` ORDER BY `B`.`TIMESTAMP` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS `A`
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV AS `B`
      ON `A`.`ID` = `B`.`BASE_TABLE_ID` AND `B`.is_deleted = 'N'
    WHERE
      `A`.is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
)
SELECT DISTINCT
  `PV`.`CODE`,
  CAST(`PV`.`APPLICATION_ID` AS STRING),
  CAST(`PV`.`POLICY_NUMBER` AS STRING),
  `PV`.`IND_LAST_APPROVED_VERSION`,
  `PV`.`LAST_UPDATED_DATE`,
  `APP_WF`.`CURRENT_QC_BUCKET_DESCR` AS application_status,
  `APP_WF`.`PREVIOUS_BUCKET_DESCR`,
  `APP_WF`.`TIMESTAMP` AS `CURRENT_QC_BUCKET_TIME`,
  `APP_WF`.`TURNAROUND_TIME` AS `QC_TAT`
FROM `BASE_POLICIES` AS `P`
LEFT JOIN `POL_VERSION` AS `PV`
  ON `PV`.`CODE` = `P`.`CODE`
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS `CONTRP`
  ON `CONTRP`.`POLI_ID` = `PV`.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_EMIRECORD_BV AS `EMI`
  ON `EMI`.`BASE_TABLE_ID` = `PV`.`ID` AND `EMI`.is_deleted = 'N'
LEFT JOIN `APP_WF`
  ON `APP_WF`.`POLICY_GID` = `PV`.`GID`
"""), ['CODE', 'APPLICATION_ID', 'POLICY_NUMBER', 'IND_LAST_APPROVED_VERSION', 'LAST_UPDATED_DATE', 'application_status', 'PREVIOUS_BUCKET_DESCR', 'CURRENT_QC_BUCKET_TIME', 'QC_TAT'])
    df_row31 = talend_schema(df_row31, [('CODE', 'BigDecimal'), ('APPLICATION_ID', 'String'), ('POLICY_NUMBER', 'String'), ('IND_LAST_APPROVED_VERSION', 'String'), ('LAST_UPDATED_DATE', 'Date'), ('application_status', 'String'), ('PREVIOUS_BUCKET_DESCR', 'String'), ('CURRENT_QC_BUCKET_TIME', 'Date'), ('QC_TAT', 'String')])
    # --- tPostgresqlInput tDBInput_4 (POL_POLICIES_BV)
    df_PV = by_position(read_sql(f"""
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
    NOT CAST(`APPLICATION_ID` AS STRING) IN ('99999999999999')
  GROUP BY
    `DERIVED_APPLICATION_ID`
), `POL_POLICIES_BV_LATEST` AS (
  SELECT
    `PD`.`ID`,
    `PD`.`CODE`,
    `PD`.`DERIVED_APPLICATION_ID`,
    `PD`.`SOURCING_PREMIUM_AMOUNT`,
    `PD`.`PAYMENT_AMOUNT`,
    `PD`.`TOTAL_PREM_INC_PED`,
    `PD`.`UW_CALC_PREMIUM_AMOUNT`,
    `PD`.`PREMIUM_AMOUNT`,
    `PD`.`POLICY_SUB_STATUS`,
    ROW_NUMBER() OVER (
      PARTITION BY `PD`.`DERIVED_APPLICATION_ID`
      ORDER BY CASE
        WHEN `PD`.`STATUS` = 'APPROVED'
        THEN 1
        WHEN `PD`.`VERSION` = `PB`.`MIN_VERSION`
        THEN 2
        ELSE 3
      END NULLS LAST, `PD`.`VERSION` DESC NULLS FIRST
    ) AS `RN`
  FROM `POL_POLICIES_DERIVED` AS `PD`
  JOIN `POL_POLICIES_BASE` AS `PB`
    ON `PD`.`DERIVED_APPLICATION_ID` = `PB`.`DERIVED_APPLICATION_ID`
), `POL_ENROL` AS (
  SELECT
    `POLI_ID`,
    SUM(CAST(`DAY_1_PED_LOADING_AMOUNT` AS DECIMAL)) AS `DAY_1_PED_LOADING_AMOUNT`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV
  WHERE
    is_deleted = 'N'
  GROUP BY
    `POLI_ID`
), `EMI_AGG` AS (
  SELECT
    pd.`DERIVED_APPLICATION_ID`,
    MAX(emi.`EMI_PROVIDER_NAME`) AS `EMI_PROVIDER_NAME`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_EMIRECORD_BV AS emi
  JOIN `POL_POLICIES_DERIVED` AS pd
    ON pd.`ID` = emi.`BASE_TABLE_ID`
  WHERE
    emi.is_deleted = 'N'
  GROUP BY
    pd.`DERIVED_APPLICATION_ID`
)
SELECT
  `L`.`ID`,
  `L`.`CODE`,
  `P`.`DERIVED_APPLICATION_ID` AS application_id,
  CAST(`P`.`APPLICATION_ID` AS STRING) AS application_number,
  `P`.`DERIVED_APPLICATION_ID` AS application_form_id,
  CAST(`P`.`BRANCH` AS STRING) AS i_branch_code,
  `P`.`BRANCH_DESCR` AS i_branch_name,
  `P`.`CREATION_DATE` AS application_logged_date,
  `L`.`POLICY_SUB_STATUS` AS application_status,
  CASE
    WHEN `L`.`POLICY_SUB_STATUS` = 'CANCELLED'
    THEN `P`.`LAST_UPDATED_DATE`
    ELSE NULL
  END AS application_cancellation_date,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS master_policynumber,
  `P`.`EPOLICY_CONSENT` AS epolicy_consent,
  `P`.`PORTABILITY_OPTED_DESCR` AS port_flag,
  CAST((
    COALESCE(`P`.`CHILD_COVERED`, 0) + COALESCE(`P`.`ADULTS_COVERED`, 0)
  ) AS INT) AS policy_nol,
  `P`.`LAST_UPDATED_DATE` AS upd_datetime_src,
  `P`.`CREATION_DATE` AS create_datetime_src,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS policy_number,
  CASE WHEN `P`.`UW_REMARK_MESSAGE` IS NULL THEN 'STP' ELSE 'Non-STP' END AS stp_nstp,
  `P`.`CHANNEL_DESCR`,
  `L`.`PREMIUM_AMOUNT`, /* ,EP.\"CODE\"::character varying                         AS product_name */
  `P`.`etl_update_date`,
  CASE
    WHEN `L`.`POLICY_SUB_STATUS` = 'CANCELLED'
    THEN `P`.`SOURCING_PREMIUM_AMOUNT`
    ELSE `L`.`PREMIUM_AMOUNT`
  END AS gross_premium,
  CASE
    WHEN `L`.`POLICY_SUB_STATUS` = 'CANCELLED'
    THEN `P`.`SOURCING_PREMIUM_AMOUNT`
    ELSE `L`.`PREMIUM_AMOUNT`
  END AS net_premium,
  CASE
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9103%'
    THEN sb.`SegmentVertical`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9106%'
    THEN HCCL.`Channel`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '7610%'
    THEN HCCL.`SubChannel`
    ELSE NULL
  END AS sourcing_segment_name,
  CASE
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9103%'
    THEN sb.`Channel`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9106%'
    THEN HCCL.`SubChannel`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '7610%'
    THEN HCCL.`SubSegment`
    ELSE NULL
  END AS sourcing_sub_segment_name,
  `L`.`SOURCING_PREMIUM_AMOUNT` AS sourcing_premium_amount,
  `L`.`PAYMENT_AMOUNT` AS payment_amount,
  `L`.`TOTAL_PREM_INC_PED` AS total_prem_inc_ped,
  `L`.`UW_CALC_PREMIUM_AMOUNT` AS final_premium_amount,
  `POL_ENROL`.`DAY_1_PED_LOADING_AMOUNT` AS day_1_ped_loading_amount,
  CAST(`P`.`RENEWAL_VERSION` AS DECIMAL),
  CASE
    WHEN COALESCE(NULLIF(TRIM(`P`.`RENEWAL_VERSION`), ''), '0') = '0'
    THEN 'new application'
    WHEN CAST(COALESCE(NULLIF(TRIM(`P`.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) >= 1
    THEN 'renewal'
  END AS business_type,
  `EMI_AGG`.`EMI_PROVIDER_NAME` AS emi_provider_name
FROM `POL_POLICIES_DERIVED` AS `P`
INNER JOIN `POL_POLICIES_BASE` AS BASE
  ON `P`.`DERIVED_APPLICATION_ID` = BASE.`DERIVED_APPLICATION_ID`
  AND `P`.`VERSION` = BASE.`MIN_VERSION`
/* INNER JOIN log_db.ohi_application_master_incremental_id b */
/*  ON \"P\".\"ID\" = b.base_id */
LEFT JOIN `POL_POLICIES_BV_LATEST` AS `L`
  ON `P`.`DERIVED_APPLICATION_ID` = `L`.`DERIVED_APPLICATION_ID` AND `L`.`RN` = 1
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy AS BCCP
  ON CAST(`P`.`APPLICATION_ID` AS STRING) = BCCP.`ApplicationNumber`
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_SubChannel AS sb
  ON sb.`id` = BCCP.`SubChannelID`
LEFT JOIN (
  SELECT
    `TSEBDRCode`,
    `SubChannel`,
    `Channel`,
    `SubSegment`,
    `BankVerifierID`,
    `MaxAppNo`,
    CASE WHEN TRIM(`BranchCodeName`) = '' THEN NULL ELSE `BranchCodeName` END AS `BranchCodeName`,
    ROW_NUMBER() OVER (PARTITION BY `MaxAppNo` ORDER BY `CreatedDate` DESC NULLS FIRST) AS `RWN`
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Lead
) AS HCCL
  ON CAST(`P`.`APPLICATION_ID` AS STRING) = HCCL.`MaxAppNo` AND HCCL.`RWN` = 1
LEFT JOIN `POL_ENROL`
  ON `POL_ENROL`.`POLI_ID` = `L`.`ID`
LEFT JOIN `EMI_AGG`
  ON `EMI_AGG`.`DERIVED_APPLICATION_ID` = `P`.`DERIVED_APPLICATION_ID`
"""), ['ID', 'CODE', 'application_id', 'application_number', 'application_form_id', 'i_branch_code', 'i_branch_name', 'application_logged_date', 'application_status', 'application_cancellation_date', 'master_policynumber', 'epolicy_consent', 'port_flag', 'policy_nol', 'upd_datetime_src', 'create_datetime_src', 'policy_number', 'stp_nstp', 'CHANNEL_DESCR', 'PREMIUM_AMOUNT', 'etl_update_date', 'gross_premium', 'net_premium', 'sourcing_segment_name', 'sourcing_sub_segment_name', 'sourcing_premium_amount', 'payment_amount', 'total_prem_inc_ped', 'final_premium_amount', 'day_1_ped_loading_amount', 'RENEWAL_VERSION', 'business_type', 'emi_provider_name'])
    df_PV = talend_schema(df_PV, [('ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('application_id', 'String'), ('application_number', 'String'), ('application_form_id', 'String'), ('i_branch_code', 'String'), ('i_branch_name', 'String'), ('application_logged_date', 'Date'), ('application_status', 'String'), ('application_cancellation_date', 'Date'), ('master_policynumber', 'String'), ('epolicy_consent', 'String'), ('port_flag', 'String'), ('policy_nol', 'Integer'), ('upd_datetime_src', 'Date'), ('create_datetime_src', 'Date'), ('policy_number', 'String'), ('stp_nstp', 'String'), ('CHANNEL_DESCR', 'String'), ('PREMIUM_AMOUNT', 'BigDecimal'), ('etl_update_date', 'Date'), ('gross_premium', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('sourcing_segment_name', 'String'), ('sourcing_sub_segment_name', 'String'), ('sourcing_premium_amount', 'BigDecimal'), ('payment_amount', 'BigDecimal'), ('total_prem_inc_ped', 'BigDecimal'), ('final_premium_amount', 'BigDecimal'), ('day_1_ped_loading_amount', 'BigDecimal'), ('RENEWAL_VERSION', 'BigDecimal'), ('business_type', 'String'), ('emi_provider_name', 'String')])
    # --- tPostgresqlInput tDBInput_5 (POL_AGENTS_BV)
    df_AGENTS_BV = by_position(read_sql(f"""
SELECT DISTINCT
  `AG`.`CODE`,
  (
    `AG`.`FIRST_NAME` || ' ' || `AG`.`MIDDLE_NAME`
  ) AS agent_name
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_AGENTS_BV AS `AG`
WHERE
  is_deleted = 'N'
"""), ['CODE', 'agent_name'])
    df_AGENTS_BV = talend_schema(df_AGENTS_BV, [('CODE', 'String'), ('agent_name', 'String')])
    # --- tPostgresqlInput tDBInput_6 (COVERAGETYPE_BV)
    df_COVERAGETYPE_BV = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `COVERAGE_TYPE_DESCR`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `COVERAGE_TYPE_DESCR`,
    ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_COVERAGETYPE_BV
  WHERE
    (
      CAST(`END_DATE` AS DATE) IS NULL OR CURRENT_DATE <= CAST(`END_DATE` AS DATE)
    )
    AND is_deleted = 'N'
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'COVERAGE_TYPE_DESCR'])
    df_COVERAGETYPE_BV = talend_schema(df_COVERAGETYPE_BV, [('BASE_TABLE_ID', 'BigDecimal'), ('COVERAGE_TYPE_DESCR', 'String')])
    # --- tPostgresqlInput tDBInput_7 (POLICYHOLDERS_BV)
    df_POLICYHOLDERS_BV = by_position(read_sql(f"""
WITH `PH_LATEST` AS (
  SELECT
    `POLI_ID`,
    `RELA_ID_PERS`
  FROM (
    SELECT
      `POLI_ID` AS `POLI_ID`,
      `RELA_ID_PERS` AS `RELA_ID_PERS`,
      ROW_NUMBER() OVER (
        PARTITION BY `POLI_ID`
        ORDER BY `POLI_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV
    WHERE
      is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
)
SELECT DISTINCT
  a.`POLI_ID`,
  b.`CODE` AS customer_id,
  (
    b.`FIRST_NAME` || ' ' || b.`NAME`
  ) AS proposer_name,
  c.`BANK_ACC_NUMBER` AS customer_account_no
FROM `PH_LATEST` AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS b
  ON a.`RELA_ID_PERS` = b.`ID` AND b.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_DR_BANKINFO_BV AS c
  ON b.`ID` = c.`BASE_TABLE_ID` AND c.is_deleted = 'N'
"""), ['POLI_ID', 'customer_id', 'proposer_name', 'customer_account_no'])
    df_POLICYHOLDERS_BV = talend_schema(df_POLICYHOLDERS_BV, [('POLI_ID', 'BigDecimal'), ('customer_id', 'String'), ('proposer_name', 'String'), ('customer_account_no', 'String')])
    # --- tPostgresqlInput tDBInput_8 (SUM_INSURED)
    df_SUM_INSURED = by_position(read_sql(f"""
WITH `POL_POLICIES_DERIVED` AS (
  SELECT
    `ID`,
    `CODE`,
    `VERSION`,
    CASE
      WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
      THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
      ELSE CAST(`APPLICATION_ID` AS STRING)
    END AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N' AND NOT `APPLICATION_ID` IN (99999999999999)
), `POL_VERSION` AS (
  SELECT
    x.`ID`,
    x.`DERIVED_APPLICATION_ID`
  FROM (
    SELECT
      d.*,
      MIN(d.`VERSION`) OVER (PARTITION BY d.`DERIVED_APPLICATION_ID`) AS `MIN_VERSION`
    FROM `POL_POLICIES_DERIVED` AS d
  ) AS x
  WHERE
    x.`VERSION` = x.`MIN_VERSION`
), `ENR_LATEST` AS (
  SELECT
    `ID`,
    `POLI_ID`
  FROM (
    SELECT
      `ID` AS `ID`,
      `POLI_ID` AS `POLI_ID`,
      ROW_NUMBER() OVER (
        PARTITION BY `POLI_ID`
        ORDER BY `POLI_ID` NULLS LAST, `LAST_UPDATED_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV
    WHERE
      is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
), `POEP_LATEST` AS (
  SELECT
    `ID`,
    `POEN_ID`,
    `ENPR_ID`
  FROM (
    SELECT
      `ID` AS `ID`,
      `POEN_ID` AS `POEN_ID`,
      `ENPR_ID` AS `ENPR_ID`,
      ROW_NUMBER() OVER (
        PARTITION BY `POEN_ID`
        ORDER BY `POEN_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV
    WHERE
      is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
), `PARAM_LATEST` AS (
  SELECT
    `POEP_ID`,
    `AMOUNT`
  FROM (
    SELECT
      `POEP_ID` AS `POEP_ID`,
      `AMOUNT` AS `AMOUNT`,
      ROW_NUMBER() OVER (
        PARTITION BY `POEP_ID`
        ORDER BY `POEP_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV
    WHERE
      is_deleted = 'N' AND `PARA_ID` = CAST('215689595' AS DECIMAL)
  ) AS _t
  WHERE
    _row_number = 1
), `PSD_LATEST` AS (
  SELECT
    `BASE_TABLE_ID`,
    `POLICY_SETTLEMENT_DATE`
  FROM (
    SELECT
      `BASE_TABLE_ID` AS `BASE_TABLE_ID`,
      `POLICY_SETTLEMENT_DATE` AS `POLICY_SETTLEMENT_DATE`,
      ROW_NUMBER() OVER (
        PARTITION BY `BASE_TABLE_ID`
        ORDER BY `BASE_TABLE_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV
    WHERE
      is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
)
SELECT
  CAST(pol.`DERIVED_APPLICATION_ID` AS STRING) AS application_id,
  prm.`AMOUNT` AS `SUM_INSURED`,
  psd.`POLICY_SETTLEMENT_DATE`,
  CAST(EP.`CODE` AS STRING) AS product_name
FROM `POL_VERSION` AS pol
LEFT JOIN `ENR_LATEST` AS b
  ON b.`POLI_ID` = pol.`ID`
LEFT JOIN `PSD_LATEST` AS psd
  ON psd.`BASE_TABLE_ID` = pol.`ID`
LEFT JOIN `POEP_LATEST` AS c
  ON c.`POEN_ID` = b.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS EP
  ON EP.`ID` = c.`ENPR_ID` AND EP.is_deleted = 'N'
LEFT JOIN `PARAM_LATEST` AS prm
  ON prm.`POEP_ID` = c.`ID`
"""), ['application_id', 'SUM_INSURED', 'POLICY_SETTLEMENT_DATE', 'product_name'])
    df_SUM_INSURED = talend_schema(df_SUM_INSURED, [('application_id', 'String'), ('SUM_INSURED', 'BigDecimal'), ('POLICY_SETTLEMENT_DATE', 'Date'), ('product_name', 'String')])
    # --- tPostgresqlInput tDBInput_9 (employee_master)
    df_employee1 = by_position(read_sql(f"""
SELECT
  employee_code,
  logical_unit_code
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'logical_unit_code'])
    df_employee1 = talend_schema(df_employee1, [('employee_code', 'String'), ('logical_unit_code', 'String')])
    # --- tMap tMap_1
    _m = df_PV.alias('PV')
    _lk = df_AGENTDETAIL.alias('AGENTDETAIL')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.ID")).eqNullSafe(F.col("AGENTDETAIL.BASE_TABLE_ID")), 'left')
    _lk = df_BANCADET.alias('BANCADET')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.ID")).eqNullSafe(F.col("BANCADET.BASE_TABLE_ID")), 'left')
    _lk = df_AGENTS_BV.alias('AGENTS_BV')
    _lk = dedupe_lookup(_lk, ['CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("AGENTDETAIL.AGENT_CODE")), F.col("BANCADET.AGENT_CODE")).otherwise(F.col("AGENTDETAIL.AGENT_CODE"))).eqNullSafe(F.col("AGENTS_BV.CODE")), 'left')
    _lk = df_COVERAGETYPE_BV.alias('COVERAGETYPE_BV')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.ID")).eqNullSafe(F.col("COVERAGETYPE_BV.BASE_TABLE_ID")), 'left')
    _lk = df_POLICYHOLDERS_BV.alias('POLICYHOLDERS_BV')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.ID")).eqNullSafe(F.col("POLICYHOLDERS_BV.POLI_ID")), 'left')
    _lk = df_SUM_INSURED.alias('SUM_INSURED')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.application_id")).eqNullSafe(F.col("SUM_INSURED.application_id")), 'left')
    _lk = df_row1.alias('row1')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("AGENTDETAIL.AGENT_CODE")), F.col("BANCADET.AGENT_CODE")).otherwise(F.col("AGENTDETAIL.AGENT_CODE"))).eqNullSafe(F.col("row1.agent_code")), 'left')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("AGENTDETAIL.AM_RM_CODE")).eqNullSafe(F.col("row2.employee_code")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.ID")).eqNullSafe(F.col("row7.POLI_ID")), 'left')
    _lk = df_row28.alias('row28')
    _lk = dedupe_lookup(_lk, ['ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.ID")).eqNullSafe(F.col("row28.ID")), 'left')
    _lk = df_row31.alias('row31')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.application_id")).eqNullSafe(F.col("row31.APPLICATION_ID")), 'left')
    df_out1 = _m.select(
    F.col("PV.application_id").alias('application_id'),
    F.col("PV.application_number").alias('application_number'),
    F.col("PV.application_form_id").alias('application_form_id'),
    F.col("PV.i_branch_code").alias('i_branch_code'),
    F.col("PV.i_branch_name").alias('i_branch_name'),
    F.col("PV.application_logged_date").alias('application_logged_date'),
    F.col("row31.application_status").alias('application_status'),
    F.col("PV.application_cancellation_date").alias('application_cancellation_date'),
    F.col("PV.master_policynumber").alias('master_policynumber'),
    F.col("PV.epolicy_consent").alias('epolicy_consent'),
    F.col("PV.port_flag").alias('port_flag'),
    F.col("PV.policy_nol").alias('policy_nol'),
    F.col("PV.upd_datetime_src").alias('upd_datetime_src'),
    F.col("PV.create_datetime_src").alias('create_datetime_src'),
    F.col("PV.policy_number").alias('policy_number'),
    F.col("PV.stp_nstp").alias('stp_nstp'),
    F.when(ISNULL(F.col("AGENTDETAIL.AGENT_CODE")), F.col("BANCADET.AGENT_CODE")).otherwise(F.col("AGENTDETAIL.AGENT_CODE")).alias('agent_code'),
    F.col("AGENTS_BV.agent_name").alias('agent_name'),
    F.when(ISNULL(F.col("AGENTDETAIL.AM_RM_CODE")), F.col("AGENTDETAIL.TELESALES_CODE")).otherwise(F.col("AGENTDETAIL.AM_RM_CODE")).alias('employee_code'),
    F.col("BANCADET.BRANCH_CODE").alias('e_branch_code'),
    F.col("BANCADET.SP_CODE").alias('sp_code'),
    F.col("BANCADET.LG_CODE").alias('partner_fls'),
    F.col("COVERAGETYPE_BV.COVERAGE_TYPE_DESCR").alias('si_type'),
    F.col("POLICYHOLDERS_BV.customer_id").alias('customer_id'),
    F.col("POLICYHOLDERS_BV.proposer_name").alias('proposer_name'),
    F.col("POLICYHOLDERS_BV.customer_id").alias('partner_id'),
    F.col("SUM_INSURED.SUM_INSURED").alias('application_si'),
    F.when(ISNULL(F.col("row1.sub_channel_id")), F.col("row2.sub_channel_id")).otherwise(F.col("row1.sub_channel_id")).alias('sub_channel_id'),
    F.col("PV.CHANNEL_DESCR").alias('CHANNEL_DESCR'),
    F.col("row7.prev_insurer_name").alias('prev_insurer_name'),
    F.col("row7.first_policy_start_date").alias('first_policy_start_date'),
    F.when((~ISNULL(F.col("PV.policy_number"))), F.col("SUM_INSURED.POLICY_SETTLEMENT_DATE")).otherwise(F.lit(None)).alias('policy_issuance_date'),
    F.col("PV.gross_premium").alias('gross_premium'),
    F.col("PV.net_premium").alias('net_premium'),
    F.col("POLICYHOLDERS_BV.customer_account_no").alias('customer_account_no'),
    F.col("SUM_INSURED.product_name").alias('product_name'),
    F.col("PV.etl_update_date").alias('replicationdatetime'),
    F.col("PV.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("PV.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    F.col("PV.sourcing_premium_amount").alias('sourcing_premium_amount'),
    F.col("PV.payment_amount").alias('payment_amount'),
    F.col("PV.total_prem_inc_ped").alias('total_prem_inc_ped'),
    F.col("PV.final_premium_amount").alias('final_premium_amount'),
    F.col("PV.day_1_ped_loading_amount").alias('day_1_ped_loading_amount'),
    F.col("PV.RENEWAL_VERSION").alias('RENEWAL_VERSION'),
    F.col("PV.business_type").alias('business_type'),
    F.col("PV.emi_provider_name").alias('emi_provider_name')
)
    # --- tMap tMap_3
    _m = df_out1.alias('out1')
    _lk = df_employee1.alias('employee1')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.employee_code")).eqNullSafe(F.col("employee1.employee_code")), 'left')
    _lk = df_channel.alias('channel')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.sub_channel_id")).eqNullSafe(F.col("channel.sub_channel_id")), 'left')
    _lk = df_row24.alias('row24')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.application_id")).eqNullSafe(F.col("row24.APPLICATION_ID")), 'left')
    _lk = df_row27.alias('row27')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.application_id")).eqNullSafe(F.col("row27.APPLICATION_ID")), 'left')
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("row27.APPLICATION_ID")), F.lit('Clear')).otherwise(F.lit('Discrepant')))
    df_out2 = _m.select(
    F.col("out1.application_id").alias('application_id'),
    F.col("out1.application_number").alias('application_number'),
    F.col("out1.application_form_id").alias('application_form_id'),
    F.col("out1.i_branch_code").alias('i_branch_code'),
    F.col("out1.i_branch_name").alias('i_branch_name'),
    F.col("out1.application_logged_date").alias('application_logged_date'),
    F.col("out1.application_status").alias('application_status'),
    F.col("out1.application_cancellation_date").alias('application_cancellation_date'),
    F.col("out1.master_policynumber").alias('master_policynumber'),
    F.col("out1.epolicy_consent").alias('epolicy_consent'),
    F.col("out1.port_flag").alias('port_flag'),
    F.col("out1.policy_nol").alias('policy_nol'),
    F.col("out1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("out1.create_datetime_src").alias('create_datetime_src'),
    F.col("out1.policy_number").alias('policy_number'),
    F.col("out1.stp_nstp").alias('stp_nstp'),
    F.col("out1.agent_code").alias('agent_code'),
    F.col("out1.agent_name").alias('agent_name'),
    F.col("out1.employee_code").alias('employee_code'),
    F.col("out1.e_branch_code").alias('e_branch_code'),
    F.col("out1.sp_code").alias('sp_code'),
    F.col("out1.partner_fls").alias('partner_fls'),
    F.col("out1.si_type").alias('si_type'),
    F.col("out1.customer_id").alias('customer_id'),
    F.col("out1.proposer_name").alias('proposer_name'),
    F.col("out1.partner_id").alias('partner_id'),
    F.col("out1.application_si").alias('application_si'),
    F.col("employee1.logical_unit_code").alias('logical_unit_code'),
    F.when(ISNULL(F.col("channel.channel_name")), F.col("out1.CHANNEL_DESCR")).otherwise(F.col("channel.channel_name")).alias('channel_name'),
    F.when(ISNULL(F.col("channel.sub_channel_name")), F.col("out1.CHANNEL_DESCR")).otherwise(F.col("channel.sub_channel_name")).alias('sub_channel_name'),
    F.when(ISNULL(F.col("channel.channel_name")), F.col("out1.CHANNEL_DESCR")).otherwise(F.col("channel.channel_name")).alias('agent_channel'),
    F.col("out1.prev_insurer_name").alias('prev_insurer_name'),
    F.col("out1.first_policy_start_date").alias('first_policy_start_date'),
    F.col("out1.policy_issuance_date").alias('policy_issuance_date'),
    F.lit('B2C').alias('business_model'),
    F.lit('Retail').alias('product_type'),
    F.lit('NA').alias('plan_id'),
    getCurrentDate().alias('created_date'),
    getCurrentDate().alias('updated_date'),
    F.lit('OHI').alias('source_application'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_system'),
    F.lit('new application').alias('business_type'),
    F.col("out1.gross_premium").alias('gross_premium'),
    F.col("out1.net_premium").alias('net_premium'),
    F.col("out1.application_logged_date").alias('app_inward_date'),
    F.col("out1.application_logged_date").alias('customer_signed_date'),
    F.col("out1.customer_account_no").alias('customer_account_no'),
    F.col("row24.instrument_no").alias('instrument_no'),
    F.col("row24.instrument_bank_account_no").alias('instrument_bank_account_no'),
    F.col("__var_var1").alias('discrepant_flag'),
    F.col("out1.product_name").alias('product_name'),
    F.col("out1.replicationdatetime").alias('replicationdatetime'),
    F.col("out1.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("out1.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("out1.sourcing_premium_amount").alias('sourcing_premium_amount'),
    F.col("out1.payment_amount").alias('payment_amount'),
    F.col("out1.total_prem_inc_ped").alias('total_prem_inc_ped'),
    F.col("out1.final_premium_amount").alias('final_premium_amount'),
    F.col("out1.day_1_ped_loading_amount").alias('day_1_ped_loading_amount'),
    F.col("out1.RENEWAL_VERSION").alias('RENEWAL_VERSION'),
    F.col("out1.business_type").alias('business_type_1'),
    F.col("out1.emi_provider_name").alias('emi_provider_name')
)
    # --- tPostgresqlOutput tDBOutput_2 (application_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("application_form_id").alias("application_form_id"), F.col("i_branch_code").alias("i_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("application_logged_date").alias("application_logged_date"), F.col("application_status").alias("application_status"), F.col("application_cancellation_date").alias("application_cancellation_date"), F.col("master_policynumber").alias("master_policynumber"), F.col("epolicy_consent").alias("epolicy_consent"), F.col("port_flag").alias("port_flag"), F.col("policy_nol").alias("policy_nol"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("policy_number").alias("policy_number"), F.col("stp_nstp").alias("stp_nstp"), F.col("agent_code").alias("agent_code"), F.col("agent_name").alias("agent_name"), F.col("employee_code").alias("employee_code"), F.col("e_branch_code").alias("e_branch_code"), F.col("sp_code").alias("sp_code"), F.col("partner_fls").alias("partner_fls"), F.col("si_type").alias("si_type"), F.col("customer_id").alias("customer_id"), F.col("proposer_name").alias("proposer_name"), F.col("partner_id").alias("partner_id"), F.col("application_si").alias("application_si"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("agent_channel").alias("agent_channel"), F.col("prev_insurer_name").alias("prev_insurer_name"), F.col("first_policy_start_date").alias("first_policy_start_date"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("business_model").alias("business_model"), F.col("product_type").alias("product_type"), F.col("plan_id").alias("plan_id"), F.col("created_date").alias("created_date"), F.col("updated_date").alias("updated_date"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("source_system").alias("source_system"), F.col("business_type").alias("business_type"), F.col("gross_premium").alias("gross_premium"), F.col("net_premium").alias("net_premium"), F.col("app_inward_date").alias("app_inward_date"), F.col("customer_signed_date").alias("customer_signed_date"), F.col("customer_account_no").alias("customer_account_no"), F.col("instrument_no").alias("instrument_no"), F.col("instrument_bank_account_no").alias("instrument_bank_account_no"), F.col("discrepant_flag").alias("discrepant_flag"), F.col("product_name").alias("product_name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("sourcing_premium_amount").alias("sourcing_premium_amount"), F.col("payment_amount").alias("payment_amount"), F.col("total_prem_inc_ped").alias("total_prem_inc_ped"), F.col("final_premium_amount").alias("final_premium_amount"), F.col("day_1_ped_loading_amount").alias("day_1_ped_loading_amount"), F.col("RENEWAL_VERSION").alias("RENEWAL_VERSION"), F.col("business_type_1").alias("business_type_1"), F.col("emi_provider_name").alias("emi_provider_name")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBInput_14():
    """Talend subjob starting at tDBInput_14."""
    globalMap["__current_component"] = 'tDBInput_14'
    # --- tPostgresqlInput tDBInput_14 (POL_POLICIES_BV)
    df_row8 = by_position(read_sql(f"""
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
    NOT CAST(`APPLICATION_ID` AS STRING) IN ('99999999999999')
  GROUP BY
    `DERIVED_APPLICATION_ID`
), `POL_POLICIES_BV_LATEST` AS (
  SELECT
    `PD`.`ID`,
    `PD`.`CODE`,
    `PD`.`DERIVED_APPLICATION_ID`,
    `PD`.`SOURCING_PREMIUM_AMOUNT`,
    `PD`.`PAYMENT_AMOUNT`,
    `PD`.`TOTAL_PREM_INC_PED`,
    `PD`.`UW_CALC_PREMIUM_AMOUNT`,
    `PD`.`PREMIUM_AMOUNT`,
    `PD`.`POLICY_SUB_STATUS`,
    ROW_NUMBER() OVER (
      PARTITION BY `PD`.`DERIVED_APPLICATION_ID`
      ORDER BY CASE
        WHEN `PD`.`STATUS` = 'APPROVED'
        THEN 1
        WHEN `PD`.`VERSION` = `PB`.`MIN_VERSION`
        THEN 2
        ELSE 3
      END NULLS LAST, `PD`.`VERSION` DESC NULLS FIRST
    ) AS `RN`
  FROM `POL_POLICIES_DERIVED` AS `PD`
  JOIN `POL_POLICIES_BASE` AS `PB`
    ON `PD`.`DERIVED_APPLICATION_ID` = `PB`.`DERIVED_APPLICATION_ID`
), `POL_ENROL` AS (
  SELECT
    `POLI_ID`,
    SUM(CAST(`DAY_1_PED_LOADING_AMOUNT` AS DECIMAL)) AS `DAY_1_PED_LOADING_AMOUNT`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV
  WHERE
    is_deleted = 'N'
  GROUP BY
    `POLI_ID`
), `EMI_AGG` AS (
  SELECT
    pd.`DERIVED_APPLICATION_ID`,
    MAX(emi.`EMI_PROVIDER_NAME`) AS `EMI_PROVIDER_NAME`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_EMIRECORD_BV AS emi
  JOIN `POL_POLICIES_DERIVED` AS pd
    ON pd.`ID` = emi.`BASE_TABLE_ID`
  WHERE
    emi.is_deleted = 'N'
  GROUP BY
    pd.`DERIVED_APPLICATION_ID`
)
SELECT
  `L`.`ID`,
  `L`.`CODE`,
  `P`.`DERIVED_APPLICATION_ID` AS application_id,
  CAST(`P`.`APPLICATION_ID` AS STRING) AS application_number,
  `P`.`DERIVED_APPLICATION_ID` AS application_form_id,
  CAST(`P`.`BRANCH` AS STRING) AS i_branch_code,
  `P`.`BRANCH_DESCR` AS i_branch_name,
  `P`.`CREATION_DATE` AS application_logged_date,
  `L`.`POLICY_SUB_STATUS` AS application_status,
  CASE
    WHEN `L`.`POLICY_SUB_STATUS` = 'CANCELLED'
    THEN `P`.`LAST_UPDATED_DATE`
    ELSE NULL
  END AS application_cancellation_date,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS master_policynumber,
  `P`.`EPOLICY_CONSENT` AS epolicy_consent,
  `P`.`PORTABILITY_OPTED_DESCR` AS port_flag,
  CAST((
    COALESCE(`P`.`CHILD_COVERED`, 0) + COALESCE(`P`.`ADULTS_COVERED`, 0)
  ) AS INT) AS policy_nol,
  `P`.`LAST_UPDATED_DATE` AS upd_datetime_src,
  `P`.`CREATION_DATE` AS create_datetime_src,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS policy_number,
  CASE WHEN `P`.`UW_REMARK_MESSAGE` IS NULL THEN 'STP' ELSE 'Non-STP' END AS stp_nstp,
  `P`.`CHANNEL_DESCR`,
  `L`.`PREMIUM_AMOUNT`, /* ,EP.\"CODE\"::character varying                         AS product_name */
  `P`.`etl_update_date`,
  CASE
    WHEN `L`.`POLICY_SUB_STATUS` = 'CANCELLED'
    THEN `P`.`SOURCING_PREMIUM_AMOUNT`
    ELSE `L`.`PREMIUM_AMOUNT`
  END AS gross_premium,
  CASE
    WHEN `L`.`POLICY_SUB_STATUS` = 'CANCELLED'
    THEN `P`.`SOURCING_PREMIUM_AMOUNT`
    ELSE `L`.`PREMIUM_AMOUNT`
  END AS net_premium,
  CASE
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9103%'
    THEN sb.`SegmentVertical`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9106%'
    THEN HCCL.`Channel`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '7610%'
    THEN HCCL.`SubChannel`
    ELSE NULL
  END AS sourcing_segment_name,
  CASE
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9103%'
    THEN sb.`Channel`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9106%'
    THEN HCCL.`SubChannel`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '7610%'
    THEN HCCL.`SubSegment`
    ELSE NULL
  END AS sourcing_sub_segment_name,
  `L`.`SOURCING_PREMIUM_AMOUNT` AS sourcing_premium_amount,
  `L`.`PAYMENT_AMOUNT` AS payment_amount,
  `L`.`TOTAL_PREM_INC_PED` AS total_prem_inc_ped,
  `L`.`UW_CALC_PREMIUM_AMOUNT` AS final_premium_amount,
  `POL_ENROL`.`DAY_1_PED_LOADING_AMOUNT` AS day_1_ped_loading_amount,
  CAST(`P`.`RENEWAL_VERSION` AS DECIMAL),
  CASE
    WHEN COALESCE(NULLIF(TRIM(`P`.`RENEWAL_VERSION`), ''), '0') = '0'
    THEN 'new application'
    WHEN CAST(COALESCE(NULLIF(TRIM(`P`.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) >= 1
    THEN 'renewal'
  END AS business_type,
  `EMI_AGG`.`EMI_PROVIDER_NAME` AS emi_provider_name
FROM `POL_POLICIES_DERIVED` AS `P`
INNER JOIN `POL_POLICIES_BASE` AS BASE
  ON `P`.`DERIVED_APPLICATION_ID` = BASE.`DERIVED_APPLICATION_ID`
  AND `P`.`VERSION` = BASE.`MIN_VERSION`
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_master_incremental_id AS b
  ON `P`.`ID` = b.base_id
LEFT JOIN `POL_POLICIES_BV_LATEST` AS `L`
  ON `P`.`DERIVED_APPLICATION_ID` = `L`.`DERIVED_APPLICATION_ID` AND `L`.`RN` = 1
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy AS BCCP
  ON CAST(`P`.`APPLICATION_ID` AS STRING) = BCCP.`ApplicationNumber`
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_SubChannel AS sb
  ON sb.`id` = BCCP.`SubChannelID`
LEFT JOIN (
  SELECT
    `TSEBDRCode`,
    `SubChannel`,
    `Channel`,
    `SubSegment`,
    `BankVerifierID`,
    `MaxAppNo`,
    CASE WHEN TRIM(`BranchCodeName`) = '' THEN NULL ELSE `BranchCodeName` END AS `BranchCodeName`,
    ROW_NUMBER() OVER (PARTITION BY `MaxAppNo` ORDER BY `CreatedDate` DESC NULLS FIRST) AS `RWN`
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Lead
) AS HCCL
  ON CAST(`P`.`APPLICATION_ID` AS STRING) = HCCL.`MaxAppNo` AND HCCL.`RWN` = 1
LEFT JOIN `POL_ENROL`
  ON `POL_ENROL`.`POLI_ID` = `L`.`ID`
LEFT JOIN `EMI_AGG`
  ON `EMI_AGG`.`DERIVED_APPLICATION_ID` = `P`.`DERIVED_APPLICATION_ID`
"""), ['ID', 'CODE', 'application_id', 'application_number', 'application_form_id', 'i_branch_code', 'i_branch_name', 'application_logged_date', 'application_status', 'application_cancellation_date', 'master_policynumber', 'epolicy_consent', 'port_flag', 'policy_nol', 'upd_datetime_src', 'create_datetime_src', 'policy_number', 'stp_nstp', 'CHANNEL_DESCR', 'PREMIUM_AMOUNT', 'etl_update_date', 'gross_premium', 'net_premium', 'sourcing_segment_name', 'sourcing_sub_segment_name', 'sourcing_premium_amount', 'payment_amount', 'total_prem_inc_ped', 'final_premium_amount', 'day_1_ped_loading_amount', 'RENEWAL_VERSION', 'business_type', 'emi_provider_name'])
    df_row8 = talend_schema(df_row8, [('ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('application_id', 'String'), ('application_number', 'String'), ('application_form_id', 'String'), ('i_branch_code', 'String'), ('i_branch_name', 'String'), ('application_logged_date', 'Date'), ('application_status', 'String'), ('application_cancellation_date', 'Date'), ('master_policynumber', 'String'), ('epolicy_consent', 'String'), ('port_flag', 'String'), ('policy_nol', 'Integer'), ('upd_datetime_src', 'Date'), ('create_datetime_src', 'Date'), ('policy_number', 'String'), ('stp_nstp', 'String'), ('CHANNEL_DESCR', 'String'), ('PREMIUM_AMOUNT', 'BigDecimal'), ('etl_update_date', 'Date'), ('gross_premium', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('sourcing_segment_name', 'String'), ('sourcing_sub_segment_name', 'String'), ('sourcing_premium_amount', 'BigDecimal'), ('payment_amount', 'BigDecimal'), ('total_prem_inc_ped', 'BigDecimal'), ('final_premium_amount', 'BigDecimal'), ('day_1_ped_loading_amount', 'BigDecimal'), ('RENEWAL_VERSION', 'BigDecimal'), ('business_type', 'String'), ('emi_provider_name', 'String')])
    # --- tPostgresqlInput tDBInput_15 (MAIN_AGENTDETAIL)
    df_row11 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `AGENT_CODE`,
  `AM_RM_CODE`,
  `AM_RM_NAME`,
  `TELESALES_CODE`,
  `TELESALES_NAME`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `START_DATE`,
    `AGENT_CODE`,
    `AM_RM_CODE`,
    `AM_RM_NAME`,
    `TELESALES_CODE`,
    `TELESALES_NAME`,
    ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV
  WHERE
    (
      CAST(`END_DATE` AS DATE) IS NULL OR CURRENT_DATE <= CAST(`END_DATE` AS DATE)
    )
    AND is_deleted = 'N'
    AND `BASE_TABLE_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_master_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'AM_RM_CODE', 'AM_RM_NAME', 'TELESALES_CODE', 'TELESALES_NAME'])
    df_row11 = talend_schema(df_row11, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('AM_RM_CODE', 'String'), ('AM_RM_NAME', 'String'), ('TELESALES_CODE', 'String'), ('TELESALES_NAME', 'String')])
    # --- tPostgresqlInput tDBInput_16 (MAIN_BANCADET)
    df_row12 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `AGENT_CODE`,
  `LG_CODE`,
  `LG_NAME`,
  `SP_CODE`,
  `SP_NAME`,
  `BRANCH_NAME`,
  `BRANCH_CODE`,
  `BANK_CUSTOMER_ID`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `START_DATE`,
    `AGENT_CODE`,
    `LG_CODE`,
    `LG_NAME`,
    `SP_CODE`,
    `SP_NAME`,
    `BRANCH_NAME`,
    `BRANCH_CODE`,
    `BANK_CUSTOMER_ID`,
    ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV
  WHERE
    (
      CAST(`END_DATE` AS DATE) IS NULL OR CURRENT_DATE <= CAST(`END_DATE` AS DATE)
    )
    AND is_deleted = 'N'
    AND `BASE_TABLE_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_master_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'LG_CODE', 'LG_NAME', 'SP_CODE', 'SP_NAME', 'BRANCH_NAME', 'BRANCH_CODE', 'BANK_CUSTOMER_ID'])
    df_row12 = talend_schema(df_row12, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('LG_CODE', 'String'), ('LG_NAME', 'String'), ('SP_CODE', 'String'), ('SP_NAME', 'String'), ('BRANCH_NAME', 'String'), ('BRANCH_CODE', 'String'), ('BANK_CUSTOMER_ID', 'String')])
    # --- tPostgresqlInput tDBInput_17 (ENROLLMENTS)
    df_row13 = by_position(read_sql(f"""
SELECT DISTINCT
  `ENR`.`POLI_ID`,
  `EP`.`PREVIOUS_INSURER` AS prev_insurer_name,
  `EP`.`POLICY_START_DATE` AS first_policy_start_date
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `ENR`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV AS `EP`
  ON `ENR`.`ID` = `EP`.`BASE_TABLE_ID` AND `EP`.is_deleted = 'N'
WHERE
  `ENR`.is_deleted = 'N'
  AND EXISTS(
    SELECT
      1
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS `P_1`
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE_1`
      ON `P_1`.`OLDEST_MEMBER_ON_POLICY` = `IE_1`.`CODE` AND `IE_1`.is_deleted = 'N'
    WHERE
      `ENR`.`POLI_ID` = `P_1`.`ID`
      AND `ENR`.`INSE_ID` = `IE_1`.`ID`
      AND `P_1`.is_deleted = 'N'
  )
  AND `ENR`.`POLI_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_master_incremental_id
  )
"""), ['POLI_ID', 'prev_insurer_name', 'first_policy_start_date'])
    df_row13 = talend_schema(df_row13, [('POLI_ID', 'BigDecimal'), ('prev_insurer_name', 'String'), ('first_policy_start_date', 'Date')])
    # --- tPostgresqlInput tDBInput_18 (POL_AGENTS_BV)
    df_row14 = by_position(read_sql(f"""
SELECT DISTINCT
  ag.`CODE`,
  CONCAT(COALESCE(ag.`FIRST_NAME`, ''), ' ', COALESCE(ag.`MIDDLE_NAME`, '')) AS agent_name
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_AGENTS_BV AS ag
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV AS ad
  ON ag.`CODE` = ad.`AGENT_CODE` AND ad.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV AS bd
  ON ag.`CODE` = bd.`AGENT_CODE` AND bd.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
  ON p.`ID` = COALESCE(ad.`BASE_TABLE_ID`, bd.`BASE_TABLE_ID`) AND p.is_deleted = 'N'
WHERE
  ag.is_deleted = 'N'
  AND p.`ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_master_incremental_id
  )
"""), ['CODE', 'agent_name'])
    df_row14 = talend_schema(df_row14, [('CODE', 'String'), ('agent_name', 'String')])
    # --- tPostgresqlInput tDBInput_19 (agent_to_channel_temp)
    df_row15 = by_position(read_sql(f"""
SELECT DISTINCT
  UPPER(TRIM(agent_code)) AS agent_code,
  UPPER(TRIM(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
"""), ['agent_code', 'sub_channel_id'])
    df_row15 = talend_schema(df_row15, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_20 (row16)
    df_row16 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `COVERAGE_TYPE_DESCR`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `COVERAGE_TYPE_DESCR`,
    ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_COVERAGETYPE_BV
  WHERE
    (
      CAST(`END_DATE` AS DATE) IS NULL OR CURRENT_DATE <= CAST(`END_DATE` AS DATE)
    )
    AND is_deleted = 'N'
    AND `BASE_TABLE_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_master_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'COVERAGE_TYPE_DESCR'])
    df_row16 = talend_schema(df_row16, [('BASE_TABLE_ID', 'BigDecimal'), ('COVERAGE_TYPE_DESCR', 'String')])
    # --- tPostgresqlInput tDBInput_21 (row17)
    df_row17 = by_position(read_sql(f"""
WITH `POL_POLICIES_DERIVED` AS (
  SELECT
    `ID`,
    `CODE`,
    `VERSION`,
    CASE
      WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
      THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
      ELSE CAST(`APPLICATION_ID` AS STRING)
    END AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N' AND NOT `APPLICATION_ID` IN (99999999999999)
), `CHANGED_APPS` AS (
  SELECT DISTINCT
    d.`DERIVED_APPLICATION_ID`
  FROM `POL_POLICIES_DERIVED` AS d
  WHERE
    d.`CODE` IN (
      SELECT
        base_code
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_master_incremental_id
    )
), `POL_VERSION` AS (
  SELECT
    x.`ID`,
    x.`DERIVED_APPLICATION_ID`
  FROM (
    SELECT
      d.*,
      MIN(d.`VERSION`) OVER (PARTITION BY d.`DERIVED_APPLICATION_ID`) AS `MIN_VERSION`
    FROM `POL_POLICIES_DERIVED` AS d
    JOIN `CHANGED_APPS` AS ca
      ON ca.`DERIVED_APPLICATION_ID` = d.`DERIVED_APPLICATION_ID`
  ) AS x
  WHERE
    x.`VERSION` = x.`MIN_VERSION`
)
SELECT
  CAST(pol.`DERIVED_APPLICATION_ID` AS STRING) AS application_id,
  prm.`AMOUNT` AS `SUM_INSURED`,
  psd.`POLICY_SETTLEMENT_DATE`,
  CAST(EP.`CODE` AS STRING) AS product_name
FROM `POL_VERSION` AS pol
LEFT JOIN (
  SELECT
    `ID`,
    __lat_k0
  FROM (
    SELECT
      e2.`ID`,
      e2.`POLI_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY e2.`POLI_ID` ORDER BY e2.`LAST_UPDATED_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS e2
    WHERE
      e2.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS b
  ON b.__lat_k0 = pol.`ID`
LEFT JOIN (
  SELECT
    `POLICY_SETTLEMENT_DATE`,
    __lat_k0
  FROM (
    SELECT
      s2.`POLICY_SETTLEMENT_DATE`,
      s2.`BASE_TABLE_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY s2.`BASE_TABLE_ID` ORDER BY s2.`START_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV AS s2
    WHERE
      s2.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS psd
  ON psd.__lat_k0 = pol.`ID`
LEFT JOIN (
  SELECT
    `ID`,
    `ENPR_ID`,
    __lat_k0
  FROM (
    SELECT
      c2.`ID`,
      c2.`ENPR_ID`,
      c2.`POEN_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY c2.`POEN_ID` ORDER BY c2.`START_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS c2
    WHERE
      c2.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS c
  ON c.__lat_k0 = b.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS EP
  ON EP.`ID` = c.`ENPR_ID` AND EP.is_deleted = 'N'
LEFT JOIN (
  SELECT
    `AMOUNT`,
    __lat_k0
  FROM (
    SELECT
      p2.`AMOUNT`,
      p2.`POEP_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY p2.`POEP_ID` ORDER BY p2.`START_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS p2
    WHERE
      p2.`PARA_ID` = CAST('215689595' AS DECIMAL) AND p2.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS prm
  ON prm.__lat_k0 = c.`ID`
"""), ['application_id', 'SUM_INSURED', 'POLICY_SETTLEMENT_DATE', 'product_name'])
    df_row17 = talend_schema(df_row17, [('application_id', 'String'), ('SUM_INSURED', 'BigDecimal'), ('POLICY_SETTLEMENT_DATE', 'Date'), ('product_name', 'String')])
    # --- tPostgresqlInput tDBInput_22 (employee_master)
    df_row18 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(employee_code)) AS employee_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'sub_channel_id'])
    df_row18 = talend_schema(df_row18, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_23 (row19)
    df_row19 = by_position(read_sql(f"""
WITH `PH_LATEST` AS (
  SELECT
    `POLI_ID`,
    `RELA_ID_PERS`
  FROM (
    SELECT
      ph.`POLI_ID` AS `POLI_ID`,
      ph.`RELA_ID_PERS` AS `RELA_ID_PERS`,
      ROW_NUMBER() OVER (
        PARTITION BY ph.`POLI_ID`
        ORDER BY ph.`POLI_ID` NULLS LAST, ph.`START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS ph
    JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_master_incremental_id AS inc
      ON inc.base_id = ph.`POLI_ID`
    WHERE
      ph.is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
)
SELECT DISTINCT
  a.`POLI_ID`,
  b.`CODE` AS customer_id,
  (
    b.`FIRST_NAME` || ' ' || b.`NAME`
  ) AS proposer_name,
  c.`BANK_ACC_NUMBER` AS customer_account_no
FROM `PH_LATEST` AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS b
  ON a.`RELA_ID_PERS` = b.`ID` AND b.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_DR_BANKINFO_BV AS c
  ON b.`ID` = c.`BASE_TABLE_ID` AND c.is_deleted = 'N'
"""), ['POLI_ID', 'customer_id', 'proposer_name', 'customer_account_no'])
    df_row19 = talend_schema(df_row19, [('POLI_ID', 'BigDecimal'), ('customer_id', 'String'), ('proposer_name', 'String'), ('customer_account_no', 'String')])
    # --- tPostgresqlInput tDBInput_24 (channel_master)
    df_row20 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row20 = talend_schema(df_row20, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_25 (employee_master)
    df_row21 = by_position(read_sql(f"""
SELECT
  employee_code,
  logical_unit_code
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'logical_unit_code'])
    df_row21 = talend_schema(df_row21, [('employee_code', 'String'), ('logical_unit_code', 'String')])
    # --- tPostgresqlInput tDBInput_29 (FIN_REGISTRATIONS_BV)
    df_row25 = by_position(read_sql(f"""
SELECT
  `APPLICATION_ID`,
  `PAPER_REMITTANCE_CODE` AS instrument_no,
  `BANK_ACCOUNT_NUMBER` AS instrument_bank_account_no
FROM (
  SELECT
    CAST(`APPLICATION_ID` AS STRING),
    `PAPER_REMITTANCE_CODE`,
    CAST(`BANK_ACCOUNT_NUMBER` AS STRING),
    ROW_NUMBER() OVER (PARTITION BY `APPLICATION_ID` ORDER BY `LAST_UPDATED_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_REGISTRATIONS_BV
  WHERE
    is_deleted = 'N'
) AS `AB`
WHERE
  `RN` = 1
"""), ['APPLICATION_ID', 'instrument_no', 'instrument_bank_account_no'])
    df_row25 = talend_schema(df_row25, [('APPLICATION_ID', 'String'), ('instrument_no', 'String'), ('instrument_bank_account_no', 'String')])
    # --- tPostgresqlInput tDBInput_30
    df_row26 = by_position(read_sql(f"""
SELECT
  CAST(A.`DERIVED_APPLICATION_ID` AS STRING) AS `APPLICATION_ID`,
  COUNT(*) AS cnt
FROM (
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
) AS A
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS B
  ON A.`GID` = B.`POLICY_GID` AND B.is_deleted = 'N'
LEFT OUTER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV AS C
  ON B.`ID` = C.`BASE_TABLE_ID` AND C.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV AS e
  ON B.`ID` = e.`BASE_TABLE_ID` AND e.is_deleted = 'N'
WHERE
  C.`EVENT_CODES` = 'CORR-CASE-CD' AND e.`EXC_STATUS_DESCR` <> 'Cleared'
GROUP BY
  (
    A.`DERIVED_APPLICATION_ID`
  )
ORDER BY
  (
    A.`DERIVED_APPLICATION_ID`
  ) NULLS LAST
"""), ['APPLICATION_ID', 'cnt'])
    df_row26 = talend_schema(df_row26, [('APPLICATION_ID', 'String'), ('cnt', 'Integer')])
    # --- tPostgresqlInput tDBInput_33 (PAS_PRODUCTS_BV)
    df_row29 = by_position(read_sql(f"""
SELECT
  EP.`ID`,
  PP.`CODE` AS product_name
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS EP
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLL_PRODUCT_DETAILS_BV AS EPD
  ON EPD.`ENPR_ID` = EP.`ID` AND EPD.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.PAS_PRODUCTS_BV AS PP
  ON PP.`ID` = EPD.`PROD_ID` AND PP.is_deleted = 'N'
WHERE
  EP.is_deleted = 'N'
  AND EP.`ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_master_incremental_id
  )
"""), ['ID', 'product_name'])
    df_row29 = talend_schema(df_row29, [('ID', 'BigDecimal'), ('product_name', 'String')])
    # --- tPostgresqlInput tDBInput_34 (POL_ATTACHED_POLICY_DATA_BV)
    df_row30 = by_position(read_sql(f"""
WITH `BASE_POLICIES_DERIVED` AS (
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
), `BASE_POLICIES_MIN` AS (
  SELECT
    `DERIVED_APPLICATION_ID`,
    MIN(`VERSION`) AS `MIN_VERSION`
  FROM `BASE_POLICIES_DERIVED`
  GROUP BY
    `DERIVED_APPLICATION_ID`
), `BASE_POLICIES` AS (
  SELECT
    `P`.`ID`,
    `P`.`CODE`,
    `P`.`DERIVED_APPLICATION_ID` AS `APPLICATION_ID`,
    `P`.`GID`,
    `P`.`IND_LAST_APPROVED_VERSION`
  FROM `BASE_POLICIES_DERIVED` AS `P`
  INNER JOIN `BASE_POLICIES_MIN` AS BASE
    ON `P`.`DERIVED_APPLICATION_ID` = BASE.`DERIVED_APPLICATION_ID`
    AND `P`.`VERSION` = BASE.`MIN_VERSION`
), `POL_VERSION` AS (
  SELECT
    `ID`,
    `CODE`,
    `DERIVED_APPLICATION_ID` AS `APPLICATION_ID`,
    `GID`,
    `STATUS`,
    `VERSION`,
    `IND_LAST_APPROVED_VERSION`,
    `POLICY_NUMBER`,
    `LAST_UPDATED_DATE`
  FROM (
    SELECT
      `PD`.*,
      ROW_NUMBER() OVER (
        PARTITION BY `PD`.`DERIVED_APPLICATION_ID`
        ORDER BY CASE
          WHEN `PD`.`STATUS` = 'APPROVED'
          THEN 1
          WHEN `PD`.`VERSION` = `PB`.`MIN_VERSION`
          THEN 2
          ELSE 3
        END NULLS LAST, `PD`.`VERSION` DESC NULLS FIRST
      ) AS `RN`
    FROM `BASE_POLICIES_DERIVED` AS `PD`
    JOIN `BASE_POLICIES_MIN` AS `PB`
      ON `PD`.`DERIVED_APPLICATION_ID` = `PB`.`DERIVED_APPLICATION_ID`
  ) AS `AB`
  WHERE
    `RN` = 1
), `ACTIVE_CONTR_PERIOD` AS (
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
), `APP_WF` AS (
  SELECT
    `CURRENT_QC_BUCKET_DESCR`,
    `PREVIOUS_BUCKET_DESCR`,
    `POLICY_GID`,
    `ID`,
    `TIMESTAMP`,
    `TURNAROUND_TIME`
  FROM (
    SELECT
      `A`.`CURRENT_QC_BUCKET_DESCR`,
      `A`.`PREVIOUS_BUCKET_DESCR`,
      `A`.`POLICY_GID`,
      `A`.`ID`,
      `B`.`TIMESTAMP`,
      `B`.`TURNAROUND_TIME`,
      ROW_NUMBER() OVER (PARTITION BY `B`.`BASE_TABLE_ID` ORDER BY `B`.`TIMESTAMP` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS `A`
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV AS `B`
      ON `A`.`ID` = `B`.`BASE_TABLE_ID` AND `B`.is_deleted = 'N'
    WHERE
      `A`.is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
)
SELECT DISTINCT
  `PV`.`CODE`,
  CAST(`PV`.`APPLICATION_ID` AS STRING),
  CAST(`PV`.`POLICY_NUMBER` AS STRING),
  `PV`.`IND_LAST_APPROVED_VERSION`,
  `PV`.`LAST_UPDATED_DATE`,
  `APP_WF`.`CURRENT_QC_BUCKET_DESCR` AS application_status,
  `APP_WF`.`PREVIOUS_BUCKET_DESCR`,
  `APP_WF`.`TIMESTAMP` AS `CURRENT_QC_BUCKET_TIME`,
  `APP_WF`.`TURNAROUND_TIME` AS `QC_TAT`
FROM `BASE_POLICIES` AS `P`
LEFT JOIN `POL_VERSION` AS `PV`
  ON `PV`.`APPLICATION_ID` = `P`.`APPLICATION_ID`
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS `CONTRP`
  ON `CONTRP`.`POLI_ID` = `PV`.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_EMIRECORD_BV AS `EMI`
  ON `EMI`.`BASE_TABLE_ID` = `PV`.`ID` AND `EMI`.is_deleted = 'N'
LEFT JOIN `APP_WF`
  ON `APP_WF`.`POLICY_GID` = `PV`.`GID`
"""), ['CODE', 'APPLICATION_ID', 'POLICY_NUMBER', 'IND_LAST_APPROVED_VERSION', 'LAST_UPDATED_DATE', 'application_status', 'PREVIOUS_BUCKET_DESCR', 'CURRENT_QC_BUCKET_TIME', 'QC_TAT'])
    df_row30 = talend_schema(df_row30, [('CODE', 'BigDecimal'), ('APPLICATION_ID', 'String'), ('POLICY_NUMBER', 'String'), ('IND_LAST_APPROVED_VERSION', 'String'), ('LAST_UPDATED_DATE', 'Date'), ('application_status', 'String'), ('PREVIOUS_BUCKET_DESCR', 'String'), ('CURRENT_QC_BUCKET_TIME', 'Date'), ('QC_TAT', 'String')])
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.ID")).eqNullSafe(F.col("row11.BASE_TABLE_ID")), 'left')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.ID")).eqNullSafe(F.col("row12.BASE_TABLE_ID")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row11.AGENT_CODE")), F.col("row12.AGENT_CODE")).otherwise(F.col("row11.AGENT_CODE"))).eqNullSafe(F.col("row14.CODE")), 'left')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.ID")).eqNullSafe(F.col("row16.BASE_TABLE_ID")), 'left')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.ID")).eqNullSafe(F.col("row19.POLI_ID")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.application_id")).eqNullSafe(F.col("row17.application_id")), 'left')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row11.AGENT_CODE")), F.col("row12.AGENT_CODE")).otherwise(F.col("row11.AGENT_CODE"))).eqNullSafe(F.col("row15.agent_code")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.AM_RM_CODE")).eqNullSafe(F.col("row18.employee_code")), 'left')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.ID")).eqNullSafe(F.col("row13.POLI_ID")), 'left')
    _lk = df_row29.alias('row29')
    _lk = dedupe_lookup(_lk, ['ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.ID")).eqNullSafe(F.col("row29.ID")), 'left')
    _lk = df_row30.alias('row30')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.application_id")).eqNullSafe(F.col("row30.APPLICATION_ID")), 'left')
    df_tmap_4_out = _m.select(
    F.col("row8.application_id").alias('application_id'),
    F.col("row8.application_number").alias('application_number'),
    F.col("row8.application_form_id").alias('application_form_id'),
    F.col("row8.i_branch_code").alias('i_branch_code'),
    F.col("row8.i_branch_name").alias('i_branch_name'),
    F.col("row8.application_logged_date").alias('application_logged_date'),
    F.col("row30.application_status").alias('application_status'),
    F.col("row8.application_cancellation_date").alias('application_cancellation_date'),
    F.col("row8.master_policynumber").alias('master_policynumber'),
    F.col("row8.epolicy_consent").alias('epolicy_consent'),
    F.col("row8.port_flag").alias('port_flag'),
    F.col("row8.policy_nol").alias('policy_nol'),
    F.col("row8.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row8.create_datetime_src").alias('create_datetime_src'),
    F.col("row8.policy_number").alias('policy_number'),
    F.col("row8.stp_nstp").alias('stp_nstp'),
    F.when(ISNULL(F.col("row11.AGENT_CODE")), F.col("row12.AGENT_CODE")).otherwise(F.col("row11.AGENT_CODE")).alias('agent_code'),
    F.col("row14.agent_name").alias('agent_name'),
    F.when(ISNULL(F.col("row11.AM_RM_CODE")), F.col("row11.TELESALES_CODE")).otherwise(F.col("row11.AM_RM_CODE")).alias('employee_code'),
    F.col("row12.BRANCH_CODE").alias('e_branch_code'),
    F.col("row12.SP_CODE").alias('sp_code'),
    F.col("row12.LG_CODE").alias('partner_fls'),
    F.col("row16.COVERAGE_TYPE_DESCR").alias('si_type'),
    F.col("row19.customer_id").alias('customer_id'),
    F.col("row19.proposer_name").alias('proposer_name'),
    F.col("row19.customer_id").alias('partner_id'),
    F.col("row17.SUM_INSURED").alias('application_si'),
    F.when(ISNULL(F.col("row15.sub_channel_id")), F.col("row18.sub_channel_id")).otherwise(F.col("row15.sub_channel_id")).alias('sub_channel_id'),
    F.col("row8.CHANNEL_DESCR").alias('CHANNEL_DESCR'),
    F.col("row13.prev_insurer_name").alias('prev_insurer_name'),
    F.col("row13.first_policy_start_date").alias('first_policy_start_date'),
    F.when((~ISNULL(F.col("row8.policy_number"))), F.col("row17.POLICY_SETTLEMENT_DATE")).otherwise(F.lit(None)).alias('policy_issuance_date'),
    F.col("row8.gross_premium").alias('gross_premium'),
    F.col("row8.net_premium").alias('net_premium'),
    F.col("row19.customer_account_no").alias('customer_account_no'),
    F.col("row17.product_name").alias('product_name'),
    F.col("row8.etl_update_date").alias('replicationdatetime'),
    F.col("row8.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("row8.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    F.col("row8.sourcing_premium_amount").alias('sourcing_premium_amount'),
    F.col("row8.payment_amount").alias('payment_amount'),
    F.col("row8.total_prem_inc_ped").alias('total_prem_inc_ped'),
    F.col("row8.final_premium_amount").alias('final_premium_amount'),
    F.col("row8.day_1_ped_loading_amount").alias('day_1_ped_loading_amount'),
    F.col("row8.RENEWAL_VERSION").alias('renewal_version'),
    F.col("row8.business_type").alias('business_type'),
    F.col("row8.emi_provider_name").alias('emi_provider_name')
)
    # --- tMap tMap_5
    _m = df_tmap_4_out.alias('tmap_4_out')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("tmap_4_out.employee_code")).eqNullSafe(F.col("row21.employee_code")), 'left')
    _lk = df_row20.alias('row20')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("tmap_4_out.sub_channel_id")).eqNullSafe(F.col("row20.sub_channel_id")), 'left')
    _lk = df_row25.alias('row25')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("tmap_4_out.application_id")).eqNullSafe(F.col("row25.APPLICATION_ID")), 'left')
    _lk = df_row26.alias('row26')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("tmap_4_out.application_id")).eqNullSafe(F.col("row26.APPLICATION_ID")), 'left')
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("row26.APPLICATION_ID")), F.lit('Clear')).otherwise(F.lit('Discrepant')))
    df_tmap_5_out = _m.select(
    F.col("tmap_4_out.application_id").alias('application_id'),
    F.col("tmap_4_out.application_number").alias('application_number'),
    F.col("tmap_4_out.application_form_id").alias('application_form_id'),
    F.col("tmap_4_out.i_branch_code").alias('i_branch_code'),
    F.col("tmap_4_out.i_branch_name").alias('i_branch_name'),
    F.col("tmap_4_out.application_logged_date").alias('application_logged_date'),
    F.col("tmap_4_out.application_status").alias('application_status'),
    F.col("tmap_4_out.application_cancellation_date").alias('application_cancellation_date'),
    F.col("tmap_4_out.master_policynumber").alias('master_policynumber'),
    F.col("tmap_4_out.epolicy_consent").alias('epolicy_consent'),
    F.col("tmap_4_out.port_flag").alias('port_flag'),
    F.col("tmap_4_out.policy_nol").alias('policy_nol'),
    F.col("tmap_4_out.upd_datetime_src").alias('upd_datetime_src'),
    F.col("tmap_4_out.create_datetime_src").alias('create_datetime_src'),
    F.col("tmap_4_out.policy_number").alias('policy_number'),
    F.col("tmap_4_out.stp_nstp").alias('stp_nstp'),
    F.col("tmap_4_out.agent_code").alias('agent_code'),
    F.col("tmap_4_out.agent_name").alias('agent_name'),
    F.col("tmap_4_out.employee_code").alias('employee_code'),
    F.col("tmap_4_out.e_branch_code").alias('e_branch_code'),
    F.col("tmap_4_out.sp_code").alias('sp_code'),
    F.col("tmap_4_out.partner_fls").alias('partner_fls'),
    F.col("tmap_4_out.si_type").alias('si_type'),
    F.col("tmap_4_out.customer_id").alias('customer_id'),
    F.col("tmap_4_out.proposer_name").alias('proposer_name'),
    F.col("tmap_4_out.partner_id").alias('partner_id'),
    F.col("tmap_4_out.application_si").alias('application_si'),
    F.col("row21.logical_unit_code").alias('logical_unit_code'),
    F.when(ISNULL(F.col("row20.channel_name")), F.col("tmap_4_out.CHANNEL_DESCR")).otherwise(F.col("row20.channel_name")).alias('channel_name'),
    F.when(ISNULL(F.col("row20.sub_channel_name")), F.col("tmap_4_out.CHANNEL_DESCR")).otherwise(F.col("row20.sub_channel_name")).alias('sub_channel_name'),
    F.when(ISNULL(F.col("row20.channel_name")), F.col("tmap_4_out.CHANNEL_DESCR")).otherwise(F.col("row20.channel_name")).alias('agent_channel'),
    F.col("tmap_4_out.prev_insurer_name").alias('prev_insurer_name'),
    F.col("tmap_4_out.first_policy_start_date").alias('first_policy_start_date'),
    F.col("tmap_4_out.policy_issuance_date").alias('policy_issuance_date'),
    F.lit('B2C').alias('business_model'),
    F.lit('Retail').alias('product_type'),
    F.lit('NA').alias('plan_id'),
    getCurrentDate().alias('updated_date'),
    F.lit('OHI').alias('source_application'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_system'),
    F.col("tmap_4_out.business_type").alias('business_type'),
    F.col("tmap_4_out.gross_premium").alias('gross_premium'),
    F.col("tmap_4_out.net_premium").alias('net_premium'),
    F.col("tmap_4_out.application_logged_date").alias('app_inward_date'),
    F.col("tmap_4_out.application_logged_date").alias('customer_signed_date'),
    F.col("tmap_4_out.customer_account_no").alias('customer_account_no'),
    F.col("row25.instrument_no").alias('instrument_no'),
    F.col("row25.instrument_bank_account_no").alias('instrument_bank_account_no'),
    F.col("__var_var1").alias('discrepant_flag'),
    F.col("tmap_4_out.product_name").alias('product_name'),
    F.col("tmap_4_out.replicationdatetime").alias('replicationdatetime'),
    F.col("tmap_4_out.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("tmap_4_out.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("tmap_4_out.sourcing_premium_amount").alias('sourcing_premium_amount'),
    F.col("tmap_4_out.payment_amount").alias('payment_amount'),
    F.col("tmap_4_out.total_prem_inc_ped").alias('total_prem_inc_ped'),
    F.col("tmap_4_out.final_premium_amount").alias('final_premium_amount'),
    F.col("tmap_4_out.day_1_ped_loading_amount").alias('day_1_ped_loading_amount'),
    F.col("tmap_4_out.renewal_version").alias('renewal_version'),
    F.col("tmap_4_out.emi_provider_name").alias('emi_provider_name')
)
    # --- tPostgresqlOutput tDBOutput_8 (application_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_tmap_5_out.select(F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("application_form_id").alias("application_form_id"), F.col("i_branch_code").alias("i_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("application_logged_date").alias("application_logged_date"), F.col("application_status").alias("application_status"), F.col("application_cancellation_date").alias("application_cancellation_date"), F.col("master_policynumber").alias("master_policynumber"), F.col("epolicy_consent").alias("epolicy_consent"), F.col("port_flag").alias("port_flag"), F.col("policy_nol").alias("policy_nol"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("policy_number").alias("policy_number"), F.col("stp_nstp").alias("stp_nstp"), F.col("agent_code").alias("agent_code"), F.col("agent_name").alias("agent_name"), F.col("employee_code").alias("employee_code"), F.col("e_branch_code").alias("e_branch_code"), F.col("sp_code").alias("sp_code"), F.col("partner_fls").alias("partner_fls"), F.col("si_type").alias("si_type"), F.col("customer_id").alias("customer_id"), F.col("proposer_name").alias("proposer_name"), F.col("partner_id").alias("partner_id"), F.col("application_si").alias("application_si"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("agent_channel").alias("agent_channel"), F.col("prev_insurer_name").alias("prev_insurer_name"), F.col("first_policy_start_date").alias("first_policy_start_date"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("business_model").alias("business_model"), F.col("product_type").alias("product_type"), F.col("plan_id").alias("plan_id"), F.col("updated_date").alias("updated_date"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("source_system").alias("source_system"), F.col("business_type").alias("business_type"), F.col("gross_premium").alias("gross_premium"), F.col("net_premium").alias("net_premium"), F.col("app_inward_date").alias("app_inward_date"), F.col("customer_signed_date").alias("customer_signed_date"), F.col("customer_account_no").alias("customer_account_no"), F.col("instrument_no").alias("instrument_no"), F.col("instrument_bank_account_no").alias("instrument_bank_account_no"), F.col("discrepant_flag").alias("discrepant_flag"), F.col("product_name").alias("product_name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("sourcing_premium_amount").alias("sourcing_premium_amount"), F.col("payment_amount").alias("payment_amount"), F.col("total_prem_inc_ped").alias("total_prem_inc_ped"), F.col("final_premium_amount").alias("final_premium_amount"), F.col("day_1_ped_loading_amount").alias("day_1_ped_loading_amount"), F.col("renewal_version").alias("renewal_version"), F.col("emi_provider_name").alias("emi_provider_name")), _t, 'UPDATE_OR_INSERT', keys=['application_form_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    sj_tDBInput_36()  # SUBJOB_OK tDBInput_14 -> tDBInput_36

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
  /*
     * RULE: _DR_ and _DF_ tables have no LAST_UPDATED_DATE.
     * For those, we check the parent table's LAST_UPDATED_DATE
     * and join back to get the affected base POL_POLICIES_BV.ID
     *
     * Tables with own LAST_UPDATED_DATE are queried directly.
     *
     * Option A: Both base_id (ID) and base_code (CODE) are selected
     * in every branch so Left3 (which joins on CODE) can filter using
     * base_code while all other lookups continue to use base_id.
     */
  /* ---------------------------------------------------------------- */
  /* 1. POL_POLICIES_BV changed directly */
  /*    ID and CODE available directly — no join needed */
  /* ---------------------------------------------------------------- */
  SELECT
    `ID` AS base_id,
    `CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N' AND etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 2. POL_POLICIES_DR_AGENTDETAILS_BV (_DR_ child of POL_POLICIES) */
  /*    No own LAST_UPDATED_DATE → use START_DATE as proxy */
  /*    Join to parent POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV AS dr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON dr.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    dr.is_deleted = 'N' AND dr.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 3. POL_POLICIES_DR_BANCADETAIL_BV (_DR_ child of POL_POLICIES) */
  /*    Same pattern — use START_DATE as proxy */
  /*    Join to parent POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV AS dr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON dr.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    dr.is_deleted = 'N' AND dr.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 4. POL_POLICIES_DF_COVERAGETYPE_BV (_DF_ child of POL_POLICIES) */
  /*    Same pattern — use START_DATE as proxy */
  /*    Join to parent POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_COVERAGETYPE_BV AS df
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON df.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    df.is_deleted = 'N' AND df.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 5. POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV (_DF_ child of POL_POLICIES) */
  /*    Same pattern — use START_DATE as proxy */
  /*    Join to parent POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV AS df
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON df.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    df.is_deleted = 'N' AND df.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 6. POL_POLICY_ENROLLMENTS_BV (has own LAST_UPDATED_DATE) */
  /*    Chain: ENROLLMENTS.POLI_ID = POL_POLICIES_BV.ID */
  /*    Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND enr.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 7. POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV */
  /*    (_DR_ child of POL_POLICY_ENROLLMENTS — no LAST_UPDATED_DATE) */
  /*    Use parent ENROLLMENTS LAST_UPDATED_DATE as proxy */
  /*    Chain: PORTABILITY.BASE_TABLE_ID = ENROLLMENTS.ID */
  /*           ENROLLMENTS.POLI_ID = POL_POLICIES_BV.ID */
  /*    Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N'
    AND enr.etl_update_date >= '{context.last_load_date}'
    AND EXISTS(
      SELECT
        1
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV AS ep
      WHERE
        ep.`BASE_TABLE_ID` = enr.`ID` AND ep.is_deleted = 'N'
    )
  UNION
  /* ---------------------------------------------------------------- */
  /* 8. POL_POLICY_ENROLL_PRODUCTS_BV (has own LAST_UPDATED_DATE) */
  /*    Chain: ENROLL_PRODUCTS.POEN_ID = ENROLLMENTS.ID */
  /*           ENROLLMENTS.POLI_ID = POL_POLICIES_BV.ID */
  /*    Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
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
  /* ---------------------------------------------------------------- */
  /* 9. POL_PARAMETER_VALUES_BV (has own LAST_UPDATED_DATE) */
  /*    Chain: PARAM_VALUES.POEP_ID = ENROLL_PRODUCTS.ID */
  /*           ENROLL_PRODUCTS.POEN_ID = ENROLLMENTS.ID */
  /*           ENROLLMENTS.POLI_ID = POL_POLICIES_BV.ID */
  /*    Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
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
  /* ---------------------------------------------------------------- */
  /* 10. POL_POLICYHOLDERS_BV (has own LAST_UPDATED_DATE) */
  /*     Chain: POLICYHOLDERS.POLI_ID = POL_POLICIES_BV.ID */
  /*     Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS ph
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON ph.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ph.is_deleted = 'N' AND ph.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 11. REL_RELATIONS_BV (has own LAST_UPDATED_DATE) */
  /*     Chain: RELATIONS.ID = POLICYHOLDERS.RELA_ID_PERS */
  /*            POLICYHOLDERS.POLI_ID = POL_POLICIES_BV.ID */
  /*     Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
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
  UNION
  /* ---------------------------------------------------------------- */
  /* 12. POL_AGENTS_BV via AGENTDETAILS (has own LAST_UPDATED_DATE) */
  /*     Chain: AGENTS.CODE = AGENTDETAILS.AGENT_CODE */
  /*            AGENTDETAILS.BASE_TABLE_ID = POL_POLICIES_BV.ID */
  /*     Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_AGENTS_BV AS ag
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV AS ad
    ON ag.`CODE` = ad.`AGENT_CODE` AND ad.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON ad.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ag.is_deleted = 'N' AND ag.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 13. POL_AGENTS_BV via BANCADETAIL (has own LAST_UPDATED_DATE) */
  /*     Chain: AGENTS.CODE = BANCADETAIL.AGENT_CODE */
  /*            BANCADETAIL.BASE_TABLE_ID = POL_POLICIES_BV.ID */
  /*     Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_AGENTS_BV AS ag
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV AS bd
    ON ag.`CODE` = bd.`AGENT_CODE` AND bd.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON bd.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ag.is_deleted = 'N' AND ag.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS a
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON a.`POLICY_GID` = p.`GID` AND p.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV AS a
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS c
    ON a.`BASE_TABLE_ID` = c.`ID` AND c.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON c.`POLICY_GID` = p.`GID` AND p.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV AS a
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS c
    ON a.`BASE_TABLE_ID` = c.`ID` AND c.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON c.`POLICY_GID` = p.`GID` AND p.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
)
SELECT
  *
FROM INCREMENTAL_IDS
"""), ['base_id', 'base_code'])
    df_row22 = talend_schema(df_row22, [('base_id', 'BigDecimal'), ('base_code', 'BigDecimal')])
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_application_master_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("base_id").alias("base_id"), F.col("base_code").alias("base_code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_14()  # SUBJOB_OK tDBInput_26 -> tDBInput_14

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
    'POL_POLICIES_DR_AGENTDETAILS_BV',
    'POL_POLICIES_DR_BANCADETAIL_BV',
    'POL_POLICIES_DF_COVERAGETYPE_BV',
    'POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV',
    'POL_POLICY_ENROLLMENTS_BV',
    'POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV',
    'POL_POLICY_ENROLL_PRODUCTS_BV',
    'POL_PARAMETER_VALUES_BV',
    'POL_POLICYHOLDERS_BV',
    'REL_RELATIONS_BV',
    'POL_AGENTS_BV',
    'POL_ATTACHED_POLICY_DATA_BV',
    'POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV',
    'POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV'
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

def sj_tDBInput_36():
    """Talend subjob starting at tDBInput_36."""
    globalMap["__current_component"] = 'tDBInput_36'
    # --- tPostgresqlInput tDBInput_36 (POL_POLICIES_BV)
    df_row32 = by_position(read_sql(f"""
WITH `POL_POLICIES_DERIVED` AS (
  SELECT
    `ID`,
    `VERSION`,
    `APPLICATION_ID`,
    CASE
      WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
      THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
      ELSE CAST(`APPLICATION_ID` AS STRING)
    END AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
), `POL_ANCHOR` AS (
  SELECT
    *
  FROM (
    SELECT
      d.*,
      MIN(d.`VERSION`) OVER (PARTITION BY d.`DERIVED_APPLICATION_ID`) AS `MIN_VERSION`
    FROM `POL_POLICIES_DERIVED` AS d
    WHERE
      NOT CAST(d.`APPLICATION_ID` AS STRING) IN ('99999999999999')
  ) AS x
  WHERE
    x.`VERSION` = x.`MIN_VERSION`
), `PH_LATEST` AS (
  SELECT
    `POLI_ID`,
    `RELA_ID_PERS`
  FROM (
    SELECT
      `POLI_ID` AS `POLI_ID`,
      `RELA_ID_PERS` AS `RELA_ID_PERS`,
      ROW_NUMBER() OVER (
        PARTITION BY `POLI_ID`
        ORDER BY `POLI_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV
    WHERE
      is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
)
SELECT
  a.`DERIVED_APPLICATION_ID` AS application_form_id,
  CAST(c.`CODE` AS STRING) AS customer_id
FROM `POL_ANCHOR` AS a
JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_application_master_incremental_id AS inc
  ON inc.base_id = a.`ID`
LEFT JOIN `PH_LATEST` AS b
  ON b.`POLI_ID` = a.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS c
  ON c.`ID` = b.`RELA_ID_PERS` AND c.is_deleted = 'N'
"""), ['application_form_id', 'customer_id'])
    df_row32 = talend_schema(df_row32, [('application_form_id', 'String'), ('customer_id', 'String')])
    # --- tMap tMap_6
    _m = df_row32.alias('row32')
    df_out6 = _m.select(
    F.col("row32.customer_id").alias('customer_id'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    F.col("row32.application_form_id").alias('application_form_id'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_10
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out6.select(F.col("customer_id").alias("customer_id"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("application_form_id").alias("application_form_id"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['application_form_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v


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
