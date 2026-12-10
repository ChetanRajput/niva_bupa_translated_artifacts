# Databricks notebook source
# Translated from Talend job ohi_login_data 1.0 (OHI JOBS/ohi_login_data/process/ohi_login_data_1.0.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'ohi_login_data'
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
 'environment': 'String'}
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
 'targetdbmainschema': 'cur_ohi',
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
 'target_table_name': 'ohi_login_data',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_ohi_login_data.csv"',
 'environment': 'prod'}  # non-secret values from the Talend context file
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
    sj_tJava_7()  # SUBJOB_OK tJava_5 -> tJava_7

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
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.incremental_end_datetime),)] * int(1))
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

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (OHI)
    # REVIEW: LIMIT without ORDER BY in a subquery/CTE - which row is kept is arbitrary (Postgres and Spark may pick different rows when several match)
    df_row1 = by_position(read_sql(f"""
WITH `ADDR_TYPE_CURRENT` AS (
  SELECT
    `ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_ADDRESS_TYPES_BV
  WHERE
    `CODE` = 'CURRENT' AND is_deleted = 'N'
  LIMIT 1
), `POL_VERSION` AS (
  SELECT
    `ID`,
    `CODE`,
    `APPLICATION_ID`,
    `GID`,
    `ADULTS_COVERED`,
    `CHILD_COVERED`,
    `PLAN_NAME`,
    `OLDEST_MEMBER_ON_POLICY`,
    `PREMIUM_AMOUNT`,
    `TOTAL_PREM_INC_PED`,
    `PAYMENT_AMOUNT`,
    `CURRENT_POLICY_HOLDER`,
    `UW_CALC_PREMIUM_AMOUNT`,
    `SOURCING_PREMIUM_AMOUNT`,
    `INWARD_PREMIUM`,
    `DIFFERENCE_PREMIUM_UWAMOUNT`,
    `EXGRATIA_AMOUNT`,
    `UW_REMARK_MESSAGE`,
    `CREATION_DATE`,
    `PORTABILITY_OPTED_DESCR`,
    `SOURCE_DESCR`,
    `STRAIGHT_THROUGH_PROCESSING_DESCR`,
    `POLICY_TERM`,
    `ZONE_DESCR`,
    `CHANNEL_DESCR`,
    `ROOM_RENT_MODIFICATION_DESCR`,
    `ROOM_RENT_MODIFICATION`,
    `POLICY_SUB_STATUS`,
    `IS_ACH_SIOPTED_DESCR`,
    `DOCTOR_DISCOUNT_DESCR`,
    `GENERATE_POLICY_KIT_DESCR`,
    `STAFF_DISCOUNT_DESCR`,
    `POLICY_TRANSACTION_TYPE_DESCR`,
    `GST_WAIVER_OPTED_DESCR`,
    `PROCESS_TYPE_DESCR`,
    `IS_NRI_OCI_DESCR`,
    `PORT_TYPE_DESCR`,
    `IS_PEP_POLICY_DESCR`,
    `RULE_ENGINE_REFERRED_DESCR`,
    `POLICY_FREQUENCY_DESCR`,
    `POLICY_TYPE_OF_INSURANCE_DESCR`,
    `PPMCDISCOUNT_DESCR`,
    `NRIDISCOUNT_DESCR`,
    `IS_GOOD_PORT_DESCR`,
    `BRANCH_DESCR`,
    `LOYALITY_OPTION`,
    `EPOLICY_CONSENT`,
    `STATUS`,
    `VERSION`,
    `TYPE`,
    `CCS_APPLICATION_REF_NUM`,
    `POLICY_NUMBER`,
    `LAST_UPDATED_DATE`,
    FIRST_VALUE(`CREATION_DATE`) OVER (
      PARTITION BY `DERIVED_APPLICATION_ID`
      ORDER BY CASE WHEN `VERSION` = `MIN_VERSION` THEN 1 ELSE 2 END NULLS LAST
    ) AS `V1_CREATION_DATE`
  FROM (
    SELECT
      *,
      MIN(`VERSION`) OVER (PARTITION BY `DERIVED_APPLICATION_ID`) AS `MIN_VERSION`,
      ROW_NUMBER() OVER (
        PARTITION BY `DERIVED_APPLICATION_ID`
        ORDER BY CASE WHEN `STATUS` = 'APPROVED' THEN 1 ELSE 2 END NULLS LAST, `VERSION` DESC NULLS FIRST
      ) AS `RN`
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
    ) AS `DER`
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
), `MAIN_AGENTDETAIL` AS (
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
), `MAIN_BANCADET` AS (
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
), `MAIN_COVERAGETYPE` AS (
  SELECT
    `BASE_TABLE_ID`,
    `START_DATE`,
    `END_DATE`,
    `COVERAGE_TYPE_DESCR`
  FROM (
    SELECT
      `BASE_TABLE_ID`,
      `START_DATE`,
      `END_DATE`,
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
), `PH_CURRENT_ADDRESS` AS (
  SELECT
    `REL_PH_ID`,
    `CITY`,
    `STATE`,
    `PHONE_NUMBER_BUSINESS`,
    `PHONE_NUMBER_MOBILE`,
    `EMAIL_ADDRESS_1`,
    `CITIZENSHIP_COUNTRY_DESCR`,
    `CUST_NAME`,
    `PINCODE_ADDRESS`
  FROM (
    SELECT
      `REL_PH_1`.`ID` AS `REL_PH_ID`,
      `REL_PH_CITY`.`CITY` AS `CITY`,
      `REL_PH_CITY`.`PINCODE_ADDRESS_DESCR` AS `STATE`,
      `REL_PH_1`.`PHONE_NUMBER_BUSINESS` AS `PHONE_NUMBER_BUSINESS`,
      `REL_PH_1`.`PHONE_NUMBER_MOBILE` AS `PHONE_NUMBER_MOBILE`,
      `REL_PH_1`.`EMAIL_ADDRESS_1` AS `EMAIL_ADDRESS_1`,
      `REL_PH_1`.`CITIZENSHIP_COUNTRY_DESCR` AS `CITIZENSHIP_COUNTRY_DESCR`,
      `REL_PH_1`.`FIRST_NAME` || ' ' || `REL_PH_1`.`NAME` AS `CUST_NAME`,
      `REL_PH_CITY`.`PINCODE_ADDRESS` AS `PINCODE_ADDRESS`,
      ROW_NUMBER() OVER (
        PARTITION BY `REL_PH_1`.`ID`
        ORDER BY `REL_PH_1`.`ID` NULLS LAST, `REL_PH_CITY`.`START_DATE` DESC, `REL_PH_CITY`.`ID` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS `PH_1`
    LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS `REL_PH_1`
      ON `PH_1`.`RELA_ID_PERS` = `REL_PH_1`.`ID` AND `REL_PH_1`.is_deleted = 'N'
    LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_ADDRESSES_BV AS `REL_PH_CITY`
      ON `REL_PH_CITY`.`RELA_ID` = `REL_PH_1`.`ID`
      AND `REL_PH_CITY`.is_deleted = 'N'
      AND (
        `REL_PH_CITY`.`END_DATE` IS NULL
        OR CAST(`REL_PH_CITY`.`END_DATE` AS DATE) >= CURRENT_DATE
      )
    CROSS JOIN `ADDR_TYPE_CURRENT` AS `ATC`
    WHERE
      `PH_1`.is_deleted = 'N' AND `REL_PH_CITY`.`ADTY_ID` = `ATC`.`ID`
  ) AS _t
  WHERE
    _row_number = 1
), `MAIN_POLICYSETDATE` AS (
  SELECT
    `BASE_TABLE_ID`,
    `POLICY_SETTLEMENT_DATE`
  FROM (
    SELECT
      `BASE_TABLE_ID`,
      `START_DATE`,
      `POLICY_SETTLEMENT_DATE`,
      ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV
    WHERE
      is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
), `OLDEST_MEMBER_ENROLLMENT` AS (
  SELECT DISTINCT
    `ENR`.`POLI_ID`,
    `ENR`.`AGE`,
    `ENR`.`INSE_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `ENR`
  INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS `P_1`
    ON `ENR`.`POLI_ID` = `P_1`.`ID` AND `P_1`.is_deleted = 'N'
  INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE_1`
    ON `P_1`.`OLDEST_MEMBER_ON_POLICY` = `IE_1`.`CODE`
    AND `ENR`.`INSE_ID` = `IE_1`.`ID`
    AND `IE_1`.is_deleted = 'N'
  WHERE
    `ENR`.is_deleted = 'N'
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
), `MESSAGE_TBL` AS (
  SELECT
    `MESSAGE`,
    `POLI_ID`
  FROM (
    SELECT
      `M`.`MESSAGE`,
      `PM`.`POLI_ID`,
      ROW_NUMBER() OVER (PARTITION BY `PM`.`POLI_ID` ORDER BY `PM`.`LAST_UPDATED_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_MESSAGES_BV AS `PM`
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_MESSAGES_BV AS `M`
      ON `PM`.`MESS_ID` = `M`.`ID` AND `M`.`SEVERITY` = 'F' AND `M`.is_deleted = 'N'
    WHERE
      `PM`.is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
), `POL_ENROL` AS (
  SELECT
    `POLI_ID`,
    SUM(CAST(`DAY_1_PED_LOADING_AMOUNT` AS DECIMAL)) AS `DAY_1_PED_LOADING_AMOUNT`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV
  WHERE
    is_deleted = 'N'
  GROUP BY
    `POLI_ID`
), `DISCR` AS (
  SELECT
    `BASE_TABLE_ID`,
    `RAISE_REMARKS`
  FROM (
    SELECT
      `BASE_TABLE_ID`,
      `RAISE_REMARKS`,
      `RAISE_DATE`,
      ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `RAISE_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV
    WHERE
      is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
), `FIN_REG` AS (
  SELECT
    `APPLICATION_ID`,
    ARRAY_JOIN(
      TRANSFORM(
        ARRAY_SORT(
          COLLECT_LIST(STRUCT(`APPLICATION_ID` AS k0, CAST(`MODE_OF_PAYMENT_DESCR` AS STRING) AS v))
        ),
        x -> x.v
      ),
      ' ~ '
    ) AS `MODE_OF_PAYMENT_DESCR`,
    SUM(`AMOUNT`) AS `AMOUNT`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_REGISTRATIONS_BV
  WHERE
    `CODE_TYPE` = 'BILL' AND is_deleted = 'N'
  GROUP BY
    `APPLICATION_ID`
)
SELECT
  `PV`.`CODE`,
  CAST(`PV`.`POLICY_NUMBER` AS STRING),
  `PV`.`STATUS` AS `IND_LAST_APPROVED_VERSION`,
  CAST(`PV`.`OLDEST_MEMBER_ON_POLICY` AS STRING),
  `PV`.`PLAN_NAME`,
  `PV`.`LAST_UPDATED_DATE`,
  COALESCE(`AGDET`.`AGENT_CODE`, `BANCADET`.`AGENT_CODE`) AS `AGENT_CODE`,
  `AGDET`.`AM_RM_CODE`,
  `AGDET`.`AM_RM_NAME`,
  `AGDET`.`TELESALES_CODE`,
  `AGDET`.`TELESALES_NAME`,
  `AG`.`FIRST_NAME` || ' ' || `AG`.`MIDDLE_NAME` AS `Agent_NAME`,
  `BANCADET`.`LG_CODE`,
  `BANCADET`.`LG_NAME`,
  `BANCADET`.`SP_CODE`,
  `BANCADET`.`SP_NAME`,
  `BANCADET`.`BRANCH_NAME` AS `Banca_Branch`,
  `BANCADET`.`BRANCH_CODE` AS `Banca_Branch_CODE`,
  `BANCADET`.`BANK_CUSTOMER_ID`,
  `PSD`.`POLICY_SETTLEMENT_DATE`,
  `PV`.`LOYALITY_OPTION`,
  `PV`.`EPOLICY_CONSENT`,
  `CONTRP`.`END_DATE` AS `Policy_END_DATE`,
  `CONTRP`.`START_DATE` AS `Policy_START_DATE`,
  CAST(`COVT`.`BASE_TABLE_ID` AS STRING),
  `COVT`.`END_DATE` AS `COVERAGETYPE_END_DATE`,
  `COVT`.`START_DATE` AS `COVERAGETYPE_START_DATE`,
  `COVT`.`COVERAGE_TYPE_DESCR` AS `COVERAGETYPE`,
  `PV`.`BRANCH_DESCR`,
  `PV`.`V1_CREATION_DATE` AS `Application_Creation_Date`,
  `PV`.`NRIDISCOUNT_DESCR`,
  `PV`.`IS_GOOD_PORT_DESCR`,
  `PV`.`CHANNEL_DESCR`,
  `PV`.`ROOM_RENT_MODIFICATION_DESCR`,
  `PV`.`ROOM_RENT_MODIFICATION`,
  `PV`.`ZONE_DESCR`,
  `PV`.`PORTABILITY_OPTED_DESCR`,
  `PV`.`SOURCE_DESCR`,
  CASE WHEN `PV`.`UW_REMARK_MESSAGE` IS NULL THEN 'Yes' ELSE 'No' END AS `STRAIGHT_THROUGH_PROCESSING_DESCR`,
  `PV`.`POLICY_TERM`,
  `PV`.`IS_ACH_SIOPTED_DESCR`,
  `PV`.`DOCTOR_DISCOUNT_DESCR`,
  `PV`.`GENERATE_POLICY_KIT_DESCR`,
  `PV`.`STAFF_DISCOUNT_DESCR`,
  `PV`.`POLICY_TRANSACTION_TYPE_DESCR`,
  `PV`.`GST_WAIVER_OPTED_DESCR`,
  `PV`.`PROCESS_TYPE_DESCR`,
  `PV`.`POLICY_SUB_STATUS`,
  `PV`.`IS_NRI_OCI_DESCR`,
  `PV`.`PORT_TYPE_DESCR`,
  `PV`.`IS_PEP_POLICY_DESCR`,
  `PV`.`RULE_ENGINE_REFERRED_DESCR`,
  `PV`.`POLICY_FREQUENCY_DESCR`,
  `PV`.`POLICY_TYPE_OF_INSURANCE_DESCR`,
  `PV`.`PPMCDISCOUNT_DESCR`,
  `PV`.`STATUS`,
  `PV`.`VERSION`,
  `PV`.`TYPE`,
  `PV`.`CHILD_COVERED`,
  CAST(`PV`.`APPLICATION_ID` AS STRING) AS `APPLICATION_ID`,
  `PV`.`ADULTS_COVERED`,
  `PV`.`CCS_APPLICATION_REF_NUM`,
  `PV`.`PAYMENT_AMOUNT`,
  `PV`.`TOTAL_PREM_INC_PED`,
  `PV`.`PREMIUM_AMOUNT`,
  CAST(`PV`.`CURRENT_POLICY_HOLDER` AS STRING),
  `OME`.`AGE` AS `OLDEST_MEMBER_AGE`,
  `REL_OLDEST`.`FIRST_NAME` AS `OLDEST_MEMBER_FIRST_NAME`,
  `REL_OLDEST`.`DATE_OF_BIRTH` AS `OLDEST_MEMBER_DOB`,
  `REL_PH`.`DATE_OF_BIRTH` AS `POLICYHOLDER_DOB`,
  `PH_CA`.`CITY` AS `POLICYHOLDER_CITY`,
  `PH_CA`.`STATE` AS `POLICYHOLDER_STATE`,
  `PH_CA`.`PHONE_NUMBER_BUSINESS` AS `PH_PHONE`,
  `PH_CA`.`PHONE_NUMBER_MOBILE` AS `PH_MOBILE`,
  `PH_CA`.`EMAIL_ADDRESS_1` AS `PH_EMAIL`,
  `PH_CA`.`CUST_NAME`,
  `PV`.`UW_CALC_PREMIUM_AMOUNT` AS `FINAL_PREMIUM_AMOUNT`,
  `PV`.`SOURCING_PREMIUM_AMOUNT`,
  `PV`.`INWARD_PREMIUM`,
  `APP_WF`.`CURRENT_QC_BUCKET_DESCR`,
  `APP_WF`.`PREVIOUS_BUCKET_DESCR`,
  `APP_WF`.`TIMESTAMP` AS `CURRENT_QC_BUCKET_TIME`,
  `APP_WF`.`TURNAROUND_TIME` AS `QC_TAT`,
  `PV`.`UW_REMARK_MESSAGE`,
  `EMI`.`EMI_PROVIDER_NAME`,
  `MT`.`MESSAGE`,
  `DISCR`.`RAISE_REMARKS`,
  `POL_ENROL`.`DAY_1_PED_LOADING_AMOUNT`,
  `PH_CA`.`CITIZENSHIP_COUNTRY_DESCR` AS `PROPOSER_CITIZENSHIP_COUNTRY`,
  `PV`.`DIFFERENCE_PREMIUM_UWAMOUNT` AS `Short_Excess_AMT`,
  `PV`.`EXGRATIA_AMOUNT`,
  `PPDP`.`REASON_FOR_CANCELLATION`,
  `FRG`.`MODE_OF_PAYMENT_DESCR` || '#' || `FRG`.`AMOUNT` AS `FIN_TAB_AMT`,
  `PPDP`.`CANC_EFFECTIVE_DATE`,
  CURRENT_TIMESTAMP() AS `LAST_REFRESH`,
  `PH_CA`.`PINCODE_ADDRESS`
FROM `POL_VERSION` AS `PV`
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS `CONTRP`
  ON `CONTRP`.`POLI_ID` = `PV`.`ID`
LEFT JOIN `MAIN_AGENTDETAIL` AS `AGDET`
  ON `AGDET`.`BASE_TABLE_ID` = `PV`.`ID`
LEFT JOIN `MAIN_BANCADET` AS `BANCADET`
  ON `BANCADET`.`BASE_TABLE_ID` = `PV`.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_AGENTS_BV AS `AG`
  ON `AG`.`CODE` = COALESCE(`AGDET`.`AGENT_CODE`, `BANCADET`.`AGENT_CODE`)
  AND `AG`.is_deleted = 'N'
LEFT JOIN `MAIN_COVERAGETYPE` AS `COVT`
  ON `COVT`.`BASE_TABLE_ID` = `PV`.`ID`
LEFT JOIN `MAIN_POLICYSETDATE` AS `PSD`
  ON `PSD`.`BASE_TABLE_ID` = `PV`.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
  ON `PV`.`OLDEST_MEMBER_ON_POLICY` = `IE`.`CODE` AND `IE`.is_deleted = 'N'
LEFT JOIN `OLDEST_MEMBER_ENROLLMENT` AS `OME`
  ON `OME`.`POLI_ID` = `PV`.`ID` AND `OME`.`INSE_ID` = `IE`.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS `REL_OLDEST`
  ON `IE`.`CODE` = `REL_OLDEST`.`CODE` AND `REL_OLDEST`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS `PH`
  ON `PH`.`POLI_ID` = `PV`.`ID` AND `PH`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS `REL_PH`
  ON `PH`.`RELA_ID_PERS` = `REL_PH`.`ID` AND `REL_PH`.is_deleted = 'N'
LEFT JOIN `PH_CURRENT_ADDRESS` AS `PH_CA`
  ON `PH_CA`.`REL_PH_ID` = `REL_PH`.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_EMIRECORD_BV AS `EMI`
  ON `EMI`.`BASE_TABLE_ID` = `PV`.`ID` AND `EMI`.is_deleted = 'N'
LEFT JOIN `APP_WF`
  ON `APP_WF`.`POLICY_GID` = `PV`.`GID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV AS `PPDP`
  ON `PPDP`.`BASE_TABLE_ID` = `PV`.`ID` AND `PPDP`.is_deleted = 'N'
LEFT JOIN `MESSAGE_TBL` AS `MT`
  ON `MT`.`POLI_ID` = `PV`.`ID`
LEFT JOIN `DISCR`
  ON `DISCR`.`BASE_TABLE_ID` = `APP_WF`.`ID`
LEFT JOIN `POL_ENROL`
  ON `POL_ENROL`.`POLI_ID` = `PV`.`ID`
LEFT JOIN `FIN_REG` AS `FRG`
  ON `FRG`.`APPLICATION_ID` = `PV`.`APPLICATION_ID`
"""), ['CODE', 'POLICY_NUMBER', 'IND_LAST_APPROVED_VERSION', 'OLDEST_MEMBER_ON_POLICY', 'PLAN_NAME', 'LAST_UPDATED_DATE', 'AGENT_CODE', 'AM_RM_CODE', 'AM_RM_NAME', 'TELESALES_CODE', 'TELESALES_NAME', 'Agent_NAME', 'LG_CODE', 'LG_NAME', 'SP_CODE', 'SP_NAME', 'Banca_Branch', 'Banca_Branch_CODE', 'BANK_CUSTOMER_ID', 'POLICY_SETTLEMENT_DATE', 'LOYALITY_OPTION', 'EPOLICY_CONSENT', 'Policy_END_DATE', 'Policy_START_DATE', 'BASE_TABLE_ID', 'COVERAGETYPE_END_DATE', 'COVERAGETYPE_START_DATE', 'COVERAGETYPE', 'BRANCH_DESCR', 'Application_Creation_Date', 'NRIDISCOUNT_DESCR', 'IS_GOOD_PORT_DESCR', 'CHANNEL_DESCR', 'ROOM_RENT_MODIFICATION_DESCR', 'ROOM_RENT_MODIFICATION', 'ZONE_DESCR', 'PORTABILITY_OPTED_DESCR', 'SOURCE_DESCR', 'STRAIGHT_THROUGH_PROCESSING_DESCR', 'POLICY_TERM', 'IS_ACH_SIOPTED_DESCR', 'DOCTOR_DISCOUNT_DESCR', 'GENERATE_POLICY_KIT_DESCR', 'STAFF_DISCOUNT_DESCR', 'POLICY_TRANSACTION_TYPE_DESCR', 'GST_WAIVER_OPTED_DESCR', 'PROCESS_TYPE_DESCR', 'POLICY_SUB_STATUS', 'IS_NRI_OCI_DESCR', 'PORT_TYPE_DESCR', 'IS_PEP_POLICY_DESCR', 'RULE_ENGINE_REFERRED_DESCR', 'POLICY_FREQUENCY_DESCR', 'POLICY_TYPE_OF_INSURANCE_DESCR', 'PPMCDISCOUNT_DESCR', 'STATUS', 'VERSION', 'TYPE', 'CHILD_COVERED', 'APPLICATION_ID', 'ADULTS_COVERED', 'CCS_APPLICATION_REF_NUM', 'PAYMENT_AMOUNT', 'TOTAL_PREM_INC_PED', 'PREMIUM_AMOUNT', 'CURRENT_POLICY_HOLDER', 'OLDEST_MEMBER_AGE', 'OLDEST_MEMBER_FIRST_NAME', 'OLDEST_MEMBER_DOB', 'POLICYHOLDER_DOB', 'POLICYHOLDER_CITY', 'POLICYHOLDER_STATE', 'PH_PHONE', 'PH_MOBILE', 'PH_EMAIL', 'CUST_NAME', 'FINAL_PREMIUM_AMOUNT', 'SOURCING_PREMIUM_AMOUNT', 'INWARD_PREMIUM', 'CURRENT_QC_BUCKET_DESCR', 'PREVIOUS_BUCKET_DESCR', 'CURRENT_QC_BUCKET_TIME', 'QC_TAT', 'UW_REMARK_MESSAGE', 'EMI_PROVIDER_NAME', 'MESSAGE', 'RAISE_REMARKS', 'DAY_1_PED_LOADING_AMOUNT', 'PROPOSER_CITIZENSHIP_COUNTRY', 'Short_Excess_AMT', 'EXGRATIA_AMOUNT', 'REASON_FOR_CANCELLATION', 'FIN_TAB_AMT', 'CANC_EFFECTIVE_DATE', 'LAST_REFRESH', 'PINCODE_ADDRESS'])
    df_row1 = talend_schema(df_row1, [('CODE', 'BigDecimal'), ('POLICY_NUMBER', 'String'), ('IND_LAST_APPROVED_VERSION', 'String'), ('OLDEST_MEMBER_ON_POLICY', 'String'), ('PLAN_NAME', 'String'), ('LAST_UPDATED_DATE', 'Date'), ('AGENT_CODE', 'String'), ('AM_RM_CODE', 'String'), ('AM_RM_NAME', 'String'), ('TELESALES_CODE', 'String'), ('TELESALES_NAME', 'String'), ('Agent_NAME', 'String'), ('LG_CODE', 'String'), ('LG_NAME', 'String'), ('SP_CODE', 'String'), ('SP_NAME', 'String'), ('Banca_Branch', 'String'), ('Banca_Branch_CODE', 'String'), ('BANK_CUSTOMER_ID', 'String'), ('POLICY_SETTLEMENT_DATE', 'Date'), ('LOYALITY_OPTION', 'String'), ('EPOLICY_CONSENT', 'String'), ('Policy_END_DATE', 'Date'), ('Policy_START_DATE', 'Date'), ('BASE_TABLE_ID', 'String'), ('COVERAGETYPE_END_DATE', 'String'), ('COVERAGETYPE_START_DATE', 'Date'), ('COVERAGETYPE', 'String'), ('BRANCH_DESCR', 'String'), ('Application_Creation_Date', 'Date'), ('NRIDISCOUNT_DESCR', 'String'), ('IS_GOOD_PORT_DESCR', 'String'), ('CHANNEL_DESCR', 'String'), ('ROOM_RENT_MODIFICATION_DESCR', 'String'), ('ROOM_RENT_MODIFICATION', 'String'), ('ZONE_DESCR', 'String'), ('PORTABILITY_OPTED_DESCR', 'String'), ('SOURCE_DESCR', 'String'), ('STRAIGHT_THROUGH_PROCESSING_DESCR', 'String'), ('POLICY_TERM', 'String'), ('IS_ACH_SIOPTED_DESCR', 'String'), ('DOCTOR_DISCOUNT_DESCR', 'String'), ('GENERATE_POLICY_KIT_DESCR', 'String'), ('STAFF_DISCOUNT_DESCR', 'String'), ('POLICY_TRANSACTION_TYPE_DESCR', 'String'), ('GST_WAIVER_OPTED_DESCR', 'String'), ('PROCESS_TYPE_DESCR', 'String'), ('POLICY_SUB_STATUS', 'String'), ('IS_NRI_OCI_DESCR', 'String'), ('PORT_TYPE_DESCR', 'String'), ('IS_PEP_POLICY_DESCR', 'String'), ('RULE_ENGINE_REFERRED_DESCR', 'String'), ('POLICY_FREQUENCY_DESCR', 'String'), ('POLICY_TYPE_OF_INSURANCE_DESCR', 'String'), ('PPMCDISCOUNT_DESCR', 'String'), ('STATUS', 'String'), ('VERSION', 'BigDecimal'), ('TYPE', 'String'), ('CHILD_COVERED', 'BigDecimal'), ('APPLICATION_ID', 'String'), ('ADULTS_COVERED', 'BigDecimal'), ('CCS_APPLICATION_REF_NUM', 'String'), ('PAYMENT_AMOUNT', 'BigDecimal'), ('TOTAL_PREM_INC_PED', 'BigDecimal'), ('PREMIUM_AMOUNT', 'BigDecimal'), ('CURRENT_POLICY_HOLDER', 'String'), ('OLDEST_MEMBER_AGE', 'String'), ('OLDEST_MEMBER_FIRST_NAME', 'String'), ('OLDEST_MEMBER_DOB', 'Date'), ('POLICYHOLDER_DOB', 'Date'), ('POLICYHOLDER_CITY', 'String'), ('POLICYHOLDER_STATE', 'String'), ('PH_PHONE', 'String'), ('PH_MOBILE', 'String'), ('PH_EMAIL', 'String'), ('CUST_NAME', 'String'), ('FINAL_PREMIUM_AMOUNT', 'BigDecimal'), ('SOURCING_PREMIUM_AMOUNT', 'BigDecimal'), ('INWARD_PREMIUM', 'String'), ('CURRENT_QC_BUCKET_DESCR', 'String'), ('PREVIOUS_BUCKET_DESCR', 'String'), ('CURRENT_QC_BUCKET_TIME', 'Date'), ('QC_TAT', 'String'), ('UW_REMARK_MESSAGE', 'String'), ('EMI_PROVIDER_NAME', 'String'), ('MESSAGE', 'String'), ('RAISE_REMARKS', 'String'), ('DAY_1_PED_LOADING_AMOUNT', 'BigDecimal'), ('PROPOSER_CITIZENSHIP_COUNTRY', 'String'), ('Short_Excess_AMT', 'BigDecimal'), ('EXGRATIA_AMOUNT', 'BigDecimal'), ('REASON_FOR_CANCELLATION', 'String'), ('FIN_TAB_AMT', 'String'), ('CANC_EFFECTIVE_DATE', 'Date'), ('LAST_REFRESH', 'Date'), ('PINCODE_ADDRESS', 'String')])
    # --- tPostgresqlInput tDBInput_3 (agent_to_channel_temp)
    df_row2 = by_position(read_sql(f"""
SELECT DISTINCT
  UPPER(TRIM(agent_code)) AS agent_code,
  UPPER(TRIM(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
"""), ['agent_code', 'sub_channel_id'])
    df_row2 = talend_schema(df_row2, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_4 (employee_master)
    df_row7 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(employee_code)) AS employee_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'sub_channel_id'])
    df_row7 = talend_schema(df_row7, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_5 (channel_master)
    df_row8 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row8 = talend_schema(df_row8, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_6 (FIN_REGISTRATIONS_BV)
    df_row11 = by_position(read_sql(f"""
SELECT
  `APPLICATION_ID`,
  `PAN_NUMBER`,
  `BANK_ACCOUNT_NUMBER`,
  `MODE_OF_PAYMENT_DESCR`
FROM (
  SELECT
    `APPLICATION_ID`,
    `PAN_NUMBER`,
    `BANK_ACCOUNT_NUMBER`,
    `MODE_OF_PAYMENT_DESCR`,
    ROW_NUMBER() OVER (PARTITION BY `APPLICATION_ID` ORDER BY `LAST_UPDATED_DATE` DESC NULLS FIRST) AS `RWN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_REGISTRATIONS_BV
  WHERE
    `CODE_TYPE` = 'BILL' AND is_deleted = 'N'
) AS `AB`
WHERE
  `RWN` = 1
"""), ['APPLICATION_ID', 'PAN_NUMBER', 'BANK_ACCOUNT_NUMBER', 'MODE_OF_PAYMENT_DESCR'])
    df_row11 = talend_schema(df_row11, [('APPLICATION_ID', 'String'), ('PAN_NUMBER', 'String'), ('BANK_ACCOUNT_NUMBER', 'String'), ('MODE_OF_PAYMENT_DESCR', 'String')])
    # --- tPostgresqlInput tDBInput_7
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
  GROUP BY
    `DERIVED_APPLICATION_ID`
)
SELECT DISTINCT
  CAST(A.`CODE` AS DECIMAL),
  D.`PRODUCT_ID`,
  E.`NOMINEE_NAME`,
  E.`NOMINEE_RELATIONSHIP`
FROM `POL_POLICIES_DERIVED` AS A
INNER JOIN `POL_POLICIES_BASE` AS BASE
  ON A.`DERIVED_APPLICATION_ID` = BASE.`DERIVED_APPLICATION_ID`
  AND A.`VERSION` = BASE.`MIN_VERSION`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS B
  ON A.`ID` = B.`POLI_ID` AND B.`is_deleted` = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS C
  ON B.`ID` = C.`POEN_ID` AND C.`is_deleted` = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS D
  ON C.`ENPR_ID` = D.`ID` AND D.`is_deleted` = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_NOMINEEDETAILS_BV AS E
  ON A.`ID` = E.`BASE_TABLE_ID` AND E.`is_deleted` = 'N'
"""), ['CODE', 'PRODUCT_ID', 'NOMINEE_NAME', 'NOMINEE_RELATIONSHIP'])
    df_row12 = talend_schema(df_row12, [('CODE', 'BigDecimal'), ('PRODUCT_ID', 'String'), ('NOMINEE_NAME', 'String'), ('NOMINEE_RELATIONSHIP', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.AGENT_CODE")).eqNullSafe(F.col("row2.agent_code")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.AM_RM_CODE")).eqNullSafe(F.col("row7.employee_code")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.APPLICATION_ID")).eqNullSafe(F.col("row11.APPLICATION_ID")), 'left')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.CODE")).eqNullSafe(F.col("row12.CODE")), 'left')
    df_out1 = _m.select(
    F.col("row1.CODE").alias('CODE'),
    F.col("row1.POLICY_NUMBER").alias('POLICY_NUMBER'),
    F.col("row1.IND_LAST_APPROVED_VERSION").alias('IND_LAST_APPROVED_VERSION'),
    F.col("row1.OLDEST_MEMBER_ON_POLICY").alias('OLDEST_MEMBER_ON_POLICY'),
    F.col("row1.PLAN_NAME").alias('PLAN_NAME'),
    F.col("row1.LAST_UPDATED_DATE").alias('LAST_UPDATED_DATE'),
    F.col("row1.AGENT_CODE").alias('AGENT_CODE'),
    F.col("row1.AM_RM_CODE").alias('AM_RM_CODE'),
    F.col("row1.AM_RM_NAME").alias('AM_RM_NAME'),
    F.col("row1.TELESALES_CODE").alias('TELESALES_CODE'),
    F.col("row1.TELESALES_NAME").alias('TELESALES_NAME'),
    F.col("row1.Agent_NAME").alias('Agent_NAME'),
    F.col("row1.LG_CODE").alias('LG_CODE'),
    F.col("row1.LG_NAME").alias('LG_NAME'),
    F.col("row1.SP_CODE").alias('SP_CODE'),
    F.col("row1.SP_NAME").alias('SP_NAME'),
    F.col("row1.Banca_Branch").alias('Banca_Branch'),
    F.col("row1.Banca_Branch_CODE").alias('Banca_Branch_CODE'),
    F.col("row1.BANK_CUSTOMER_ID").alias('BANK_CUSTOMER_ID'),
    F.col("row1.POLICY_SETTLEMENT_DATE").alias('POLICY_SETTLEMENT_DATE'),
    F.col("row1.LOYALITY_OPTION").alias('LOYALITY_OPTION'),
    F.col("row1.EPOLICY_CONSENT").alias('EPOLICY_CONSENT'),
    F.col("row1.Policy_END_DATE").alias('Policy_END_DATE'),
    F.col("row1.Policy_START_DATE").alias('Policy_START_DATE'),
    F.col("row1.BASE_TABLE_ID").alias('BASE_TABLE_ID'),
    F.col("row1.COVERAGETYPE_END_DATE").alias('COVERAGETYPE_END_DATE'),
    F.col("row1.COVERAGETYPE_START_DATE").alias('COVERAGETYPE_START_DATE'),
    F.col("row1.COVERAGETYPE").alias('COVERAGETYPE'),
    F.col("row1.BRANCH_DESCR").alias('BRANCH_DESCR'),
    F.col("row1.Application_Creation_Date").alias('Application_Creation_Date'),
    F.col("row1.NRIDISCOUNT_DESCR").alias('NRIDISCOUNT_DESCR'),
    F.col("row1.IS_GOOD_PORT_DESCR").alias('IS_GOOD_PORT_DESCR'),
    F.col("row1.CHANNEL_DESCR").alias('CHANNEL_DESCR'),
    F.col("row1.ROOM_RENT_MODIFICATION_DESCR").alias('ROOM_RENT_MODIFICATION_DESCR'),
    F.col("row1.ROOM_RENT_MODIFICATION").alias('ROOM_RENT_MODIFICATION'),
    F.col("row1.ZONE_DESCR").alias('ZONE_DESCR'),
    F.col("row1.PORTABILITY_OPTED_DESCR").alias('PORTABILITY_OPTED_DESCR'),
    F.col("row1.SOURCE_DESCR").alias('SOURCE_DESCR'),
    F.col("row1.STRAIGHT_THROUGH_PROCESSING_DESCR").alias('STRAIGHT_THROUGH_PROCESSING_DESCR'),
    F.col("row1.POLICY_TERM").alias('POLICY_TERM'),
    F.col("row1.IS_ACH_SIOPTED_DESCR").alias('IS_ACH_SIOPTED_DESCR'),
    F.col("row1.DOCTOR_DISCOUNT_DESCR").alias('DOCTOR_DISCOUNT_DESCR'),
    F.col("row1.GENERATE_POLICY_KIT_DESCR").alias('GENERATE_POLICY_KIT_DESCR'),
    F.col("row1.STAFF_DISCOUNT_DESCR").alias('STAFF_DISCOUNT_DESCR'),
    F.col("row1.POLICY_TRANSACTION_TYPE_DESCR").alias('POLICY_TRANSACTION_TYPE_DESCR'),
    F.col("row1.GST_WAIVER_OPTED_DESCR").alias('GST_WAIVER_OPTED_DESCR'),
    F.col("row1.PROCESS_TYPE_DESCR").alias('PROCESS_TYPE_DESCR'),
    F.col("row1.POLICY_SUB_STATUS").alias('POLICY_SUB_STATUS'),
    F.col("row1.IS_NRI_OCI_DESCR").alias('IS_NRI_OCI_DESCR'),
    F.col("row1.PORT_TYPE_DESCR").alias('PORT_TYPE_DESCR'),
    F.col("row1.IS_PEP_POLICY_DESCR").alias('IS_PEP_POLICY_DESCR'),
    F.col("row1.RULE_ENGINE_REFERRED_DESCR").alias('RULE_ENGINE_REFERRED_DESCR'),
    F.col("row1.POLICY_FREQUENCY_DESCR").alias('POLICY_FREQUENCY_DESCR'),
    F.col("row1.POLICY_TYPE_OF_INSURANCE_DESCR").alias('POLICY_TYPE_OF_INSURANCE_DESCR'),
    F.col("row1.PPMCDISCOUNT_DESCR").alias('PPMCDISCOUNT_DESCR'),
    F.col("row1.STATUS").alias('STATUS'),
    F.col("row1.VERSION").alias('VERSION'),
    F.col("row1.TYPE").alias('TYPE'),
    F.col("row1.CHILD_COVERED").alias('CHILD_COVERED'),
    F.col("row1.APPLICATION_ID").alias('APPLICATION_ID'),
    F.col("row1.ADULTS_COVERED").alias('ADULTS_COVERED'),
    F.col("row1.CCS_APPLICATION_REF_NUM").alias('CCS_APPLICATION_REF_NUM'),
    F.col("row1.PAYMENT_AMOUNT").alias('PAYMENT_AMOUNT'),
    F.col("row1.TOTAL_PREM_INC_PED").alias('TOTAL_PREM_INC_PED'),
    F.col("row1.PREMIUM_AMOUNT").alias('PREMIUM_AMOUNT'),
    F.col("row1.CURRENT_POLICY_HOLDER").alias('CURRENT_POLICY_HOLDER'),
    F.col("row1.OLDEST_MEMBER_AGE").alias('OLDEST_MEMBER_AGE'),
    F.col("row1.OLDEST_MEMBER_FIRST_NAME").alias('OLDEST_MEMBER_FIRST_NAME'),
    F.col("row1.OLDEST_MEMBER_DOB").alias('OLDEST_MEMBER_DOB'),
    F.col("row1.POLICYHOLDER_DOB").alias('POLICYHOLDER_DOB'),
    F.col("row1.POLICYHOLDER_CITY").alias('POLICYHOLDER_CITY'),
    F.col("row1.POLICYHOLDER_STATE").alias('POLICYHOLDER_STATE'),
    F.col("row1.PH_PHONE").alias('PH_PHONE'),
    F.col("row1.PH_MOBILE").alias('PH_MOBILE'),
    F.col("row1.PH_EMAIL").alias('PH_EMAIL'),
    F.col("row1.CUST_NAME").alias('CUST_NAME'),
    F.col("row1.FINAL_PREMIUM_AMOUNT").alias('FINAL_PREMIUM_AMOUNT'),
    F.col("row1.SOURCING_PREMIUM_AMOUNT").alias('SOURCING_PREMIUM_AMOUNT'),
    F.col("row1.INWARD_PREMIUM").alias('INWARD_PREMIUM'),
    F.col("row1.CURRENT_QC_BUCKET_DESCR").alias('CURRENT_QC_BUCKET_DESCR'),
    F.col("row1.PREVIOUS_BUCKET_DESCR").alias('PREVIOUS_BUCKET_DESCR'),
    F.col("row1.CURRENT_QC_BUCKET_TIME").alias('CURRENT_QC_BUCKET_TIME'),
    F.col("row1.QC_TAT").alias('QC_TAT'),
    F.col("row1.UW_REMARK_MESSAGE").alias('UW_REMARK_MESSAGE'),
    F.col("row1.EMI_PROVIDER_NAME").alias('EMI_PROVIDER_NAME'),
    F.col("row1.MESSAGE").alias('MESSAGE'),
    F.col("row1.RAISE_REMARKS").alias('RAISE_REMARKS'),
    F.col("row1.DAY_1_PED_LOADING_AMOUNT").alias('DAY_1_PED_LOADING_AMOUNT'),
    F.col("row1.PROPOSER_CITIZENSHIP_COUNTRY").alias('PROPOSER_CITIZENSHIP_COUNTRY'),
    F.col("row1.Short_Excess_AMT").alias('Short_Excess_AMT'),
    F.col("row1.EXGRATIA_AMOUNT").alias('EXGRATIA_AMOUNT'),
    F.col("row1.REASON_FOR_CANCELLATION").alias('REASON_FOR_CANCELLATION'),
    F.col("row1.FIN_TAB_AMT").alias('FIN_TAB_AMT'),
    F.col("row1.CANC_EFFECTIVE_DATE").alias('CANC_EFFECTIVE_DATE'),
    F.col("row1.LAST_REFRESH").alias('LAST_REFRESH'),
    F.when(ISNULL(F.col("row2.sub_channel_id")), F.col("row7.sub_channel_id")).otherwise(F.col("row2.sub_channel_id")).alias('sub_channel_id'),
    F.col("row1.PINCODE_ADDRESS").alias('PINCODE_ADDRESS'),
    F.col("row11.PAN_NUMBER").alias('PAN_NUMBER'),
    F.col("row11.BANK_ACCOUNT_NUMBER").alias('BANK_ACCOUNT_NUMBER'),
    F.col("row12.PRODUCT_ID").alias('PRODUCT_CODE'),
    F.col("row12.NOMINEE_NAME").alias('NOMINEE_NAME'),
    F.col("row12.NOMINEE_RELATIONSHIP").alias('NOMINEE_RELATIONSHIP'),
    F.col("row11.MODE_OF_PAYMENT_DESCR").alias('MODE_OF_PAYMENT')
)
    # --- tMap tMap_3
    _m = df_out1.alias('out1')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("out1.sub_channel_id")), F.lit(None)).otherwise(UPCASE(F.col("out1.sub_channel_id")))).eqNullSafe(F.col("row8.sub_channel_id")), 'left')
    df_out2 = _m.select(
    F.col("out1.CODE").alias('CODE'),
    F.col("out1.POLICY_NUMBER").alias('POLICY_NUMBER'),
    F.col("out1.IND_LAST_APPROVED_VERSION").alias('IND_LAST_APPROVED_VERSION'),
    F.col("out1.OLDEST_MEMBER_ON_POLICY").alias('OLDEST_MEMBER_ON_POLICY'),
    F.col("out1.PLAN_NAME").alias('PLAN_NAME'),
    F.col("out1.LAST_UPDATED_DATE").alias('LAST_UPDATED_DATE'),
    F.col("out1.AGENT_CODE").alias('AGENT_CODE'),
    F.col("out1.AM_RM_CODE").alias('AM_RM_CODE'),
    F.col("out1.AM_RM_NAME").alias('AM_RM_NAME'),
    F.col("out1.TELESALES_CODE").alias('TELESALES_CODE'),
    F.col("out1.TELESALES_NAME").alias('TELESALES_NAME'),
    F.col("out1.Agent_NAME").alias('Agent_NAME'),
    F.col("out1.LG_CODE").alias('LG_CODE'),
    F.col("out1.LG_NAME").alias('LG_NAME'),
    F.col("out1.SP_CODE").alias('SP_CODE'),
    F.col("out1.SP_NAME").alias('SP_NAME'),
    F.col("out1.Banca_Branch").alias('Banca_Branch'),
    F.col("out1.Banca_Branch_CODE").alias('Banca_Branch_CODE'),
    F.col("out1.BANK_CUSTOMER_ID").alias('BANK_CUSTOMER_ID'),
    F.col("out1.POLICY_SETTLEMENT_DATE").alias('POLICY_SETTLEMENT_DATE'),
    F.col("out1.LOYALITY_OPTION").alias('LOYALITY_OPTION'),
    F.col("out1.EPOLICY_CONSENT").alias('EPOLICY_CONSENT'),
    F.col("out1.Policy_END_DATE").alias('Policy_END_DATE'),
    F.col("out1.Policy_START_DATE").alias('Policy_START_DATE'),
    F.col("out1.BASE_TABLE_ID").alias('BASE_TABLE_ID'),
    F.col("out1.COVERAGETYPE_END_DATE").alias('COVERAGETYPE_END_DATE'),
    F.col("out1.COVERAGETYPE_START_DATE").alias('COVERAGETYPE_START_DATE'),
    F.col("out1.COVERAGETYPE").alias('COVERAGETYPE'),
    F.col("out1.BRANCH_DESCR").alias('BRANCH_DESCR'),
    F.col("out1.Application_Creation_Date").alias('Application_Creation_Date'),
    F.col("out1.NRIDISCOUNT_DESCR").alias('NRIDISCOUNT_DESCR'),
    F.col("out1.IS_GOOD_PORT_DESCR").alias('IS_GOOD_PORT_DESCR'),
    F.col("out1.CHANNEL_DESCR").alias('CHANNEL_DESCR'),
    F.col("out1.ROOM_RENT_MODIFICATION_DESCR").alias('ROOM_RENT_MODIFICATION_DESCR'),
    F.col("out1.ROOM_RENT_MODIFICATION").alias('ROOM_RENT_MODIFICATION'),
    F.col("out1.ZONE_DESCR").alias('ZONE_DESCR'),
    F.col("out1.PORTABILITY_OPTED_DESCR").alias('PORTABILITY_OPTED_DESCR'),
    F.col("out1.SOURCE_DESCR").alias('SOURCE_DESCR'),
    F.col("out1.STRAIGHT_THROUGH_PROCESSING_DESCR").alias('STRAIGHT_THROUGH_PROCESSING_DESCR'),
    F.col("out1.POLICY_TERM").alias('POLICY_TERM'),
    F.col("out1.IS_ACH_SIOPTED_DESCR").alias('IS_ACH_SIOPTED_DESCR'),
    F.col("out1.DOCTOR_DISCOUNT_DESCR").alias('DOCTOR_DISCOUNT_DESCR'),
    F.col("out1.GENERATE_POLICY_KIT_DESCR").alias('GENERATE_POLICY_KIT_DESCR'),
    F.col("out1.STAFF_DISCOUNT_DESCR").alias('STAFF_DISCOUNT_DESCR'),
    F.col("out1.POLICY_TRANSACTION_TYPE_DESCR").alias('POLICY_TRANSACTION_TYPE_DESCR'),
    F.col("out1.GST_WAIVER_OPTED_DESCR").alias('GST_WAIVER_OPTED_DESCR'),
    F.col("out1.PROCESS_TYPE_DESCR").alias('PROCESS_TYPE_DESCR'),
    F.col("out1.POLICY_SUB_STATUS").alias('POLICY_SUB_STATUS'),
    F.col("out1.IS_NRI_OCI_DESCR").alias('IS_NRI_OCI_DESCR'),
    F.col("out1.PORT_TYPE_DESCR").alias('PORT_TYPE_DESCR'),
    F.col("out1.IS_PEP_POLICY_DESCR").alias('IS_PEP_POLICY_DESCR'),
    F.col("out1.RULE_ENGINE_REFERRED_DESCR").alias('RULE_ENGINE_REFERRED_DESCR'),
    F.col("out1.POLICY_FREQUENCY_DESCR").alias('POLICY_FREQUENCY_DESCR'),
    F.col("out1.POLICY_TYPE_OF_INSURANCE_DESCR").alias('POLICY_TYPE_OF_INSURANCE_DESCR'),
    F.col("out1.PPMCDISCOUNT_DESCR").alias('PPMCDISCOUNT_DESCR'),
    F.col("out1.STATUS").alias('STATUS'),
    F.col("out1.VERSION").alias('VERSION'),
    F.col("out1.TYPE").alias('TYPE'),
    F.col("out1.CHILD_COVERED").alias('CHILD_COVERED'),
    F.col("out1.APPLICATION_ID").alias('APPLICATION_ID'),
    F.col("out1.ADULTS_COVERED").alias('ADULTS_COVERED'),
    F.col("out1.CCS_APPLICATION_REF_NUM").alias('CCS_APPLICATION_REF_NUM'),
    F.col("out1.PAYMENT_AMOUNT").alias('PAYMENT_AMOUNT'),
    F.col("out1.TOTAL_PREM_INC_PED").alias('TOTAL_PREM_INC_PED'),
    F.col("out1.PREMIUM_AMOUNT").alias('PREMIUM_AMOUNT'),
    F.col("out1.CURRENT_POLICY_HOLDER").alias('CURRENT_POLICY_HOLDER'),
    F.col("out1.OLDEST_MEMBER_AGE").alias('OLDEST_MEMBER_AGE'),
    F.col("out1.OLDEST_MEMBER_FIRST_NAME").alias('OLDEST_MEMBER_FIRST_NAME'),
    F.col("out1.OLDEST_MEMBER_DOB").alias('OLDEST_MEMBER_DOB'),
    F.col("out1.POLICYHOLDER_DOB").alias('POLICYHOLDER_DOB'),
    F.col("out1.POLICYHOLDER_CITY").alias('POLICYHOLDER_CITY'),
    F.col("out1.POLICYHOLDER_STATE").alias('POLICYHOLDER_STATE'),
    F.col("out1.PH_PHONE").alias('PH_PHONE'),
    F.col("out1.PH_MOBILE").alias('PH_MOBILE'),
    F.col("out1.PH_EMAIL").alias('PH_EMAIL'),
    F.col("out1.CUST_NAME").alias('CUST_NAME'),
    F.col("out1.FINAL_PREMIUM_AMOUNT").alias('FINAL_PREMIUM_AMOUNT'),
    F.col("out1.SOURCING_PREMIUM_AMOUNT").alias('SOURCING_PREMIUM_AMOUNT'),
    F.col("out1.INWARD_PREMIUM").alias('INWARD_PREMIUM'),
    F.col("out1.CURRENT_QC_BUCKET_DESCR").alias('CURRENT_QC_BUCKET_DESCR'),
    F.col("out1.PREVIOUS_BUCKET_DESCR").alias('PREVIOUS_BUCKET_DESCR'),
    F.col("out1.CURRENT_QC_BUCKET_TIME").alias('CURRENT_QC_BUCKET_TIME'),
    F.col("out1.QC_TAT").alias('QC_TAT'),
    F.col("out1.UW_REMARK_MESSAGE").alias('UW_REMARK_MESSAGE'),
    F.col("out1.EMI_PROVIDER_NAME").alias('EMI_PROVIDER_NAME'),
    F.col("out1.MESSAGE").alias('MESSAGE'),
    F.col("out1.RAISE_REMARKS").alias('RAISE_REMARKS'),
    F.col("out1.DAY_1_PED_LOADING_AMOUNT").alias('DAY_1_PED_LOADING_AMOUNT'),
    F.col("out1.PROPOSER_CITIZENSHIP_COUNTRY").alias('PROPOSER_CITIZENSHIP_COUNTRY'),
    F.col("out1.Short_Excess_AMT").alias('Short_Excess_AMT'),
    F.col("out1.EXGRATIA_AMOUNT").alias('EXGRATIA_AMOUNT'),
    F.col("out1.REASON_FOR_CANCELLATION").alias('REASON_FOR_CANCELLATION'),
    F.col("out1.FIN_TAB_AMT").alias('FIN_TAB_AMT'),
    F.col("out1.CANC_EFFECTIVE_DATE").alias('CANC_EFFECTIVE_DATE'),
    F.when(ISNULL(F.col("row8.channel_name")), F.col("out1.CHANNEL_DESCR")).otherwise(F.col("row8.channel_name")).alias('channel_name'),
    F.when(ISNULL(F.col("row8.sub_channel_name")), F.col("out1.CHANNEL_DESCR")).otherwise(F.col("row8.sub_channel_name")).alias('sub_channel_name'),
    F.col("out1.LAST_REFRESH").alias('LAST_REFRESH'),
    F.col("out1.PINCODE_ADDRESS").alias('PINCODE_ADDRESS'),
    F.col("out1.PAN_NUMBER").alias('PAN_NUMBER'),
    F.col("out1.BANK_ACCOUNT_NUMBER").alias('BANK_ACCOUNT_NUMBER'),
    F.col("out1.PRODUCT_CODE").alias('PRODUCT_CODE'),
    F.col("out1.NOMINEE_NAME").alias('NOMINEE_NAME'),
    F.col("out1.NOMINEE_RELATIONSHIP").alias('NOMINEE_RELATIONSHIP'),
    F.col("out1.MODE_OF_PAYMENT").alias('MODE_OF_PAYMENT'),
    getCurrentDate().alias('LAST_UPDATED_DATE_AND_TIME')
)
    # --- tPostgresqlOutput tDBOutput_2 (ohi_login_data)
    _t = f"nivabupa_{env}_ohi_catalog.nivabupa_ohi_curated.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out2.select(F.col("CODE").alias("CODE"), F.col("POLICY_NUMBER").alias("POLICY_NUMBER"), F.col("IND_LAST_APPROVED_VERSION").alias("IND_LAST_APPROVED_VERSION"), F.col("OLDEST_MEMBER_ON_POLICY").alias("OLDEST_MEMBER_ON_POLICY"), F.col("PLAN_NAME").alias("PLAN_NAME"), F.col("LAST_UPDATED_DATE").alias("LAST_UPDATED_DATE"), F.col("AGENT_CODE").alias("AGENT_CODE"), F.col("AM_RM_CODE").alias("AM_RM_CODE"), F.col("AM_RM_NAME").alias("AM_RM_NAME"), F.col("TELESALES_CODE").alias("TELESALES_CODE"), F.col("TELESALES_NAME").alias("TELESALES_NAME"), F.col("Agent_NAME").alias("Agent_NAME"), F.col("LG_CODE").alias("LG_CODE"), F.col("LG_NAME").alias("LG_NAME"), F.col("SP_CODE").alias("SP_CODE"), F.col("SP_NAME").alias("SP_NAME"), F.col("Banca_Branch").alias("Banca_Branch"), F.col("Banca_Branch_CODE").alias("Banca_Branch_CODE"), F.col("BANK_CUSTOMER_ID").alias("BANK_CUSTOMER_ID"), F.col("POLICY_SETTLEMENT_DATE").alias("POLICY_SETTLEMENT_DATE"), F.col("LOYALITY_OPTION").alias("LOYALITY_OPTION"), F.col("EPOLICY_CONSENT").alias("EPOLICY_CONSENT"), F.col("Policy_END_DATE").alias("Policy_END_DATE"), F.col("Policy_START_DATE").alias("Policy_START_DATE"), F.col("BASE_TABLE_ID").alias("BASE_TABLE_ID"), F.col("COVERAGETYPE_END_DATE").alias("COVERAGETYPE_END_DATE"), F.col("COVERAGETYPE_START_DATE").alias("COVERAGETYPE_START_DATE"), F.col("COVERAGETYPE").alias("COVERAGETYPE"), F.col("BRANCH_DESCR").alias("BRANCH_DESCR"), F.col("Application_Creation_Date").alias("Application_Creation_Date"), F.col("NRIDISCOUNT_DESCR").alias("NRIDISCOUNT_DESCR"), F.col("IS_GOOD_PORT_DESCR").alias("IS_GOOD_PORT_DESCR"), F.col("CHANNEL_DESCR").alias("CHANNEL_DESCR"), F.col("ROOM_RENT_MODIFICATION_DESCR").alias("ROOM_RENT_MODIFICATION_DESCR"), F.col("ROOM_RENT_MODIFICATION").alias("ROOM_RENT_MODIFICATION"), F.col("ZONE_DESCR").alias("ZONE_DESCR"), F.col("PORTABILITY_OPTED_DESCR").alias("PORTABILITY_OPTED_DESCR"), F.col("SOURCE_DESCR").alias("SOURCE_DESCR"), F.col("STRAIGHT_THROUGH_PROCESSING_DESCR").alias("STRAIGHT_THROUGH_PROCESSING_DESCR"), F.col("POLICY_TERM").alias("POLICY_TERM"), F.col("IS_ACH_SIOPTED_DESCR").alias("IS_ACH_SIOPTED_DESCR"), F.col("DOCTOR_DISCOUNT_DESCR").alias("DOCTOR_DISCOUNT_DESCR"), F.col("GENERATE_POLICY_KIT_DESCR").alias("GENERATE_POLICY_KIT_DESCR"), F.col("STAFF_DISCOUNT_DESCR").alias("STAFF_DISCOUNT_DESCR"), F.col("POLICY_TRANSACTION_TYPE_DESCR").alias("POLICY_TRANSACTION_TYPE_DESCR"), F.col("GST_WAIVER_OPTED_DESCR").alias("GST_WAIVER_OPTED_DESCR"), F.col("PROCESS_TYPE_DESCR").alias("PROCESS_TYPE_DESCR"), F.col("POLICY_SUB_STATUS").alias("POLICY_SUB_STATUS"), F.col("IS_NRI_OCI_DESCR").alias("IS_NRI_OCI_DESCR"), F.col("PORT_TYPE_DESCR").alias("PORT_TYPE_DESCR"), F.col("IS_PEP_POLICY_DESCR").alias("IS_PEP_POLICY_DESCR"), F.col("RULE_ENGINE_REFERRED_DESCR").alias("RULE_ENGINE_REFERRED_DESCR"), F.col("POLICY_FREQUENCY_DESCR").alias("POLICY_FREQUENCY_DESCR"), F.col("POLICY_TYPE_OF_INSURANCE_DESCR").alias("POLICY_TYPE_OF_INSURANCE_DESCR"), F.col("PPMCDISCOUNT_DESCR").alias("PPMCDISCOUNT_DESCR"), F.col("STATUS").alias("STATUS"), F.col("VERSION").alias("VERSION"), F.col("TYPE").alias("TYPE"), F.col("CHILD_COVERED").alias("CHILD_COVERED"), F.col("APPLICATION_ID").alias("APPLICATION_ID"), F.col("ADULTS_COVERED").alias("ADULTS_COVERED"), F.col("CCS_APPLICATION_REF_NUM").alias("CCS_APPLICATION_REF_NUM"), F.col("PAYMENT_AMOUNT").alias("PAYMENT_AMOUNT"), F.col("TOTAL_PREM_INC_PED").alias("TOTAL_PREM_INC_PED"), F.col("PREMIUM_AMOUNT").alias("PREMIUM_AMOUNT"), F.col("CURRENT_POLICY_HOLDER").alias("CURRENT_POLICY_HOLDER"), F.col("OLDEST_MEMBER_AGE").alias("OLDEST_MEMBER_AGE"), F.col("OLDEST_MEMBER_FIRST_NAME").alias("OLDEST_MEMBER_FIRST_NAME"), F.col("OLDEST_MEMBER_DOB").alias("OLDEST_MEMBER_DOB"), F.col("POLICYHOLDER_DOB").alias("POLICYHOLDER_DOB"), F.col("POLICYHOLDER_CITY").alias("POLICYHOLDER_CITY"), F.col("POLICYHOLDER_STATE").alias("POLICYHOLDER_STATE"), F.col("PH_PHONE").alias("PH_PHONE"), F.col("PH_MOBILE").alias("PH_MOBILE"), F.col("PH_EMAIL").alias("PH_EMAIL"), F.col("CUST_NAME").alias("CUST_NAME"), F.col("FINAL_PREMIUM_AMOUNT").alias("FINAL_PREMIUM_AMOUNT"), F.col("SOURCING_PREMIUM_AMOUNT").alias("SOURCING_PREMIUM_AMOUNT"), F.col("INWARD_PREMIUM").alias("INWARD_PREMIUM"), F.col("CURRENT_QC_BUCKET_DESCR").alias("CURRENT_QC_BUCKET_DESCR"), F.col("PREVIOUS_BUCKET_DESCR").alias("PREVIOUS_BUCKET_DESCR"), F.col("CURRENT_QC_BUCKET_TIME").alias("CURRENT_QC_BUCKET_TIME"), F.col("QC_TAT").alias("QC_TAT"), F.col("UW_REMARK_MESSAGE").alias("UW_REMARK_MESSAGE"), F.col("EMI_PROVIDER_NAME").alias("EMI_PROVIDER_NAME"), F.col("MESSAGE").alias("MESSAGE"), F.col("RAISE_REMARKS").alias("RAISE_REMARKS"), F.col("DAY_1_PED_LOADING_AMOUNT").alias("DAY_1_PED_LOADING_AMOUNT"), F.col("PROPOSER_CITIZENSHIP_COUNTRY").alias("PROPOSER_CITIZENSHIP_COUNTRY"), F.col("Short_Excess_AMT").alias("Short_Excess_AMT"), F.col("EXGRATIA_AMOUNT").alias("EXGRATIA_AMOUNT"), F.col("REASON_FOR_CANCELLATION").alias("REASON_FOR_CANCELLATION"), F.col("FIN_TAB_AMT").alias("FIN_TAB_AMT"), F.col("CANC_EFFECTIVE_DATE").alias("CANC_EFFECTIVE_DATE"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("LAST_REFRESH").alias("LAST_REFRESH"), F.col("PINCODE_ADDRESS").alias("PINCODE_ADDRESS"), F.col("PAN_NUMBER").alias("PAN_NUMBER"), F.col("BANK_ACCOUNT_NUMBER").alias("BANK_ACCOUNT_NUMBER"), F.col("PRODUCT_CODE").alias("PRODUCT_CODE"), F.col("NOMINEE_NAME").alias("NOMINEE_NAME"), F.col("NOMINEE_RELATIONSHIP").alias("NOMINEE_RELATIONSHIP"), F.col("MODE_OF_PAYMENT").alias("MODE_OF_PAYMENT"), F.col("LAST_UPDATED_DATE_AND_TIME").alias("LAST_UPDATED_DATE_AND_TIME")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_6 -> tDBInput_2
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tJava_6()  # COMPONENT_OK tJava_7 -> tJava_6
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0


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
