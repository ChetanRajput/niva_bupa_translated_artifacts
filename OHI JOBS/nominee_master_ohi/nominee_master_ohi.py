# Databricks notebook source
# Translated from Talend job nominee_master_ohi 4.0 (OHI JOBS/nominee_master_ohi/process/nominee_master_ohi_4.0.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'nominee_master_ohi'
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
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'consultant.surajvishwakarma@nivabupa.com',
 'last_load_date': None,
 'load_from_date': '01-01-1900 00:00',
 'source_system': 'OHI',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'table_name': None,
 'target_table_name': 'nominee_master',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_ohi_login_data.csv"',
 'environment': None,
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
    # --- tPostgresqlInput tDBInput_4 (POL_POLICIES_BV)
    df_PV = by_position(read_sql(f"""
WITH `POL_POLICIES_DERIVED` AS (
  SELECT
    *,
    CASE
      WHEN COALESCE(`RENEWAL_VERSION`, 0) > 0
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
    `ID`,
    `CODE`,
    ROW_NUMBER() OVER (
      PARTITION BY `CODE`
      ORDER BY CASE
        WHEN `IND_LAST_APPROVED_VERSION` = 'Y'
        THEN 1
        WHEN `VERSION` = 1
        THEN 2
        ELSE 3
      END NULLS LAST
    ) AS `RN`,
    `PREMIUM_AMOUNT`,
    `POLICY_SUB_STATUS`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
)
SELECT
  `P`.`DERIVED_APPLICATION_ID` AS application_id,
  CAST(`P`.`APPLICATION_ID` AS STRING) AS application_number,
  `P`.`CREATION_DATE` AS application_logged_date,
  `L`.`POLICY_SUB_STATUS` AS application_status,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS master_policynumber,
  `P`.`LAST_UPDATED_DATE` AS upd_date,
  `P`.`LAST_UPDATED_DATE` AS replicationdatetime,
  `P`.`CREATION_DATE` AS create_date,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS policy_number,
  `P`.`etl_update_date`,
  NM.`NOMINEE_NAME`,
  NM.`NOMINEE_RELATIONSHIP`,
  NM.`NOMINEE_DATE_OF_BIRTH`,
  `L`.`ID` AS id
FROM `POL_POLICIES_DERIVED` AS `P`
INNER JOIN `POL_POLICIES_BASE` AS BASE
  ON `P`.`DERIVED_APPLICATION_ID` = BASE.`DERIVED_APPLICATION_ID`
  AND `P`.`VERSION` = BASE.`MIN_VERSION`
LEFT JOIN `POL_POLICIES_BV_LATEST` AS `L`
  ON `P`.`CODE` = `L`.`CODE` AND `L`.`RN` = 1
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_NOMINEEDETAILS_BV AS NM
  ON NM.`BASE_TABLE_ID` = `P`.`ID`
WHERE
  NOT CAST(`P`.`APPLICATION_ID` AS STRING) IN ('99999999999999')
"""), ['application_id', 'application_number', 'application_logged_date', 'application_status', 'master_policynumber', 'upd_date', 'replicationdatetime', 'create_date', 'policy_number', 'etl_update_date', 'NOMINEE_NAME', 'NOMINEE_RELATIONSHIP', 'NOMINEE_DATE_OF_BIRTH', 'id'])
    df_PV = talend_schema(df_PV, [('application_id', 'String'), ('application_number', 'String'), ('application_logged_date', 'Date'), ('application_status', 'String'), ('master_policynumber', 'String'), ('upd_date', 'Date'), ('replicationdatetime', 'Date'), ('create_date', 'Date'), ('policy_number', 'String'), ('etl_update_date', 'Date'), ('NOMINEE_NAME', 'String'), ('NOMINEE_RELATIONSHIP', 'String'), ('NOMINEE_DATE_OF_BIRTH', 'Date'), ('id', 'BigDecimal')])
    # --- tMap tMap_1
    _m = df_PV.alias('PV')
    _lk = df_BANCADET.alias('BANCADET')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.id")).eqNullSafe(F.col("BANCADET.BASE_TABLE_ID")), 'left')
    df_out1 = _m.select(
    F.col("PV.NOMINEE_RELATIONSHIP").alias('nominee_relation_with_ph'),
    F.lit('1').alias('nominee_id'),
    F.lit('NA').alias('appointed_id'),
    F.col("PV.NOMINEE_NAME").alias('appointee_if_nominee_minor'),
    F.col("PV.application_id").alias('application_id'),
    F.col("PV.application_id").alias('application_form_id'),
    F.col("PV.create_date").alias('create_date'),
    F.col("PV.upd_date").alias('upd_date'),
    F.col("PV.replicationdatetime").alias('replicationdatetime'),
    F.lit('OHI').alias('source_application'),
    F.when(ISNULL(F.col("BANCADET.LG_CODE")), F.lit('NA')).otherwise(F.col("BANCADET.LG_CODE")).alias('partner_fls_name'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('NA').alias('membership_number'),
    F.lit('NA').alias('coi_number'),
    F.col("PV.NOMINEE_NAME").alias('nominee_name'),
    F.col("PV.application_id").alias('application_number'),
    F.lit('NA').alias('schema_code'),
    F.lit('NA').alias('partner_code'),
    F.col("PV.NOMINEE_DATE_OF_BIRTH").alias('nominee_dob')
)
    # --- tPostgresqlOutput tDBOutput_2 (nominee_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("nominee_relation_with_ph").alias("nominee_relation_with_ph"), F.col("nominee_id").alias("nominee_id"), F.col("appointed_id").alias("appointed_id"), F.col("appointee_if_nominee_minor").alias("appointee_if_nominee_minor"), F.col("application_id").alias("application_id"), F.col("application_form_id").alias("application_form_id"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("source_application").alias("source_application"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("membership_number").alias("membership_number"), F.col("coi_number").alias("coi_number"), F.col("nominee_name").alias("nominee_name"), F.col("application_number").alias("application_number"), F.col("schema_code").alias("schema_code"), F.col("partner_code").alias("partner_code"), F.col("nominee_dob").alias("nominee_dob")), _t, 'INSERT', keys=['nominee_id', 'application_form_id'])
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
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_nominee_master_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("base_id").alias("base_id"), F.col("base_code").alias("base_code")), _t, 'INSERT')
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

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (POL_POLICIES_BV)
    df_row1 = by_position(read_sql(f"""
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
    AND `STATUS` = 'APPROVED'
  GROUP BY
    `DERIVED_APPLICATION_ID`
), `POL_POLICIES_BV_LATEST` AS (
  SELECT
    `ID`,
    `CODE`,
    `DERIVED_APPLICATION_ID`,
    ROW_NUMBER() OVER (
      PARTITION BY `DERIVED_APPLICATION_ID`
      ORDER BY CASE WHEN `STATUS` = 'APPROVED' THEN 1 ELSE 2 END NULLS LAST, `VERSION` DESC NULLS FIRST
    ) AS `RN`,
    `PREMIUM_AMOUNT`,
    `POLICY_SUB_STATUS`
  FROM `POL_POLICIES_DERIVED`
)
SELECT
  `P`.`DERIVED_APPLICATION_ID` AS application_id,
  CAST(`P`.`APPLICATION_ID` AS STRING) AS application_number,
  `P`.`CREATION_DATE` AS application_logged_date,
  `L`.`POLICY_SUB_STATUS` AS application_status,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS master_policynumber,
  `P`.`LAST_UPDATED_DATE` AS upd_date,
  `P`.`LAST_UPDATED_DATE` AS replicationdatetime,
  `P`.`CREATION_DATE` AS create_date,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS policy_number,
  `P`.`etl_update_date`,
  NM.`NOMINEE_NAME`,
  NM.`NOMINEE_RELATIONSHIP`,
  NM.`NOMINEE_DATE_OF_BIRTH`,
  `L`.`ID` AS id
FROM `POL_POLICIES_DERIVED` AS `P`
INNER JOIN `POL_POLICIES_BASE` AS BASE
  ON `P`.`DERIVED_APPLICATION_ID` = BASE.`DERIVED_APPLICATION_ID`
  AND `P`.`VERSION` = BASE.`MIN_VERSION`
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_nominee_master_incremental_id AS inc
  ON `P`.`ID` = inc.base_id
LEFT JOIN `POL_POLICIES_BV_LATEST` AS `L`
  ON `P`.`DERIVED_APPLICATION_ID` = `L`.`DERIVED_APPLICATION_ID` AND `L`.`RN` = 1
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_NOMINEEDETAILS_BV AS NM
  ON NM.`BASE_TABLE_ID` = `P`.`ID`
WHERE
  NOT CAST(`P`.`APPLICATION_ID` AS STRING) IN ('99999999999999')
"""), ['application_id', 'application_number', 'application_logged_date', 'application_status', 'master_policynumber', 'upd_date', 'replicationdatetime', 'create_date', 'policy_number', 'etl_update_date', 'NOMINEE_NAME', 'NOMINEE_RELATIONSHIP', 'NOMINEE_DATE_OF_BIRTH', 'id'])
    df_row1 = talend_schema(df_row1, [('application_id', 'String'), ('application_number', 'String'), ('application_logged_date', 'Date'), ('application_status', 'String'), ('master_policynumber', 'String'), ('upd_date', 'Date'), ('replicationdatetime', 'Date'), ('create_date', 'Date'), ('policy_number', 'String'), ('etl_update_date', 'Date'), ('NOMINEE_NAME', 'String'), ('NOMINEE_RELATIONSHIP', 'String'), ('NOMINEE_DATE_OF_BIRTH', 'Date'), ('id', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_5 (MAIN_BANCADET)
    df_row2 = by_position(read_sql(f"""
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
    df_row2 = talend_schema(df_row2, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('LG_CODE', 'String'), ('LG_NAME', 'String'), ('SP_CODE', 'String'), ('SP_NAME', 'String'), ('BRANCH_NAME', 'String'), ('BRANCH_CODE', 'String'), ('BANK_CUSTOMER_ID', 'String')])
    # --- tMap tMap_3
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.id")).eqNullSafe(F.col("row2.BASE_TABLE_ID")), 'left')
    df_copyOfout1_0 = _m.select(
    F.col("row1.NOMINEE_RELATIONSHIP").alias('nominee_relation_with_ph'),
    F.lit('1').alias('nominee_id'),
    F.lit('NA').alias('appointed_id'),
    F.col("row1.NOMINEE_NAME").alias('appointee_if_nominee_minor'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_id").alias('application_form_id'),
    F.col("row1.create_date").alias('create_date'),
    F.col("row1.upd_date").alias('upd_date'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.lit('OHI').alias('source_application'),
    F.when(ISNULL(F.col("row2.LG_CODE")), F.lit('NA')).otherwise(F.col("row2.LG_CODE")).alias('partner_fls_name'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('NA').alias('membership_number'),
    F.lit('NA').alias('coi_number'),
    F.col("row1.NOMINEE_NAME").alias('nominee_name'),
    F.col("row1.application_id").alias('application_number'),
    F.lit('NA').alias('schema_code'),
    F.lit('NA').alias('partner_code'),
    F.col("row1.NOMINEE_DATE_OF_BIRTH").alias('nominee_dob')
)
    # --- tPostgresqlOutput tDBOutput_8 (nominee_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1_0.select(F.col("nominee_relation_with_ph").alias("nominee_relation_with_ph"), F.col("nominee_id").alias("nominee_id"), F.col("appointed_id").alias("appointed_id"), F.col("appointee_if_nominee_minor").alias("appointee_if_nominee_minor"), F.col("application_id").alias("application_id"), F.col("application_form_id").alias("application_form_id"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("source_application").alias("source_application"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("membership_number").alias("membership_number"), F.col("coi_number").alias("coi_number"), F.col("nominee_name").alias("nominee_name"), F.col("application_number").alias("application_number"), F.col("schema_code").alias("schema_code"), F.col("partner_code").alias("partner_code"), F.col("nominee_dob").alias("nominee_dob")), _t, 'UPDATE_OR_INSERT', keys=['nominee_id', 'application_form_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v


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
