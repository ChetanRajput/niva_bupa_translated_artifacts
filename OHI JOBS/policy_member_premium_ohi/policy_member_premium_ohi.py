# Databricks notebook source
# Translated from Talend job policy_member_premium_ohi 2.5 (OHI JOBS/policy_member_premium_ohi/process/policy_member_premium_ohi_2.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_member_premium_ohi'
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
 'toemail': 'consultant.surajvishwakarma@nivabupa.com,Kishor.Kalaskar@nivabupa.com',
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
 'target_table_name': 'policy_member_premium',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_policy_premium_ohi.csv"',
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
) AS ab /* select '2026-04-14 00:00:00' as last_load_date */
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
    sj_tDBInput_2()  # COMPONENT_OK tJava_6 -> tDBInput_2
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
SELECT
  transaction_id
FROM (
  /* Table 1: FIN_FINANCIAL_TRANSACTIONS_BV */
  SELECT DISTINCT
    tpd.`FIN_MESSAGE_ID` AS transaction_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS ft
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS tpd
    ON tpd.`FTRN_ID` = ft.`ID`
    AND tpd.is_deleted = 'N'
    AND tpd.`FIN_MESSAGE_ID` IS NOT NULL
    AND NOT tpd.`TRANSACTION_CATEGORY` IN ('Unexpected selection by EMI calculation process')
  WHERE
    ft.is_deleted = 'N'
    AND ft.`IND_REVERSAL` = 'N'
    AND ft.etl_update_date >= '{context.last_load_date}' /* ✅ ft changed */
  UNION
  /* Table 2: FIN_TRANS_DETAILS_BV */
  SELECT DISTINCT
    tpd.`FIN_MESSAGE_ID` AS transaction_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS td
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS tpd
    ON tpd.`FTRN_ID` = td.`FTRN_ID`
    AND tpd.is_deleted = 'N'
    AND tpd.`FIN_MESSAGE_ID` IS NOT NULL
    AND NOT tpd.`TRANSACTION_CATEGORY` IN ('Unexpected selection by EMI calculation process')
  WHERE
    td.is_deleted = 'N' AND td.etl_update_date >= '{context.last_load_date}' /* ✅ td changed */
  UNION
  /* Table 3: FIN_TRANS_PROCESS_DATA_BV */
  SELECT DISTINCT
    tpd.`FIN_MESSAGE_ID` AS transaction_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS tpd
  WHERE
    tpd.is_deleted = 'N'
    AND tpd.`FIN_MESSAGE_ID` IS NOT NULL
    AND NOT tpd.`TRANSACTION_CATEGORY` IN ('Unexpected selection by EMI calculation process')
    AND tpd.etl_update_date >= '{context.last_load_date}' /* ✅ tpd changed */
  UNION
  /* Table 4: FIN_TRANS_DETAIL_PROC_DATA_BV */
  SELECT DISTINCT
    tpd.`FIN_MESSAGE_ID` AS transaction_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAIL_PROC_DATA_BV AS tdpd
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS td
    ON td.`ID` = tdpd.`FTDL_ID` AND td.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS tpd
    ON tpd.`FTRN_ID` = td.`FTRN_ID`
    AND tpd.is_deleted = 'N'
    AND tpd.`FIN_MESSAGE_ID` IS NOT NULL
    AND NOT tpd.`TRANSACTION_CATEGORY` IN ('Unexpected selection by EMI calculation process')
  WHERE
    tdpd.is_deleted = 'N' AND tdpd.etl_update_date >= '{context.last_load_date}' /* ✅ tdpd changed */
  UNION
  /* Table 5: FIN_BASE_FINANCIAL_OBJECTS_BV */
  SELECT DISTINCT
    tpd.`FIN_MESSAGE_ID` AS transaction_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS fbase
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS ft
    ON ft.`BFOB_ID` = fbase.`ID` AND ft.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS tpd
    ON tpd.`FTRN_ID` = ft.`ID`
    AND tpd.is_deleted = 'N'
    AND tpd.`FIN_MESSAGE_ID` IS NOT NULL
    AND NOT tpd.`TRANSACTION_CATEGORY` IN ('Unexpected selection by EMI calculation process')
  WHERE
    fbase.is_deleted = 'N'
    AND fbase.etl_update_date >= '{context.last_load_date}' /* ✅ fbase changed */
) AS incremental_union
"""), ['transaction_id'])
    df_row22 = talend_schema(df_row22, [('transaction_id', 'BigDecimal')])
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_policy_member_premium_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("transaction_id").alias("transaction_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_9()  # SUBJOB_OK tDBInput_26 -> tDBInput_9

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
    'FIN_FINANCIAL_TRANSACTIONS_BV',
    'FIN_TRANS_DETAILS_BV',
    'FIN_TRANS_PROCESS_DATA_BV',
    'FIN_TRANS_DETAIL_PROC_DATA_BV',
    'FIN_BASE_FINANCIAL_OBJECTS_BV',
    'POL_POLICIES_BV',
    'POL_POLICY_CONTR_PERIODS_BV'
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
    # --- tPostgresqlInput tDBInput_11 (policy_start_date)
    df_row16 = by_position(read_sql(f"""
WITH latest_policy AS (
  SELECT
    `ID`,
    `POLICY_NUMBER`
  FROM (
    SELECT
      `ID` AS `ID`,
      `POLICY_NUMBER` AS `POLICY_NUMBER`,
      ROW_NUMBER() OVER (
        PARTITION BY `CODE`
        ORDER BY `CODE` NULLS LAST, (
          `IND_LAST_APPROVED_VERSION` = 'Y'
        ) DESC NULLS FIRST, (
          `VERSION` = 1
        ) DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N' AND `POLICY_NUMBER` IS NOT NULL
  ) AS _t
  WHERE
    _row_number = 1
), latest_contr_period AS (
  SELECT
    `POLI_ID`,
    `START_DATE`
  FROM (
    SELECT
      `POLI_ID` AS `POLI_ID`,
      `START_DATE` AS `START_DATE`,
      ROW_NUMBER() OVER (
        PARTITION BY `POLI_ID`
        ORDER BY `POLI_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_CONTR_PERIODS_BV
    WHERE
      is_deleted = 'N' AND (
        `END_DATE` IS NULL OR CURRENT_DATE <= `END_DATE`
      )
  ) AS _t
  WHERE
    _row_number = 1
)
SELECT
  p.`POLICY_NUMBER` AS policy_number,
  c.`START_DATE` AS policy_start_date
FROM latest_policy AS p
LEFT JOIN latest_contr_period AS c
  ON c.`POLI_ID` = p.`ID` /* WHERE p.\"POLICY_NUMBER\"='61946577202500' */
"""), ['policy_number', 'policy_start_date'])
    df_row16 = talend_schema(df_row16, [('policy_number', 'String'), ('policy_start_date', 'Date')])
    # --- tPostgresqlInput tDBInput_12 (policy_nol)
    df_row17 = by_position(read_sql(f"""
WITH eldest_member_cte AS (
  SELECT
    `POLI_ID`,
    eldest_member_id
  FROM (
    SELECT
      `ENR`.`POLI_ID` AS `POLI_ID`,
      CAST(`IE`.`CODE` AS STRING) AS eldest_member_id,
      ROW_NUMBER() OVER (PARTITION BY `ENR`.`POLI_ID` ORDER BY `ENR`.`POLI_ID` NULLS LAST) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `ENR`
    INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
      ON `ENR`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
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
  ) AS _t
  WHERE
    _row_number = 1
), policy_map AS (
  SELECT
    CAST(`POLICY_NUMBER` AS STRING) AS policy_no,
    `ID` AS poli_id,
    (
      COALESCE(`ADULTS_COVERED`, 0) + COALESCE(`CHILD_COVERED`, 0)
    ) AS policy_nol
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
    AND `POLICY_NUMBER` IS NOT NULL
    AND `IND_LAST_APPROVED_VERSION` = 'Y'
), premium_raw AS (
  SELECT DISTINCT
    CAST(`FIN_TPD`.`FIN_MESSAGE_ID` AS STRING) AS transaction_id,
    CAST(`FIN_TPD`.`POLICY_NUMBER` AS STRING) AS policy_no,
    CASE
      WHEN `FIN_TD`.`INSURABLE_ENTITY_CODE` IS NULL
      THEN e.eldest_member_id
      ELSE CAST(`FIN_TD`.`INSURABLE_ENTITY_CODE` AS STRING)
    END AS member_id,
    e.eldest_member_id,
    pm.policy_nol
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
    ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
    ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
    ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
    AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_TPD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAIL_PROC_DATA_BV AS `FIN_TDPD`
    ON `FIN_TDPD`.`FTDL_ID` = `FIN_TD`.`ID` AND `FIN_TDPD`.is_deleted = 'N'
  LEFT JOIN policy_map AS pm
    ON pm.policy_no = CAST(`FIN_TPD`.`POLICY_NUMBER` AS STRING)
  LEFT JOIN eldest_member_cte AS e
    ON e.`POLI_ID` = pm.poli_id
  WHERE
    `FIN_BASE`.is_deleted = 'N'
    AND `FIN_TDPD`.`GENERAL_LEDGER_ACCOUNT` IN ('90191080', '61011010')
)
SELECT
  transaction_id,
  policy_no,
  member_id,
  CASE WHEN member_id = MAX(eldest_member_id) THEN MAX(policy_nol) ELSE 0 END AS policy_nol
FROM premium_raw
GROUP BY
  transaction_id,
  policy_no,
  member_id
"""), ['transaction_id', 'policy_no', 'member_id', 'policy_nol'])
    df_row17 = talend_schema(df_row17, [('transaction_id', 'String'), ('policy_no', 'String'), ('member_id', 'String'), ('policy_nol', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_2 (FIN_FINANCIAL_TRANSACTIONS_BV)
    df_row1 = by_position(read_sql(f"""
WITH txn_data AS (
  SELECT
    td.`INSURABLE_ENTITY_CODE` AS member_id,
    tpd.`FIN_MESSAGE_ID` AS transaction_id,
    CAST(tpd.`POLICY_NUMBER` AS STRING) AS policy_no,
    CASE
      WHEN tdpd.`GENERAL_LEDGER_ACCOUNT` = '90191080'
      THEN td.`COMPONENT_CODE`
      ELSE tpd.`TRANSACTION_CATEGORY`
    END AS transaction_desc,
    tpd.`FIN_MESSAGE_HANDLED_DATETIME` AS transaction_date,
    tpd.`POLICY_CODE` AS cont_no,
    tpd.`LAST_UPDATED_DATE` AS last_upd_date,
    tpd.`LAST_UPDATED_DATE` AS create_date_src,
    tpd.`etl_create_date` AS upd_date_src,
    tpd.`etl_update_date` AS etl_update_date,
    ft.`IND_REVERSAL` AS ind_reversal,
    CASE
      WHEN tdpd.`GENERAL_LEDGER_ACCOUNT` = '90191080'
      THEN 'CN_DN'
      WHEN tpd.`TRANSACTION_CATEGORY` IN (
        'Cancellation',
        'Change ENDORSEMENT',
        'Change ENDT_MEMBER_DETAILS',
        'Change ENDT_NOMINEE_DETAILS',
        'Change ENDT_TERM_MEMBER',
        'Change REINSTATEMENT',
        'Premium invoice gross amount'
      )
      THEN 'AV'
      WHEN tpd.`TRANSACTION_CATEGORY` IN (
        'Change NEW_POLICY',
        'Change null',
        'New One Time Policy',
        'New Policy Invoice',
        'New EMI Policy First Installment'
      )
      THEN 'IV'
      WHEN tpd.`TRANSACTION_CATEGORY` LIKE 'EMI Installment%'
      THEN 'EMI'
      ELSE 'AV'
    END AS transaction_type,
    ROW_NUMBER() OVER (
      PARTITION BY tpd.`FIN_MESSAGE_ID`, tpd.`POLICY_NUMBER`, td.`INSURABLE_ENTITY_CODE`
      ORDER BY tpd.`FIN_MESSAGE_HANDLED_DATETIME` DESC NULLS FIRST, CASE WHEN ft.`IND_REVERSAL` = 'N' THEN 0 ELSE 1 END NULLS LAST, tpd.`LAST_UPDATED_DATE` DESC NULLS FIRST
    ) AS rn
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS ft
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS td
    ON td.`FTRN_ID` = ft.`ID` AND td.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS tpd
    ON tpd.`FTRN_ID` = ft.`ID`
    AND tpd.is_deleted = 'N'
    AND tpd.`FIN_MESSAGE_ID` IS NOT NULL
    AND NOT tpd.`TRANSACTION_CATEGORY` IN ('Unexpected selection by EMI calculation process')
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAIL_PROC_DATA_BV AS tdpd
    ON tdpd.`FTDL_ID` = td.`ID` AND tdpd.is_deleted = 'N'
  WHERE
    ft.is_deleted = 'N' AND tdpd.`GENERAL_LEDGER_ACCOUNT` IN ('90191080', '61011010')
), flagged_txn AS (
  SELECT
    t.*,
    MAX(CASE WHEN ind_reversal = 'N' THEN 1 ELSE 0 END) OVER (PARTITION BY transaction_id) AS has_non_reversal
  FROM txn_data AS t
)
SELECT
  transaction_id,
  policy_no,
  member_id,
  transaction_desc,
  transaction_date,
  cont_no,
  transaction_type,
  create_date_src,
  last_upd_date,
  upd_date_src,
  etl_update_date,
  CASE
    WHEN transaction_desc = 'Cancellation'
    THEN -1
    WHEN transaction_desc IN ('New EMI Policy First Installment', 'New One Time Policy')
    THEN 1
    ELSE 0
  END AS nop
FROM flagged_txn
WHERE
  rn = 1
  AND policy_no IS NOT NULL
  AND member_id IS NOT NULL
  AND (
    ind_reversal = 'N' OR (
      ind_reversal = 'Y' AND has_non_reversal = 0
    )
  )
  AND CAST(transaction_date AS DATE) <= CURRENT_DATE
"""), ['transaction_id', 'policy_no', 'member_id', 'transaction_desc', 'transaction_date', 'cont_no', 'transaction_type', 'create_date_src', 'last_upd_date', 'upd_date_src', 'etl_update_date', 'nop'])
    df_row1 = talend_schema(df_row1, [('transaction_id', 'String'), ('policy_no', 'String'), ('member_id', 'String'), ('transaction_desc', 'String'), ('transaction_date', 'Date'), ('cont_no', 'String'), ('transaction_type', 'String'), ('create_date_src', 'Date'), ('last_upd_date', 'Date'), ('upd_date_src', 'Date'), ('etl_update_date', 'Date'), ('nop', 'Integer')])
    # --- tPostgresqlInput tDBInput_3 (member)
    df_row2 = by_position(read_sql(f"""
WITH `BASE_POLICIES` AS (
  SELECT
    `ID`,
    `POLICY_NUMBER`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    `STATUS` = 'APPROVED' AND is_deleted = 'N' AND `POLICY_NUMBER` IS NOT NULL
), `ENROLLED_MEMBERS` AS (
  SELECT
    `PE`.`POLI_ID`,
    `IE`.`CODE` AS `MEMBER_ID`,
    `ENP`.`START_DATE`,
    `ENP`.`END_DATE`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
    ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
  JOIN (
    SELECT
      `ID`,
      `START_DATE`,
      `END_DATE`,
      `ENPR_ID`,
      __lat_k0
    FROM (
      SELECT
        `ID`,
        `START_DATE`,
        `END_DATE`,
        `ENPR_ID`,
        `POEN_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY `POEN_ID`
          ORDER BY `START_DATE` DESC NULLS FIRST, `ID` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV
      WHERE
        is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS ENP
    ON ENP.__lat_k0 = `PE`.`ID`
  WHERE
    `PE`.is_deleted = 'N' AND `IE`.`CODE` IS NOT NULL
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
    /* WHERE (\"END_DATE\" IS NULL OR CURRENT_DATE <= \"END_DATE\") AND */
    WHERE
      is_deleted = 'N'
  ) AS `sub`
  WHERE
    `RN` = 1
)
SELECT DISTINCT
  CAST(`P`.`POLICY_NUMBER` AS STRING),
  CAST(`EM`.`MEMBER_ID` AS STRING),
  `CONTRP`.`END_DATE` AS `Policy_END_DATE`,
  `CONTRP`.`START_DATE` AS `Policy_START_DATE`,
  `EM`.`START_DATE` AS member_start_date,
  `EM`.`END_DATE` AS member_end_date
FROM `BASE_POLICIES` AS `P`
JOIN `ENROLLED_MEMBERS` AS `EM`
  ON `EM`.`POLI_ID` = `P`.`ID`
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS `CONTRP`
  ON `CONTRP`.`POLI_ID` = `P`.`ID`
WHERE
  `EM`.`MEMBER_ID` IS NOT NULL
"""), ['POLICY_NUMBER', 'MEMBER_ID', 'Policy_END_DATE', 'Policy_START_DATE', 'member_start_date', 'member_end_date'])
    df_row2 = talend_schema(df_row2, [('POLICY_NUMBER', 'String'), ('MEMBER_ID', 'String'), ('Policy_END_DATE', 'Date'), ('Policy_START_DATE', 'Date'), ('member_start_date', 'Date'), ('member_end_date', 'Date')])
    # --- tPostgresqlInput tDBInput_4 (POL_INSURABLE_CLASSES_BV)
    df_row7 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    b.`ID` AS `POL_POLICY_ENROLLMENTS_BV_ID`,
    a.`CODE`,
    b.`POLI_ID`,
    PICC.`CODE` AS relationship_with_proposer,
    CAST(a.`POLICY_NUMBER` AS STRING) AS policy_no,
    CAST(c.`CODE` AS STRING) AS member_id,
    ROW_NUMBER() OVER (PARTITION BY b.`ID` ORDER BY b.`LAST_UPDATED_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS a
  INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS b
    ON a.`ID` = b.`POLI_ID` AND b.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS c
    ON b.`INSE_ID` = c.`ID` AND c.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS d
    ON c.`CODE` = d.`CODE` AND d.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POL_ENROLL_INS_CLASSES_BV AS PPE
    ON b.`ID` = PPE.`POEN_ID` AND PPE.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_INSURABLE_CLASSES_BV AS PICC
    ON PICC.`ID` = PPE.`INSC_ID` AND PICC.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV AS x
    ON b.`ID` = x.`BASE_TABLE_ID` AND x.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N'
) AS t
WHERE
  t.`RN` = 1
"""), ['POL_POLICY_ENROLLMENTS_BV_ID', 'CODE', 'POLI_ID', 'relationship_with_proposer', 'policy_no', 'member_id', 'RN'])
    df_row7 = talend_schema(df_row7, [('POL_POLICY_ENROLLMENTS_BV_ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('POLI_ID', 'BigDecimal'), ('relationship_with_proposer', 'String'), ('policy_no', 'String'), ('member_id', 'String'), ('RN', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_8 (NET_Premium and Gross)
    df_row13 = by_position(read_sql(f"""
WITH ranked AS (
  SELECT
    `FIN_TPD`.`POLICY_NUMBER` AS policy_number,
    `FIN_TPD`.`FIN_MESSAGE_ID` AS transaction_id,
    `FIN_TD`.`INSURABLE_ENTITY_CODE` AS member_id,
    ROW_NUMBER() OVER (
      PARTITION BY `FIN_TPD`.`FIN_MESSAGE_ID`
      ORDER BY `FIN_TD`.`INSURABLE_ENTITY_CODE` NULLS LAST
    ) AS rn
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
    ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
    ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
    ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
    AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_TPD`.is_deleted = 'N'
), premium_raw AS (
  SELECT
    CAST(`FIN_TPD`.`FIN_MESSAGE_ID` AS STRING) AS transaction_id,
    CAST(`FIN_TPD`.`POLICY_NUMBER` AS STRING) AS policy_no,
    `FIN_TDPD`.`GENERAL_LEDGER_ACCOUNT` AS gl_account,
    `FIN_TD`.`AMOUNT` AS amount,
    CASE
      WHEN `FIN_TD`.`INSURABLE_ENTITY_CODE` IS NULL
      THEN r.member_id
      ELSE CAST(`FIN_TD`.`INSURABLE_ENTITY_CODE` AS STRING)
    END AS member_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
    ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
    ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
    ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
    AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_TPD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAIL_PROC_DATA_BV AS `FIN_TDPD`
    ON `FIN_TDPD`.`FTDL_ID` = `FIN_TD`.`ID`
    AND `FIN_TDPD`.is_deleted = 'N'
    AND `FIN_TDPD`.`IND_INVOICE` <> 'N'
  LEFT JOIN ranked AS r
    ON `FIN_TPD`.`FIN_MESSAGE_ID` = r.transaction_id AND r.rn = 1
  WHERE
    `FIN_BASE`.is_deleted = 'N'
)
SELECT
  transaction_id,
  policy_no,
  member_id,
  SUM(CASE WHEN gl_account IN ('90191080', '61011010') THEN amount ELSE 0 END) AS net_premium,
  CASE
    WHEN BOOL_OR(gl_account = '90191080')
    THEN SUM(CASE WHEN gl_account IN ('90191080', '61011010') THEN amount ELSE 0 END)
    ELSE SUM(CASE WHEN gl_account <> '90191080' THEN amount ELSE 0 END)
  END AS gross_premium
FROM premium_raw
GROUP BY
  transaction_id,
  policy_no,
  member_id
"""), ['transaction_id', 'policy_no', 'member_id', 'net_premium', 'gross_premium'])
    df_row13 = talend_schema(df_row13, [('transaction_id', 'String'), ('policy_no', 'String'), ('member_id', 'String'), ('net_premium', 'BigDecimal'), ('gross_premium', 'BigDecimal')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['transaction_id', 'policy_no', 'member_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.transaction_id")).eqNullSafe(F.col("row13.transaction_id")) & (F.col("row1.policy_no")).eqNullSafe(F.col("row13.policy_no")) & (F.col("row1.member_id")).eqNullSafe(F.col("row13.member_id")), 'left')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_no")).eqNullSafe(F.col("row16.policy_number")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['transaction_id', 'policy_no', 'member_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.transaction_id")).eqNullSafe(F.col("row17.transaction_id")) & (F.col("row1.policy_no")).eqNullSafe(F.col("row17.policy_no")) & (F.col("row1.member_id")).eqNullSafe(F.col("row17.member_id")), 'left')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['POLICY_NUMBER', 'MEMBER_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_no")).eqNullSafe(F.col("row2.POLICY_NUMBER")) & (F.col("row1.member_id")).eqNullSafe(F.col("row2.MEMBER_ID")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['policy_no', 'member_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_no")).eqNullSafe(F.col("row7.policy_no")) & (F.col("row1.member_id")).eqNullSafe(F.col("row7.member_id")), 'left')
    _m = _m.withColumn("__var_transaction_reporting_date", F.when((F.col("row1.transaction_date").isNull() & F.col("row16.policy_start_date").isNull()), F.lit(None)).otherwise(F.when(F.col("row1.transaction_date").isNull(), F.col("row16.policy_start_date")).otherwise(F.when(F.col("row16.policy_start_date").isNull(), F.col("row1.transaction_date")).otherwise(F.when((F.col("row1.transaction_date") > F.col("row16.policy_start_date")), F.col("row1.transaction_date")).otherwise(F.col("row16.policy_start_date"))))))
    _m = _m.withColumn("__var_relationship_with_proposer", F.when(ISNULL(F.col("row7.relationship_with_proposer")), F.lit(None)).otherwise(F.when(F.coalesce(F.lower(F.lit('SELF')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('E')).otherwise(F.when(F.coalesce(F.lower(F.lit('SPOUSE')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('S')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMPLOYEE-SON')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('2')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('MOTHER-IN-LAW')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP FATHER IN LAW')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('H')).otherwise(F.when(F.coalesce(F.lower(F.lit('FATHER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('F')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP SPOUSE')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('1')).otherwise(F.when(F.coalesce(F.lower(F.lit('SON')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('C')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER-IN-LAW')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('MOTHER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('M')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP DAUGHTER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('3')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMPLOYEE')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('Q')).otherwise(F.when(F.coalesce(F.lower(F.lit('FATHER-IN-LAW')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('H')).otherwise(F.when(F.coalesce(F.lower(F.lit('PARTNER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('Y')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP FATHER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('F')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER IN LAW')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('DAUGHTER')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('D')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP SON')) == F.lower(F.col("row7.relationship_with_proposer")), F.lit(False)), F.lit('2')).otherwise(F.lit(None))))))))))))))))))))))
    df_out3 = _m.select(
    F.col("row1.transaction_id").alias('transaction_id'),
    F.col("row1.transaction_type").alias('transaction_type'),
    F.col("row1.policy_no").alias('policy_no'),
    F.col("row1.transaction_desc").alias('transaction_desc'),
    F.col("row1.transaction_date").alias('transaction_date'),
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row13.net_premium").alias('net_premium'),
    F.col("row13.gross_premium").alias('gross_premium'),
    getCurrentDate().alias('last_upd_date'),
    F.col("__var_transaction_reporting_date").alias('transaction_reporting_date'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    F.lit('B2C').alias('business_model'),
    F.lit('0').alias('adj_code'),
    F.col("row1.nop").alias('nop'),
    F.col("row17.policy_nol").alias('policy_nol'),
    F.lit('NA').alias('cont_yymm'),
    F.lit('0').alias('classid'),
    F.col("row1.transaction_desc").alias('adj_desc'),
    F.col("row1.etl_update_date").alias('replicationdatetime'),
    F.when(ISNULL(F.col("row1.transaction_date")), F.lit('U')).otherwise(F.lit('F')).alias('transaction_status'),
    F.lit(None).alias('batch_run_date'),
    F.lit(None).alias('nof'),
    F.lit(None).alias('unique_identifier'),
    F.col("row1.create_date_src").alias('create_date_src'),
    F.col("row1.upd_date_src").alias('upd_date_src'),
    F.col("row1.member_id").alias('membership_id'),
    F.col("row1.member_id").alias('member_no'),
    F.when((jcompare_col(F.col("row2.member_start_date"), F.col("row2.Policy_START_DATE")) < F.lit(0)), F.col("row2.Policy_START_DATE")).otherwise(F.col("row2.member_start_date")).alias('mbr_risk_startdate'),
    F.when(ISNULL(F.col("row2.member_end_date")), F.col("row2.Policy_END_DATE")).otherwise(F.col("row2.member_end_date")).alias('mbr_risk_enddate'),
    F.col("row1.create_date_src").alias('txn_upd_date'),
    F.round((F.when(F.col("row13.net_premium").isNull(), F.lit(Decimal(str(0)))).otherwise(F.col("row13.net_premium")) * F.lit(Decimal(str('0.10')))), 2).alias('risk_premium'),
    F.col("row13.net_premium").alias('policy_gwp'),
    F.col("__var_relationship_with_proposer").alias('relationship_with_proposer'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_2 (policy_member_premium)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out3.select(F.col("transaction_id").alias("transaction_id"), F.col("transaction_type").alias("transaction_type"), F.col("policy_no").alias("policy_no"), F.col("transaction_desc").alias("transaction_desc"), F.col("transaction_date").alias("transaction_date"), F.col("cont_no").alias("cont_no"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("last_upd_date").alias("last_upd_date"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("business_model").alias("business_model"), F.col("adj_code").alias("adj_code"), F.col("nop").alias("nop"), F.col("policy_nol").alias("policy_nol"), F.col("cont_yymm").alias("cont_yymm"), F.col("classid").alias("classid"), F.col("adj_desc").alias("adj_desc"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("transaction_status").alias("transaction_status"), F.col("batch_run_date").alias("batch_run_date"), F.col("nof").alias("nof"), F.col("unique_identifier").alias("unique_identifier"), F.col("create_date_src").alias("create_date_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("mbr_risk_startdate").alias("mbr_risk_startdate"), F.col("mbr_risk_enddate").alias("mbr_risk_enddate"), F.col("txn_upd_date").alias("txn_upd_date"), F.col("risk_premium").alias("risk_premium"), F.col("policy_gwp").alias("policy_gwp"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_10 (policy_nol)
    df_row15 = by_position(read_sql(f"""
WITH eldest_member_cte AS (
  SELECT
    `POLI_ID`,
    eldest_member_id
  FROM (
    SELECT
      `ENR`.`POLI_ID` AS `POLI_ID`,
      CAST(`IE`.`CODE` AS STRING) AS eldest_member_id,
      ROW_NUMBER() OVER (PARTITION BY `ENR`.`POLI_ID` ORDER BY `ENR`.`POLI_ID` NULLS LAST) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `ENR`
    INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
      ON `ENR`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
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
  ) AS _t
  WHERE
    _row_number = 1
), policy_map AS (
  SELECT
    CAST(`POLICY_NUMBER` AS STRING) AS policy_no,
    `ID` AS poli_id,
    (
      COALESCE(`ADULTS_COVERED`, 0) + COALESCE(`CHILD_COVERED`, 0)
    ) AS policy_nol
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N' AND `POLICY_NUMBER` IS NOT NULL AND `STATUS` = 'APPROVED'
), premium_raw AS (
  SELECT DISTINCT
    CAST(`FIN_TPD`.`FIN_MESSAGE_ID` AS STRING) AS transaction_id,
    CAST(`FIN_TPD`.`POLICY_NUMBER` AS STRING) AS policy_no,
    CASE
      WHEN `FIN_TD`.`INSURABLE_ENTITY_CODE` IS NULL
      THEN e.eldest_member_id
      ELSE CAST(`FIN_TD`.`INSURABLE_ENTITY_CODE` AS STRING)
    END AS member_id,
    e.eldest_member_id,
    pm.policy_nol
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
    ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
    ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
    ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
    AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_TPD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAIL_PROC_DATA_BV AS `FIN_TDPD`
    ON `FIN_TDPD`.`FTDL_ID` = `FIN_TD`.`ID` AND `FIN_TDPD`.is_deleted = 'N'
  LEFT JOIN policy_map AS pm
    ON pm.policy_no = CAST(`FIN_TPD`.`POLICY_NUMBER` AS STRING)
  LEFT JOIN eldest_member_cte AS e
    ON e.`POLI_ID` = pm.poli_id
  WHERE
    `FIN_BASE`.is_deleted = 'N'
    AND `FIN_TDPD`.`GENERAL_LEDGER_ACCOUNT` IN ('90191080', '61011010')
)
SELECT
  transaction_id,
  policy_no,
  member_id,
  CASE WHEN member_id = MAX(eldest_member_id) THEN MAX(policy_nol) ELSE 0 END AS policy_nol
FROM premium_raw
GROUP BY
  transaction_id,
  policy_no,
  member_id
"""), ['transaction_id', 'policy_no', 'member_id', 'policy_nol'])
    df_row15 = talend_schema(df_row15, [('transaction_id', 'String'), ('policy_no', 'String'), ('member_id', 'String'), ('policy_nol', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_13 (POL_INSURABLE_CLASSES_BV)
    df_row18 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    b.`ID` AS `POL_POLICY_ENROLLMENTS_BV_ID`,
    a.`CODE`,
    b.`POLI_ID`,
    PICC.`CODE` AS relationship_with_proposer,
    CAST(a.`POLICY_NUMBER` AS STRING) AS policy_no,
    CAST(c.`CODE` AS STRING) AS member_id,
    ROW_NUMBER() OVER (PARTITION BY b.`ID` ORDER BY b.`LAST_UPDATED_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS a
  INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS b
    ON a.`ID` = b.`POLI_ID` AND b.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS c
    ON b.`INSE_ID` = c.`ID` AND c.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS d
    ON c.`CODE` = d.`CODE` AND d.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POL_ENROLL_INS_CLASSES_BV AS PPE
    ON b.`ID` = PPE.`POEN_ID` AND PPE.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_INSURABLE_CLASSES_BV AS PICC
    ON PICC.`ID` = PPE.`INSC_ID` AND PICC.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV AS x
    ON b.`ID` = x.`BASE_TABLE_ID` AND x.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N' AND a.`STATUS` = 'APPROVED'
) AS t
WHERE
  t.`RN` = 1
"""), ['POL_POLICY_ENROLLMENTS_BV_ID', 'CODE', 'POLI_ID', 'relationship_with_proposer', 'policy_no', 'member_id', 'RN'])
    df_row18 = talend_schema(df_row18, [('POL_POLICY_ENROLLMENTS_BV_ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('POLI_ID', 'BigDecimal'), ('relationship_with_proposer', 'String'), ('policy_no', 'String'), ('member_id', 'String'), ('RN', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_5 (member)
    df_row8 = by_position(read_sql(f"""
WITH `BASE_POLICIES` AS (
  SELECT
    `ID`,
    `POLICY_NUMBER`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    `STATUS` = 'APPROVED' AND is_deleted = 'N' AND `POLICY_NUMBER` IS NOT NULL
), `ENROLLED_MEMBERS` AS (
  SELECT
    `PE`.`POLI_ID`,
    `IE`.`CODE` AS `MEMBER_ID`,
    `ENP`.`START_DATE`,
    `ENP`.`END_DATE`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
    ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
  JOIN (
    SELECT
      `ID`,
      `START_DATE`,
      `END_DATE`,
      `ENPR_ID`,
      __lat_k0
    FROM (
      SELECT
        `ID`,
        `START_DATE`,
        `END_DATE`,
        `ENPR_ID`,
        `POEN_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY `POEN_ID`
          ORDER BY `START_DATE` DESC NULLS FIRST, `ID` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV
      WHERE
        is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS ENP
    ON ENP.__lat_k0 = `PE`.`ID`
  WHERE
    `PE`.is_deleted = 'N' AND `IE`.`CODE` IS NOT NULL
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
    /* WHERE (\"END_DATE\" IS NULL OR CURRENT_DATE <= \"END_DATE\") AND */
    WHERE
      is_deleted = 'N'
  ) AS `sub`
  WHERE
    `RN` = 1
)
SELECT DISTINCT
  CAST(`P`.`POLICY_NUMBER` AS STRING),
  CAST(`EM`.`MEMBER_ID` AS STRING),
  `CONTRP`.`END_DATE` AS `Policy_END_DATE`,
  `CONTRP`.`START_DATE` AS `Policy_START_DATE`,
  `EM`.`START_DATE` AS member_start_date,
  `EM`.`END_DATE` AS member_end_date
FROM `BASE_POLICIES` AS `P`
JOIN `ENROLLED_MEMBERS` AS `EM`
  ON `EM`.`POLI_ID` = `P`.`ID`
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS `CONTRP`
  ON `CONTRP`.`POLI_ID` = `P`.`ID`
WHERE
  `EM`.`MEMBER_ID` IS NOT NULL
"""), ['POLICY_NUMBER', 'MEMBER_ID', 'Policy_END_DATE', 'Policy_START_DATE', 'member_start_date', 'member_end_date'])
    df_row8 = talend_schema(df_row8, [('POLICY_NUMBER', 'String'), ('MEMBER_ID', 'String'), ('Policy_END_DATE', 'Date'), ('Policy_START_DATE', 'Date'), ('member_start_date', 'Date'), ('member_end_date', 'Date')])
    # --- tPostgresqlInput tDBInput_7
    df_row12 = by_position(read_sql(f"""
WITH latest_policy AS (
  SELECT
    `ID`,
    `POLICY_NUMBER`
  FROM (
    SELECT
      `ID`,
      CAST(`POLICY_NUMBER` AS STRING) AS `POLICY_NUMBER`,
      ROW_NUMBER() OVER (PARTITION BY `POLICY_NUMBER` ORDER BY `VERSION` DESC NULLS FIRST) AS `ANCHOR_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N' AND `STATUS` = 'APPROVED' AND `POLICY_NUMBER` IS NOT NULL
  ) AS `ranked`
  WHERE
    `ANCHOR_RN` = 1
), latest_contr_period AS (
  SELECT
    `POLI_ID`,
    `START_DATE`
  FROM (
    SELECT
      `POLI_ID` AS `POLI_ID`,
      `START_DATE` AS `START_DATE`,
      ROW_NUMBER() OVER (
        PARTITION BY `POLI_ID`
        ORDER BY `POLI_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_CONTR_PERIODS_BV
    WHERE
      is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
)
SELECT
  CAST(p.`POLICY_NUMBER` AS STRING) AS policy_number,
  c.`START_DATE` AS policy_start_date
FROM latest_policy AS p
LEFT JOIN latest_contr_period AS c
  ON c.`POLI_ID` = p.`ID`
"""), ['policy_number', 'policy_start_date'])
    df_row12 = talend_schema(df_row12, [('policy_number', 'String'), ('policy_start_date', 'Date')])
    # --- tPostgresqlInput tDBInput_9 (FIN_FINANCIAL_TRANSACTIONS_BV)
    df_row14 = by_position(read_sql(f"""
WITH txn_data AS (
  SELECT
    td.`INSURABLE_ENTITY_CODE` AS member_id,
    tpd.`FIN_MESSAGE_ID` AS transaction_id,
    CAST(tpd.`POLICY_NUMBER` AS STRING) AS policy_no,
    CASE
      WHEN tdpd.`GENERAL_LEDGER_ACCOUNT` = '90191080'
      THEN td.`COMPONENT_CODE`
      ELSE tpd.`TRANSACTION_CATEGORY`
    END AS transaction_desc,
    tpd.`FIN_MESSAGE_HANDLED_DATETIME` AS transaction_date,
    tpd.`POLICY_CODE` AS cont_no,
    tpd.`LAST_UPDATED_DATE` AS last_upd_date,
    tpd.`LAST_UPDATED_DATE` AS create_date_src,
    tpd.`etl_create_date` AS upd_date_src,
    tpd.`etl_update_date` AS etl_update_date,
    ft.`IND_REVERSAL` AS ind_reversal,
    CASE
      WHEN tdpd.`GENERAL_LEDGER_ACCOUNT` = '90191080'
      THEN 'CN_DN'
      WHEN tpd.`TRANSACTION_CATEGORY` IN (
        'Cancellation',
        'Change ENDORSEMENT',
        'Change ENDT_MEMBER_DETAILS',
        'Change ENDT_NOMINEE_DETAILS',
        'Change ENDT_TERM_MEMBER',
        'Change REINSTATEMENT',
        'Premium invoice gross amount'
      )
      THEN 'AV'
      WHEN tpd.`TRANSACTION_CATEGORY` IN (
        'Change NEW_POLICY',
        'Change null',
        'New One Time Policy',
        'New Policy Invoice',
        'New EMI Policy First Installment'
      )
      THEN 'IV'
      WHEN tpd.`TRANSACTION_CATEGORY` LIKE 'EMI Installment%'
      THEN 'EMI'
      ELSE 'AV'
    END AS transaction_type,
    ROW_NUMBER() OVER (
      PARTITION BY tpd.`FIN_MESSAGE_ID`, tpd.`POLICY_NUMBER`, td.`INSURABLE_ENTITY_CODE`
      ORDER BY tpd.`FIN_MESSAGE_HANDLED_DATETIME` DESC NULLS FIRST, CASE WHEN ft.`IND_REVERSAL` = 'N' THEN 0 ELSE 1 END NULLS LAST, tpd.`LAST_UPDATED_DATE` DESC NULLS FIRST
    ) AS rn
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS ft
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS td
    ON td.`FTRN_ID` = ft.`ID` AND td.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS tpd
    ON tpd.`FTRN_ID` = ft.`ID`
    AND tpd.is_deleted = 'N'
    AND tpd.`FIN_MESSAGE_ID` IS NOT NULL
    AND NOT tpd.`TRANSACTION_CATEGORY` IN ('Unexpected selection by EMI calculation process')
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAIL_PROC_DATA_BV AS tdpd
    ON tdpd.`FTDL_ID` = td.`ID` AND tdpd.is_deleted = 'N'
  WHERE
    ft.is_deleted = 'N'
    AND tdpd.`GENERAL_LEDGER_ACCOUNT` IN ('90191080', '61011010')
    AND tpd.`FIN_MESSAGE_ID` IN (
      SELECT
        transaction_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_member_premium_incremental_id
    )
), flagged_txn AS (
  SELECT
    t.*,
    MAX(CASE WHEN ind_reversal = 'N' THEN 1 ELSE 0 END) OVER (PARTITION BY transaction_id) AS has_non_reversal
  FROM txn_data AS t
), ranked AS (
  SELECT
    `FIN_TPD`.`POLICY_NUMBER` AS policy_number,
    `FIN_TPD`.`FIN_MESSAGE_ID` AS transaction_id,
    `FIN_TD`.`INSURABLE_ENTITY_CODE` AS member_id,
    ROW_NUMBER() OVER (
      PARTITION BY `FIN_TPD`.`FIN_MESSAGE_ID`
      ORDER BY `FIN_TD`.`INSURABLE_ENTITY_CODE` NULLS LAST
    ) AS rn
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
    ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
    ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
    ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
    AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_TPD`.is_deleted = 'N'
), premium_raw AS (
  SELECT
    CAST(`FIN_TPD`.`FIN_MESSAGE_ID` AS STRING) AS transaction_id,
    CAST(`FIN_TPD`.`POLICY_NUMBER` AS STRING) AS policy_no,
    `FIN_TDPD`.`GENERAL_LEDGER_ACCOUNT` AS gl_account,
    `FIN_TD`.`AMOUNT` AS amount,
    CASE
      WHEN `FIN_TD`.`INSURABLE_ENTITY_CODE` IS NULL
      THEN r.member_id
      ELSE CAST(`FIN_TD`.`INSURABLE_ENTITY_CODE` AS STRING)
    END AS member_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
    ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
    ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
    ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
    AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
    AND `FIN_TPD`.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAIL_PROC_DATA_BV AS `FIN_TDPD`
    ON `FIN_TDPD`.`FTDL_ID` = `FIN_TD`.`ID`
    AND `FIN_TDPD`.is_deleted = 'N'
    AND `FIN_TDPD`.`IND_INVOICE` <> 'N'
  LEFT JOIN ranked AS r
    ON `FIN_TPD`.`FIN_MESSAGE_ID` = r.transaction_id AND r.rn = 1
  WHERE
    `FIN_BASE`.is_deleted = 'N'
    AND `FIN_TPD`.`FIN_MESSAGE_ID` IN (
      SELECT
        transaction_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_member_premium_incremental_id
    )
), premium AS (
  SELECT
    transaction_id,
    policy_no,
    member_id,
    SUM(CASE WHEN gl_account IN ('90191080', '61011010') THEN amount ELSE 0 END) AS net_premium,
    CASE
      WHEN BOOL_OR(gl_account = '90191080')
      THEN SUM(CASE WHEN gl_account IN ('90191080', '61011010') THEN amount ELSE 0 END)
      ELSE SUM(CASE WHEN gl_account <> '90191080' THEN amount ELSE 0 END)
    END AS gross_premium
  FROM premium_raw
  GROUP BY
    transaction_id,
    policy_no,
    member_id
)
SELECT
  f.transaction_id,
  f.policy_no,
  f.member_id,
  f.transaction_desc,
  f.transaction_date,
  f.cont_no,
  f.transaction_type,
  f.create_date_src,
  f.last_upd_date,
  f.upd_date_src,
  f.etl_update_date,
  CASE
    WHEN f.transaction_desc = 'Cancellation'
    THEN -1
    WHEN f.transaction_desc IN ('New EMI Policy First Installment', 'New One Time Policy')
    THEN 1
    ELSE 0
  END AS nop,
  p.net_premium,
  p.gross_premium
FROM flagged_txn AS f
LEFT JOIN premium AS p
  ON p.transaction_id = CAST(f.transaction_id AS STRING)
  AND p.policy_no = f.policy_no
  AND p.member_id = CAST(f.member_id AS STRING)
WHERE
  f.rn = 1
  AND f.policy_no IS NOT NULL
  AND f.member_id IS NOT NULL
  AND (
    f.ind_reversal = 'N' OR (
      f.ind_reversal = 'Y' AND f.has_non_reversal = 0
    )
  )
  AND CAST(f.transaction_date AS DATE) <= CURRENT_DATE
"""), ['transaction_id', 'policy_no', 'member_id', 'transaction_desc', 'transaction_date', 'cont_no', 'transaction_type', 'create_date_src', 'last_upd_date', 'upd_date_src', 'etl_update_date', 'nop', 'net_premium', 'gross_premium'])
    df_row14 = talend_schema(df_row14, [('transaction_id', 'String'), ('policy_no', 'String'), ('member_id', 'String'), ('transaction_desc', 'String'), ('transaction_date', 'Date'), ('cont_no', 'String'), ('transaction_type', 'String'), ('create_date_src', 'Date'), ('last_upd_date', 'Date'), ('upd_date_src', 'Date'), ('etl_update_date', 'Date'), ('nop', 'Integer'), ('net_premium', 'BigDecimal'), ('gross_premium', 'BigDecimal')])
    # --- tMap tMap_3
    _m = df_row14.alias('row14')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.policy_no")).eqNullSafe(F.col("row12.policy_number")), 'left')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['transaction_id', 'policy_no', 'member_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.policy_no")).eqNullSafe(F.col("row15.transaction_id")) & (F.col("row14.policy_no")).eqNullSafe(F.col("row15.policy_no")) & (F.col("row14.member_id")).eqNullSafe(F.col("row15.member_id")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['POLICY_NUMBER', 'MEMBER_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.policy_no")).eqNullSafe(F.col("row8.POLICY_NUMBER")) & (F.col("row14.member_id")).eqNullSafe(F.col("row8.MEMBER_ID")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['policy_no', 'member_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.policy_no")).eqNullSafe(F.col("row18.policy_no")) & (F.col("row14.member_id")).eqNullSafe(F.col("row18.member_id")), 'left')
    _m = _m.withColumn("__var_transaction_reporting_date", F.when((F.col("row14.transaction_date").isNull() & F.col("row12.policy_start_date").isNull()), F.lit(None)).otherwise(F.when(F.col("row14.transaction_date").isNull(), F.col("row12.policy_start_date")).otherwise(F.when(F.col("row12.policy_start_date").isNull(), F.col("row14.transaction_date")).otherwise(F.when((F.col("row14.transaction_date") > F.col("row12.policy_start_date")), F.col("row14.transaction_date")).otherwise(F.col("row12.policy_start_date"))))))
    _m = _m.withColumn("__var_relationship_with_proposer", F.when(ISNULL(F.col("row18.relationship_with_proposer")), F.lit(None)).otherwise(F.when(F.coalesce(F.lower(F.lit('SELF')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('E')).otherwise(F.when(F.coalesce(F.lower(F.lit('SPOUSE')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('S')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMPLOYEE-SON')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('2')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('MOTHER-IN-LAW')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP FATHER IN LAW')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('H')).otherwise(F.when(F.coalesce(F.lower(F.lit('FATHER')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('F')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP SPOUSE')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('1')).otherwise(F.when(F.coalesce(F.lower(F.lit('SON')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('C')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER-IN-LAW')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('MOTHER')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('M')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP DAUGHTER')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('3')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMPLOYEE')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('Q')).otherwise(F.when(F.coalesce(F.lower(F.lit('FATHER-IN-LAW')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('H')).otherwise(F.when(F.coalesce(F.lower(F.lit('PARTNER')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('Y')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP FATHER')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('F')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP MOTHER IN LAW')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('I')).otherwise(F.when(F.coalesce(F.lower(F.lit('DAUGHTER')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('D')).otherwise(F.when(F.coalesce(F.lower(F.lit('EMP SON')) == F.lower(F.col("row18.relationship_with_proposer")), F.lit(False)), F.lit('2')).otherwise(F.lit(None))))))))))))))))))))))
    df_out2 = _m.select(
    F.col("row14.transaction_id").alias('transaction_id'),
    F.col("row14.transaction_type").alias('transaction_type'),
    F.col("row14.policy_no").alias('policy_no'),
    F.col("row14.transaction_desc").alias('transaction_desc'),
    F.col("row14.transaction_date").alias('transaction_date'),
    F.col("row14.cont_no").alias('cont_no'),
    F.col("row14.net_premium").alias('net_premium'),
    F.col("row14.gross_premium").alias('gross_premium'),
    getCurrentDate().alias('last_upd_date'),
    F.col("__var_transaction_reporting_date").alias('transaction_reporting_date'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    F.lit('B2C').alias('business_model'),
    F.lit('0').alias('adj_code'),
    F.col("row14.nop").alias('nop'),
    F.col("row15.policy_nol").alias('policy_nol'),
    F.lit('NA').alias('cont_yymm'),
    F.lit('0').alias('classid'),
    F.col("row14.transaction_desc").alias('adj_desc'),
    F.col("row14.etl_update_date").alias('replicationdatetime'),
    F.when(ISNULL(F.col("row14.transaction_date")), F.lit('U')).otherwise(F.lit('F')).alias('transaction_status'),
    F.lit(None).alias('batch_run_date'),
    F.lit(None).alias('nof'),
    F.lit(None).alias('unique_identifier'),
    F.col("row14.create_date_src").alias('create_date_src'),
    F.col("row14.upd_date_src").alias('upd_date_src'),
    F.col("row14.member_id").alias('membership_id'),
    F.col("row14.member_id").alias('member_no'),
    F.when((jcompare_col(F.col("row8.member_start_date"), F.col("row8.Policy_START_DATE")) < F.lit(0)), F.col("row8.Policy_START_DATE")).otherwise(F.col("row8.member_start_date")).alias('mbr_risk_startdate'),
    F.when(ISNULL(F.col("row8.member_end_date")), F.col("row8.Policy_END_DATE")).otherwise(F.col("row8.member_end_date")).alias('mbr_risk_enddate'),
    F.col("row14.create_date_src").alias('txn_upd_date'),
    F.round((F.when(F.col("row14.net_premium").isNull(), F.lit(Decimal(str(0)))).otherwise(F.col("row14.net_premium")) * F.lit(Decimal(str('0.10')))), 2).alias('risk_premium'),
    F.col("row14.net_premium").alias('policy_gwp'),
    F.col("__var_relationship_with_proposer").alias('relationship_with_proposer'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_8 (policy_member_premium)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("transaction_id").alias("transaction_id"), F.col("transaction_type").alias("transaction_type"), F.col("policy_no").alias("policy_no"), F.col("transaction_desc").alias("transaction_desc"), F.col("transaction_date").alias("transaction_date"), F.col("cont_no").alias("cont_no"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("last_upd_date").alias("last_upd_date"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("business_model").alias("business_model"), F.col("adj_code").alias("adj_code"), F.col("nop").alias("nop"), F.col("policy_nol").alias("policy_nol"), F.col("cont_yymm").alias("cont_yymm"), F.col("classid").alias("classid"), F.col("adj_desc").alias("adj_desc"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("transaction_status").alias("transaction_status"), F.col("batch_run_date").alias("batch_run_date"), F.col("nof").alias("nof"), F.col("unique_identifier").alias("unique_identifier"), F.col("create_date_src").alias("create_date_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("mbr_risk_startdate").alias("mbr_risk_startdate"), F.col("mbr_risk_enddate").alias("mbr_risk_enddate"), F.col("txn_upd_date").alias("txn_upd_date"), F.col("risk_premium").alias("risk_premium"), F.col("policy_gwp").alias("policy_gwp"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE_OR_INSERT', keys=['transaction_id', 'source_application', 'membership_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (NET_premium and Gross)
    # tPostgresqlInput tDBInput_6 is deactivated in Talend
    pass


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
