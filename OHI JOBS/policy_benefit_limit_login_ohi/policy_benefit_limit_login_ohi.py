# Databricks notebook source
# Translated from Talend job policy_benefit_limit_login_ohi 1.5 (OHI JOBS/policy_benefit_limit_login_ohi/process/policy_benefit_limit_login_ohi_1.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_benefit_limit_login_ohi'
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
 'target_table_name': 'policy_benefit_limit',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_policy_benefit_limit_ohi.csv"',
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
) AS ab /* select '2026-05-27 00:00:00' as last_load_date */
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
    sj_tDBRow_1()  # COMPONENT_OK tJava_6 -> tDBRow_1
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
SELECT DISTINCT
  application_id
FROM (
  /* 1. Policy change */
  SELECT
    CAST(P.`APPLICATION_ID` AS STRING) AS application_id
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
  WHERE
    P.is_deleted = 'N'
    AND P.`APPLICATION_ID` IS NOT NULL
    AND P.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  /* 2. Enrollment change */
  SELECT
    CAST(P.`APPLICATION_ID` AS STRING)
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
    ON PE.`POLI_ID` = P.`ID` AND P.is_deleted = 'N' AND P.`APPLICATION_ID` IS NOT NULL
  WHERE
    PE.is_deleted = 'N' AND PE.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  /* 3. Enrollment product change */
  SELECT
    CAST(P.`APPLICATION_ID` AS STRING)
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS ENP
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
    ON ENP.`POEN_ID` = PE.`ID` AND PE.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
    ON PE.`POLI_ID` = P.`ID` AND P.is_deleted = 'N' AND P.`APPLICATION_ID` IS NOT NULL
  WHERE
    ENP.is_deleted = 'N' AND ENP.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  /* 4. Enroll product details change */
  SELECT
    CAST(P.`APPLICATION_ID` AS STRING)
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLL_PRODUCT_DETAILS_BV AS EPD
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS ENP
    ON EPD.`ENPR_ID` = ENP.`ENPR_ID` AND ENP.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
    ON ENP.`POEN_ID` = PE.`ID` AND PE.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
    ON PE.`POLI_ID` = P.`ID` AND P.is_deleted = 'N' AND P.`APPLICATION_ID` IS NOT NULL
  WHERE
    EPD.is_deleted = 'N' AND EPD.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  /* 5. Product master change */
  SELECT
    CAST(P.`APPLICATION_ID` AS STRING)
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.PAS_PRODUCTS_BV AS PP
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLL_PRODUCT_DETAILS_BV AS EPD
    ON PP.`ID` = EPD.`PROD_ID` AND EPD.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS ENP
    ON EPD.`ENPR_ID` = ENP.`ENPR_ID` AND ENP.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
    ON ENP.`POEN_ID` = PE.`ID` AND PE.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
    ON PE.`POLI_ID` = P.`ID` AND P.is_deleted = 'N' AND P.`APPLICATION_ID` IS NOT NULL
  WHERE
    PP.is_deleted = 'N' AND PP.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  /* 6. Parameter values change */
  SELECT
    CAST(P.`APPLICATION_ID` AS STRING)
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS PV
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS ENP
    ON PV.`POEP_ID` = ENP.`ID` AND ENP.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
    ON ENP.`POEN_ID` = PE.`ID` AND PE.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
    ON PE.`POLI_ID` = P.`ID` AND P.is_deleted = 'N' AND P.`APPLICATION_ID` IS NOT NULL
  WHERE
    PV.is_deleted = 'N' AND PV.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  /* 7. Parameter alias change */
  SELECT
    CAST(P.`APPLICATION_ID` AS STRING)
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_ALIASES_BV AS PA
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS PV
    ON PA.`ID` = PV.`PARA_ID` AND PV.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS ENP
    ON PV.`POEP_ID` = ENP.`ID` AND ENP.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
    ON ENP.`POEN_ID` = PE.`ID` AND PE.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
    ON PE.`POLI_ID` = P.`ID` AND P.is_deleted = 'N' AND P.`APPLICATION_ID` IS NOT NULL
  WHERE
    PA.is_deleted = 'N' AND PA.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  /* 8. Add-on transaction change */
  SELECT
    CAST(P.`APPLICATION_ID` AS STRING)
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ADD_ONS_BV AS PAO
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS ENP
    ON PAO.`POEP_ID` = ENP.`ID` AND ENP.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
    ON ENP.`POEN_ID` = PE.`ID` AND PE.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
    ON PE.`POLI_ID` = P.`ID` AND P.is_deleted = 'N' AND P.`APPLICATION_ID` IS NOT NULL
  WHERE
    PAO.is_deleted = 'N' AND PAO.etl_update_date >= '{context.last_load_date}'
  UNION ALL
  /* 9. Add-on master change */
  SELECT
    CAST(P.`APPLICATION_ID` AS STRING)
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ADD_ONS_BV AS PA
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ADD_ONS_BV AS PAO
    ON PA.`ID` = PAO.`ADDO_ID` AND PAO.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS ENP
    ON PAO.`POEP_ID` = ENP.`ID` AND ENP.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
    ON ENP.`POEN_ID` = PE.`ID` AND PE.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
    ON PE.`POLI_ID` = P.`ID` AND P.is_deleted = 'N' AND P.`APPLICATION_ID` IS NOT NULL
  WHERE
    PA.is_deleted = 'N' AND PA.etl_update_date >= '{context.last_load_date}'
) AS incremental_union
"""), ['application_id'])
    df_row22 = talend_schema(df_row22, [('application_id', 'String')])
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_policy_benefit_limit_login_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("application_id").alias("application_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_3()  # SUBJOB_OK tDBInput_26 -> tDBInput_3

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
    'POL_POLICY_ENROLLMENTS_BV',
    'POL_ENROLL_PRODUCT_DETAILS_BV',
    'POL_PARAMETER_VALUES_BV',
    'POL_PARAMETER_ALIASES_BV',
    'POL_POLICY_ENROLL_PRODUCTS_BV',
    'PAS_PRODUCTS_BV',
    'POL_POLICY_ADD_ONS_BV',
    'POL_ADD_ONS_BV'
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
    # --- tPostgresqlInput tDBInput_4 (POL_PARAMETER_VALUES_BV)
    df_row1 = by_position(read_sql(f"""
WITH `POL_BASE` AS (
  SELECT
    `ID`,
    `APPLICATION_ID`,
    `POLICY_NUMBER`,
    `VERSION`,
    `CREATION_DATE`,
    `LAST_UPDATED_DATE`,
    CASE
      WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
      THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
      ELSE CAST(`APPLICATION_ID` AS STRING)
    END AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N' AND `APPLICATION_ID` IS NOT NULL
), `LATEST_POL` AS (
  SELECT
    `ID`,
    `POLICY_NUMBER`,
    `DERIVED_APPLICATION_ID`,
    `CREATION_DATE`,
    `LAST_UPDATED_DATE`
  FROM (
    SELECT
      `ID` AS `ID`,
      `POLICY_NUMBER` AS `POLICY_NUMBER`,
      `DERIVED_APPLICATION_ID` AS `DERIVED_APPLICATION_ID`,
      `CREATION_DATE` AS `CREATION_DATE`,
      `LAST_UPDATED_DATE` AS `LAST_UPDATED_DATE`,
      ROW_NUMBER() OVER (
        PARTITION BY `DERIVED_APPLICATION_ID`
        ORDER BY `DERIVED_APPLICATION_ID` NULLS LAST, `VERSION` DESC NULLS FIRST
      ) AS _row_number
    FROM `POL_BASE`
  ) AS _t
  WHERE
    _row_number = 1
), `ENP_LATEST` AS (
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
        PARTITION BY `POEN_ID`, `ENPR_ID`
        ORDER BY `POEN_ID` NULLS LAST, `ENPR_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV
    WHERE
      is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
), `BASE` AS (
  SELECT
    CAST(P.`POLICY_NUMBER` AS STRING) AS policy_number,
    CAST(P.`DERIVED_APPLICATION_ID` AS STRING) AS application_id,
    P.`CREATION_DATE` AS create_datetime_src,
    P.`LAST_UPDATED_DATE` AS upd_datetime_src,
    PP.`DESCR` AS product_key,
    ENP.`ID` AS poep_id
  FROM `LATEST_POL` AS P
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
    ON PE.`POLI_ID` = P.`ID` AND PE.is_deleted = 'N'
  JOIN `ENP_LATEST` AS ENP
    ON ENP.`POEN_ID` = PE.`ID`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLL_PRODUCT_DETAILS_BV AS EPD
    ON EPD.`ENPR_ID` = ENP.`ENPR_ID` AND EPD.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.PAS_PRODUCTS_BV AS PP
    ON PP.`ID` = EPD.`PROD_ID` AND PP.is_deleted = 'N'
), `LIMIT_CODES` AS (
  SELECT
    PA.`ID`,
    PA.`TYPE`,
    BM.final_benefit_name
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_ALIASES_BV AS PA
  JOIN `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ohi_benefit_master AS BM
    ON BM.limit_code = PA.`CODE` AND BM.active = 1
  WHERE
    PA.is_deleted = 'N'
), `PV_LATEST` AS (
  SELECT
    `POEP_ID`,
    benefit_name,
    benefit_limit
  FROM (
    SELECT
      PV.`POEP_ID` AS `POEP_ID`,
      LC.final_benefit_name AS benefit_name,
      CAST(CASE
        WHEN LC.`TYPE` = 'A'
        THEN PV.`AMOUNT`
        WHEN LC.`TYPE` = 'N'
        THEN PV.`NUMBER_OF_UNITS`
        WHEN LC.`TYPE` = 'P'
        THEN PV.`PERCENTAGE`
        ELSE PV.`NUMBER_OF_UNITS`
      END AS STRING) AS benefit_limit,
      ROW_NUMBER() OVER (
        PARTITION BY PV.`POEP_ID`, PV.`PARA_ID`
        ORDER BY PV.`POEP_ID` NULLS LAST, PV.`PARA_ID` NULLS LAST, PV.`START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS PV
    JOIN `LIMIT_CODES` AS LC
      ON LC.`ID` = PV.`PARA_ID`
    WHERE
      PV.is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
), `OPTED_CODES` AS (
  SELECT
    PA.`ID`,
    BM.final_benefit_name
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ADD_ONS_BV AS PA
  JOIN `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ohi_benefit_master AS BM
    ON BM.opted_code = PA.`CODE` AND BM.active = 1
  WHERE
    PA.is_deleted = 'N'
), `PAO_LATEST` AS (
  SELECT
    `POEP_ID`,
    benefit_name
  FROM (
    SELECT
      PAO.`POEP_ID` AS `POEP_ID`,
      OC.final_benefit_name AS benefit_name,
      ROW_NUMBER() OVER (
        PARTITION BY PAO.`POEP_ID`, PAO.`ADDO_ID`
        ORDER BY PAO.`POEP_ID` NULLS LAST, PAO.`ADDO_ID` NULLS LAST, PAO.`START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ADD_ONS_BV AS PAO
    JOIN `OPTED_CODES` AS OC
      ON OC.`ID` = PAO.`ADDO_ID`
    WHERE
      PAO.is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
)
SELECT
  product_key,
  policy_number,
  application_id,
  benefit_name,
  MAX(benefit_limit) AS benefit_limit,
  MAX(benefit_opted_flag) AS benefit_opted_flag,
  MAX(create_datetime_src) AS create_datetime_src,
  MAX(upd_datetime_src) AS upd_datetime_src
FROM (
  SELECT
    B.policy_number,
    B.application_id,
    PV.benefit_name,
    B.product_key,
    PV.benefit_limit,
    NULL AS benefit_opted_flag,
    B.create_datetime_src,
    B.upd_datetime_src
  FROM `BASE` AS B
  JOIN `PV_LATEST` AS PV
    ON PV.`POEP_ID` = B.poep_id
  UNION ALL
  SELECT
    B.policy_number,
    B.application_id,
    PAO.benefit_name,
    B.product_key,
    NULL AS benefit_limit,
    'Y' AS benefit_opted_flag,
    B.create_datetime_src,
    B.upd_datetime_src
  FROM `BASE` AS B
  JOIN `PAO_LATEST` AS PAO
    ON PAO.`POEP_ID` = B.poep_id
) AS t
GROUP BY
  product_key,
  policy_number,
  application_id,
  benefit_name
"""), ['product_key', 'policy_number', 'application_id', 'benefit_name', 'benefit_limit', 'benefit_opted_flag', 'create_datetime_src', 'upd_datetime_src'])
    df_row1 = talend_schema(df_row1, [('product_key', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('benefit_name', 'String'), ('benefit_limit', 'String'), ('benefit_opted_flag', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    F.col("row1.product_key").alias('product_key'),
    F.col("row1.policy_number").alias('policy_number'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.benefit_name").alias('benefit_name'),
    F.col("row1.benefit_limit").alias('benefit_limit'),
    F.col("row1.benefit_opted_flag").alias('benefit_opted_flag'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.lit('N/A').alias('benefit_code'),
    F.lit('N/A').alias('benefit_service_provider'),
    F.lit('Login').alias('processarea'),
    F.lit('OHI').alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    concat_java(concat_java(F.col("row1.application_id"), F.lit('-')), F.lit('Login')).alias('policy_application_key')
)
    # --- tPostgresqlOutput tDBOutput_2 (policy_benefit_limit)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("product_key").alias("product_key"), F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("benefit_name").alias("benefit_name"), F.col("benefit_limit").alias("benefit_limit"), F.col("benefit_opted_flag").alias("benefit_opted_flag"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("benefit_code").alias("benefit_code"), F.col("benefit_service_provider").alias("benefit_service_provider"), F.col("processarea").alias("processarea"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("policy_application_key").alias("policy_application_key")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (POL_PARAMETER_VALUES_BV)
    df_row2 = by_position(read_sql(f"""
WITH `POL_BASE` AS (
  SELECT
    P.`ID`,
    P.`APPLICATION_ID`,
    P.`POLICY_NUMBER`,
    P.`VERSION`,
    P.`CREATION_DATE`,
    P.`LAST_UPDATED_DATE`,
    CASE
      WHEN CAST(COALESCE(NULLIF(TRIM(P.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
      THEN CAST(P.`APPLICATION_ID` AS STRING) || '_' || CAST(P.`RENEWAL_VERSION` AS STRING)
      ELSE CAST(P.`APPLICATION_ID` AS STRING)
    END AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
  JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_benefit_limit_login_incremental_id AS II
    ON II.application_id = CAST(P.`APPLICATION_ID` AS STRING)
  WHERE
    P.is_deleted = 'N' AND P.`APPLICATION_ID` IS NOT NULL
), `LATEST_POL` AS (
  SELECT
    `ID`,
    `POLICY_NUMBER`,
    `DERIVED_APPLICATION_ID`,
    `CREATION_DATE`,
    `LAST_UPDATED_DATE`
  FROM (
    SELECT
      `ID` AS `ID`,
      `POLICY_NUMBER` AS `POLICY_NUMBER`,
      `DERIVED_APPLICATION_ID` AS `DERIVED_APPLICATION_ID`,
      `CREATION_DATE` AS `CREATION_DATE`,
      `LAST_UPDATED_DATE` AS `LAST_UPDATED_DATE`,
      ROW_NUMBER() OVER (
        PARTITION BY `DERIVED_APPLICATION_ID`
        ORDER BY `DERIVED_APPLICATION_ID` NULLS LAST, `VERSION` DESC NULLS FIRST
      ) AS _row_number
    FROM `POL_BASE`
  ) AS _t
  WHERE
    _row_number = 1
), `LIMIT_CODES` AS (
  SELECT
    PA.`ID`,
    PA.`TYPE`,
    BM.final_benefit_name
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_ALIASES_BV AS PA
  JOIN `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ohi_benefit_master AS BM
    ON BM.limit_code = PA.`CODE` AND BM.active = 1
  WHERE
    PA.is_deleted = 'N'
), `OPTED_CODES` AS (
  SELECT
    PA.`ID`,
    BM.final_benefit_name
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ADD_ONS_BV AS PA
  JOIN `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ohi_benefit_master AS BM
    ON BM.opted_code = PA.`CODE` AND BM.active = 1
  WHERE
    PA.is_deleted = 'N'
), `BASE` AS (
  SELECT
    CAST(P.`POLICY_NUMBER` AS STRING) AS policy_number,
    CAST(P.`DERIVED_APPLICATION_ID` AS STRING) AS application_id,
    P.`CREATION_DATE` AS create_datetime_src,
    P.`LAST_UPDATED_DATE` AS upd_datetime_src,
    PP.`DESCR` AS product_key,
    ENP.`ID` AS poep_id
  FROM `LATEST_POL` AS P
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
    ON PE.`POLI_ID` = P.`ID` AND PE.is_deleted = 'N'
  JOIN (
    SELECT
      `ID`,
      `ENPR_ID`,
      __lat_k0
    FROM (
      SELECT
        e2.`ID`,
        e2.`ENPR_ID`,
        e2.`POEN_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY e2.`POEN_ID`, e2.`ENPR_ID`
          ORDER BY e2.`ENPR_ID` NULLS LAST, e2.`START_DATE` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS e2
      WHERE
        e2.is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS ENP
    ON ENP.__lat_k0 = PE.`ID`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLL_PRODUCT_DETAILS_BV AS EPD
    ON EPD.`ENPR_ID` = ENP.`ENPR_ID` AND EPD.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.PAS_PRODUCTS_BV AS PP
    ON PP.`ID` = EPD.`PROD_ID` AND PP.is_deleted = 'N'
)
SELECT
  product_key,
  policy_number,
  application_id,
  benefit_name,
  MAX(benefit_limit) AS benefit_limit,
  MAX(benefit_opted_flag) AS benefit_opted_flag,
  MAX(create_datetime_src) AS create_datetime_src,
  MAX(upd_datetime_src) AS upd_datetime_src
FROM (
  SELECT
    B.policy_number,
    B.application_id,
    PV.benefit_name,
    B.product_key,
    PV.benefit_limit,
    NULL AS benefit_opted_flag,
    B.create_datetime_src,
    B.upd_datetime_src
  FROM `BASE` AS B
  JOIN (
    SELECT
      benefit_name,
      benefit_limit,
      __lat_k0
    FROM (
      SELECT
        LC.final_benefit_name AS benefit_name,
        CAST(CASE
          WHEN LC.`TYPE` = 'A'
          THEN pv2.`AMOUNT`
          WHEN LC.`TYPE` = 'N'
          THEN pv2.`NUMBER_OF_UNITS`
          WHEN LC.`TYPE` = 'P'
          THEN pv2.`PERCENTAGE`
          ELSE pv2.`NUMBER_OF_UNITS`
        END AS STRING) AS benefit_limit,
        pv2.`POEP_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY pv2.`POEP_ID`, pv2.`PARA_ID`
          ORDER BY pv2.`PARA_ID` NULLS LAST, pv2.`START_DATE` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS pv2
      JOIN `LIMIT_CODES` AS LC
        ON LC.`ID` = pv2.`PARA_ID`
      WHERE
        pv2.is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS PV
    ON PV.__lat_k0 = B.poep_id
  UNION ALL
  SELECT
    B.policy_number,
    B.application_id,
    PAO.benefit_name,
    B.product_key,
    NULL AS benefit_limit,
    'Y' AS benefit_opted_flag,
    B.create_datetime_src,
    B.upd_datetime_src
  FROM `BASE` AS B
  JOIN (
    SELECT
      benefit_name,
      __lat_k0
    FROM (
      SELECT
        OC.final_benefit_name AS benefit_name,
        pao2.`POEP_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY pao2.`POEP_ID`, pao2.`ADDO_ID`
          ORDER BY pao2.`ADDO_ID` NULLS LAST, pao2.`START_DATE` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ADD_ONS_BV AS pao2
      JOIN `OPTED_CODES` AS OC
        ON OC.`ID` = pao2.`ADDO_ID`
      WHERE
        pao2.is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS PAO
    ON PAO.__lat_k0 = B.poep_id
) AS t
GROUP BY
  product_key,
  policy_number,
  application_id,
  benefit_name
"""), ['product_key', 'policy_number', 'application_id', 'benefit_name', 'benefit_limit', 'benefit_opted_flag', 'create_datetime_src', 'upd_datetime_src'])
    df_row2 = talend_schema(df_row2, [('product_key', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('benefit_name', 'String'), ('benefit_limit', 'String'), ('benefit_opted_flag', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date')])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out11 = _m.select(
    F.col("row2.product_key").alias('product_key'),
    F.when(ISNULL(F.col("row2.policy_number")), F.lit('N/A')).otherwise(F.col("row2.policy_number")).alias('policy_number'),
    F.col("row2.application_id").alias('application_id'),
    F.col("row2.benefit_name").alias('benefit_name'),
    F.col("row2.benefit_limit").alias('benefit_limit'),
    F.col("row2.benefit_opted_flag").alias('benefit_opted_flag'),
    F.col("row2.create_datetime_src").alias('create_datetime_src'),
    F.col("row2.upd_datetime_src").alias('upd_datetime_src'),
    F.lit('N/A').alias('benefit_code'),
    F.lit('N/A').alias('benefit_service_provider'),
    F.lit('Login').alias('processarea'),
    F.lit('OHI').alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    concat_java(concat_java(F.col("row2.application_id"), F.lit('-')), F.lit('Login')).alias('policy_application_key')
)
    # --- tPostgresqlOutput tDBOutput_8 (policy_benefit_limit)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out11.select(F.col("product_key").alias("product_key"), F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("benefit_name").alias("benefit_name"), F.col("benefit_limit").alias("benefit_limit"), F.col("benefit_opted_flag").alias("benefit_opted_flag"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("benefit_code").alias("benefit_code"), F.col("benefit_service_provider").alias("benefit_service_provider"), F.col("processarea").alias("processarea"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("policy_application_key").alias("policy_application_key")), _t, 'INSERT_OR_UPDATE', keys=['benefit_name', 'policy_application_key'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1
    # @@STUB:S96e4b2f702@@ sql: expected one statement, got 3
    raise NotImplementedError("S96e4b2f702: tPostgresqlRow tDBRow_1, see todo.json")
    sj_tDBInput_4()  # COMPONENT_OK tDBRow_1 -> tDBInput_4

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (policy_benefit_limit)
    df_row7 = by_position(read_sql(f"""
SELECT
  application_id,
  benefit_name
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_benefit_limit
WHERE
  source_application = 'OHI' AND deletion_status = 'N' AND processarea = 'Login'
"""), ['application_id', 'benefit_name'])
    df_row7 = talend_schema(df_row7, [('application_id', 'String'), ('benefit_name', 'String')])
    # --- tPostgresqlInput tDBInput_5 (ohi_policy_benefit_limit_incremental_id)
    df_row8 = by_position(read_sql(f"""
SELECT
  application_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_benefit_limit_login_incremental_id
"""), ['application_id'])
    df_row8 = talend_schema(df_row8, [('application_id', 'String')])
    # --- tPostgresqlInput tDBInput_6 (POL_PARAMETER_VALUES_BV)
    df_row11 = by_position(read_sql(f"""
WITH `POL_BASE` AS (
  SELECT
    P.`ID`,
    P.`APPLICATION_ID`,
    P.`POLICY_NUMBER`,
    P.`VERSION`,
    P.`CREATION_DATE`,
    P.`LAST_UPDATED_DATE`,
    CASE
      WHEN CAST(COALESCE(NULLIF(TRIM(P.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
      THEN CAST(P.`APPLICATION_ID` AS STRING) || '_' || CAST(P.`RENEWAL_VERSION` AS STRING)
      ELSE CAST(P.`APPLICATION_ID` AS STRING)
    END AS `DERIVED_APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
  JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_benefit_limit_login_incremental_id AS II
    ON II.application_id = CAST(P.`APPLICATION_ID` AS STRING)
  WHERE
    P.is_deleted = 'N' AND P.`APPLICATION_ID` IS NOT NULL
), `LATEST_POL` AS (
  SELECT
    `ID`,
    `POLICY_NUMBER`,
    `DERIVED_APPLICATION_ID`,
    `CREATION_DATE`,
    `LAST_UPDATED_DATE`
  FROM (
    SELECT
      `ID` AS `ID`,
      `POLICY_NUMBER` AS `POLICY_NUMBER`,
      `DERIVED_APPLICATION_ID` AS `DERIVED_APPLICATION_ID`,
      `CREATION_DATE` AS `CREATION_DATE`,
      `LAST_UPDATED_DATE` AS `LAST_UPDATED_DATE`,
      ROW_NUMBER() OVER (
        PARTITION BY `DERIVED_APPLICATION_ID`
        ORDER BY `DERIVED_APPLICATION_ID` NULLS LAST, `VERSION` DESC NULLS FIRST
      ) AS _row_number
    FROM `POL_BASE`
  ) AS _t
  WHERE
    _row_number = 1
), `LIMIT_CODES` AS (
  SELECT
    PA.`ID`,
    PA.`TYPE`,
    BM.final_benefit_name
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_ALIASES_BV AS PA
  JOIN `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ohi_benefit_master AS BM
    ON BM.limit_code = PA.`CODE` AND BM.active = 1
  WHERE
    PA.is_deleted = 'N'
), `OPTED_CODES` AS (
  SELECT
    PA.`ID`,
    BM.final_benefit_name
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ADD_ONS_BV AS PA
  JOIN `nivabupa_{env}_staging_catalog`.nivabupa_file_staging_staged.ohi_benefit_master AS BM
    ON BM.opted_code = PA.`CODE` AND BM.active = 1
  WHERE
    PA.is_deleted = 'N'
), `BASE` AS (
  SELECT
    CAST(P.`DERIVED_APPLICATION_ID` AS STRING) AS application_id,
    ENP.`ID` AS poep_id
  FROM `LATEST_POL` AS P
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
    ON PE.`POLI_ID` = P.`ID` AND PE.is_deleted = 'N'
  JOIN (
    SELECT
      `ID`,
      `ENPR_ID`,
      __lat_k0
    FROM (
      SELECT
        e2.`ID`,
        e2.`ENPR_ID`,
        e2.`POEN_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY e2.`POEN_ID`, e2.`ENPR_ID`
          ORDER BY e2.`ENPR_ID` NULLS LAST, e2.`START_DATE` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS e2
      WHERE
        e2.is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS ENP
    ON ENP.__lat_k0 = PE.`ID`
)
SELECT DISTINCT
  application_id,
  benefit_name
FROM (
  SELECT
    B.application_id,
    LC.final_benefit_name AS benefit_name
  FROM `BASE` AS B
  JOIN (
    SELECT
      `PARA_ID`,
      __lat_k0
    FROM (
      SELECT
        pv2.`PARA_ID`,
        pv2.`POEP_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY pv2.`POEP_ID`, pv2.`PARA_ID`
          ORDER BY pv2.`PARA_ID` NULLS LAST, pv2.`START_DATE` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS pv2
      WHERE
        pv2.is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS PV
    ON PV.__lat_k0 = B.poep_id
  JOIN `LIMIT_CODES` AS LC
    ON LC.`ID` = PV.`PARA_ID`
  UNION
  SELECT
    B.application_id,
    OC.final_benefit_name AS benefit_name
  FROM `BASE` AS B
  JOIN (
    SELECT
      `ADDO_ID`,
      __lat_k0
    FROM (
      SELECT
        pao2.`ADDO_ID`,
        pao2.`POEP_ID` AS __lat_k0,
        ROW_NUMBER() OVER (
          PARTITION BY pao2.`POEP_ID`, pao2.`ADDO_ID`
          ORDER BY pao2.`ADDO_ID` NULLS LAST, pao2.`START_DATE` DESC NULLS FIRST
        ) AS __lat_rn
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ADD_ONS_BV AS pao2
      WHERE
        pao2.is_deleted = 'N'
    ) AS __lat
    WHERE
      __lat_rn <= 1
  ) AS PAO
    ON PAO.__lat_k0 = B.poep_id
  JOIN `OPTED_CODES` AS OC
    ON OC.`ID` = PAO.`ADDO_ID`
) AS T
ORDER BY
  application_id NULLS LAST,
  benefit_name NULLS LAST
"""), ['application_id', 'benefit_name'])
    df_row11 = talend_schema(df_row11, [('application_id', 'String'), ('benefit_name', 'String')])
    # --- tMap tMap_4
    _m = df_row7.alias('row7')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row7.application_id")).eqNullSafe(F.col("row8.application_id")), 'inner')
    df_out2 = _m.select(
    F.col("row7.application_id").alias('application_id'),
    F.col("row7.benefit_name").alias('benefit_name'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tMap tMap_5
    _m = df_out2.alias('out2')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['application_id', 'benefit_name'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out2.application_id")).eqNullSafe(F.col("row11.application_id")) & (F.col("out2.benefit_name")).eqNullSafe(F.col("row11.benefit_name")), 'left')
    df_out3 = _m.filter(F.col("row11.application_id").isNull()).select(
    F.col("out2.application_id").alias('application_id'),
    F.col("out2.benefit_name").alias('benefit_name'),
    F.col("out2.deletion_status").alias('deletion_status'),
    F.col("out2.last_updated_date_and_time").alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_10 (policy_benefit_limit)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out3.select(F.col("application_id").alias("application_id"), F.col("benefit_name").alias("benefit_name"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['application_id', 'benefit_name'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    sj_tDBInput_2()  # SUBJOB_OK tDBInput_3 -> tDBInput_2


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
