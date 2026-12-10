# Databricks notebook source
# Translated from Talend job policy_master_ohi 3.5 (OHI JOBS/policy_master_ohi/process/policy_master_ohi_3.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_master_ohi'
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
 'target_table_name': 'policy_master',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_policy_master_ohi.csv"',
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
    # --- tPostgresqlInput tDBInput_10 (channel_master)
    df_row15 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row15 = talend_schema(df_row15, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_11 (SUM_INSURED)
    df_row16 = by_position(read_sql(f"""
WITH `POL_VERSION` AS (
  SELECT
    `ID`,
    `POLICY_NUMBER`
  FROM (
    SELECT
      `ID` AS `ID`,
      `POLICY_NUMBER` AS `POLICY_NUMBER`,
      ROW_NUMBER() OVER (
        PARTITION BY `POLICY_NUMBER`
        ORDER BY `POLICY_NUMBER` NULLS LAST, `VERSION` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N' AND `STATUS` = 'APPROVED' AND `POLICY_NUMBER` IS NOT NULL
  ) AS _t
  WHERE
    _row_number = 1
), `ENR` AS (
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
), `POEP` AS (
  SELECT
    `ID`,
    `POEN_ID`
  FROM (
    SELECT
      `ID` AS `ID`,
      `POEN_ID` AS `POEN_ID`,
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
), `PARAM` AS (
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
)
SELECT
  CAST(pol.`POLICY_NUMBER` AS STRING) AS policy_number,
  prm.`AMOUNT` AS `SUM_INSURED`
FROM `POL_VERSION` AS pol
LEFT JOIN `ENR` AS b
  ON b.`POLI_ID` = pol.`ID`
LEFT JOIN `POEP` AS c
  ON c.`POEN_ID` = b.`ID`
LEFT JOIN `PARAM` AS prm
  ON prm.`POEP_ID` = c.`ID`
"""), ['policy_number', 'SUM_INSURED'])
    df_row16 = talend_schema(df_row16, [('policy_number', 'String'), ('SUM_INSURED', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_12 (eldest_member_age)
    df_row17 = by_position(read_sql(f"""
SELECT
  `PE`.`POLI_ID`,
  MAX(CAST(`PE`.`AGE` AS DECIMAL)) AS eldest_member_age
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
  ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
GROUP BY
  `PE`.`POLI_ID`
"""), ['POLI_ID', 'eldest_member_age'])
    df_row17 = talend_schema(df_row17, [('POLI_ID', 'BigDecimal'), ('eldest_member_age', 'Integer')])
    # --- tPostgresqlInput tDBInput_13 (employee_master)
    df_row18 = by_position(read_sql(f"""
SELECT
  employee_code,
  emp_branch_code,
  i_branch_name,
  logical_unit_code
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'emp_branch_code', 'i_branch_name', 'logical_unit_code'])
    df_row18 = talend_schema(df_row18, [('employee_code', 'String'), ('emp_branch_code', 'String'), ('i_branch_name', 'String'), ('logical_unit_code', 'String')])
    # --- tPostgresqlInput tDBInput_14 (ENROLLMENT_PRODUCTS)
    df_row19 = by_position(read_sql(f"""
SELECT DISTINCT
  a.`POLI_ID`,
  ep.`UIN` AS uin,
  ep.`PRODUCT_ID` AS product_code
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
LEFT JOIN (
  SELECT
    *
  FROM (
    SELECT
      b.*,
      ROW_NUMBER() OVER (PARTITION BY b.`POEN_ID` ORDER BY b.`START_DATE` DESC NULLS FIRST) AS `POEP_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS b
    WHERE
      b.is_deleted = 'N'
  ) AS `bb`
  WHERE
    `POEP_RN` = 1
) AS b
  ON b.`POEN_ID` = a.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS ep
  ON ep.`ID` = b.`ENPR_ID` AND ep.is_deleted = 'N'
WHERE
  a.is_deleted = 'N'
"""), ['POLI_ID', 'uin', 'product_code'])
    df_row19 = talend_schema(df_row19, [('POLI_ID', 'BigDecimal'), ('uin', 'String'), ('product_code', 'String')])
    # --- tPostgresqlInput tDBInput_2 (COVERAGETYPE_BV)
    df_row2 = by_position(read_sql(f"""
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
    df_row2 = talend_schema(df_row2, [('BASE_TABLE_ID', 'BigDecimal'), ('COVERAGE_TYPE_DESCR', 'String')])
    # --- tPostgresqlInput tDBInput_3 (CONTR_PERIODS_BV)
    df_row7 = by_position(read_sql(f"""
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
"""), ['POLI_ID', 'START_DATE', 'END_DATE'])
    df_row7 = talend_schema(df_row7, [('POLI_ID', 'BigDecimal'), ('START_DATE', 'Date'), ('END_DATE', 'Date')])
    # --- tPostgresqlInput tDBInput_30 (policy_premium)
    df_row35 = by_position(read_sql(f"""
SELECT
  policy_no,
  MIN(transaction_date) AS policy_issuance_date,
  SUM(net_premium) AS net_premium,
  SUM(gross_premium) AS gross_premium
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_premium
WHERE
  source_application = 'OHI'
GROUP BY
  policy_no
"""), ['policy_no', 'policy_issuance_date', 'net_premium', 'gross_premium'])
    df_row35 = talend_schema(df_row35, [('policy_no', 'String'), ('policy_issuance_date', 'Date'), ('net_premium', 'BigDecimal'), ('gross_premium', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_32
    df_row37 = by_position(read_sql(f"""
WITH `AGENT` AS (
  SELECT
    `BASE_TABLE_ID`,
    `AGENT_CODE`
  FROM (
    SELECT
      `BASE_TABLE_ID`,
      `AGENT_CODE`,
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
), `VERSIONED` /* AND a.\"CODE\" = '65728623' */ AS (
  SELECT
    a.`ID`,
    a.`CODE`,
    ROW_NUMBER() OVER (
      PARTITION BY a.`CODE`
      ORDER BY CASE
        WHEN a.`IND_LAST_APPROVED_VERSION` = 'Y'
        THEN 1
        WHEN a.`VERSION` = 1
        THEN 2
        ELSE 3
      END NULLS LAST
    ) AS `RN`,
    b.`AGENT_CODE`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS a
  LEFT JOIN `AGENT` AS b
    ON a.`ID` = b.`BASE_TABLE_ID`
  WHERE
    a.is_deleted = 'N'
), `LATEST` AS (
  SELECT
    `CODE`,
    `AGENT_CODE` AS `LATEST_AGENT`
  FROM `VERSIONED`
  WHERE
    `RN` = 1
), `PREVIOUS` AS (
  SELECT
    `CODE`,
    `AGENT_CODE` AS `PREVIOUS_AGENT`
  FROM `VERSIONED`
  WHERE
    `RN` = 2
)
SELECT
  CAST(l.`CODE` AS STRING),
  l.`LATEST_AGENT`,
  COALESCE(p.`PREVIOUS_AGENT`, l.`LATEST_AGENT`) AS `PREVIOUS_AGENT`,
  CASE
    WHEN p.`PREVIOUS_AGENT` IS NULL
    THEN 'N'
    WHEN l.`LATEST_AGENT` = p.`PREVIOUS_AGENT`
    THEN 'N'
    ELSE 'Y'
  END AS agent_transfer
FROM `LATEST` AS l
LEFT JOIN `PREVIOUS` AS p
  ON l.`CODE` = p.`CODE`
"""), ['CODE', 'LATEST_AGENT', 'PREVIOUS_AGENT', 'agent_transfer'])
    df_row37 = talend_schema(df_row37, [('CODE', 'String'), ('LATEST_AGENT', 'String'), ('PREVIOUS_AGENT', 'String'), ('agent_transfer', 'String')])
    # --- tPostgresqlInput tDBInput_4 (POL_POLICIES_BV)
    df_row1 = by_position(read_sql(f"""
WITH `POL_APPROVED` AS (
  SELECT
    *
  FROM (
    SELECT
      *,
      CASE
        WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
        THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
        ELSE CAST(`APPLICATION_ID` AS STRING)
      END AS `DERIVED_APPLICATION_ID`,
      ROW_NUMBER() OVER (PARTITION BY `POLICY_NUMBER` ORDER BY `VERSION` DESC NULLS FIRST) AS `ANCHOR_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N' AND `STATUS` = 'APPROVED' AND `POLICY_NUMBER` IS NOT NULL
  ) AS `ranked`
  WHERE
    `ANCHOR_RN` = 1
), `POLICY_CHAIN` AS (
  SELECT
    CAST(`APPLICATION_ID` AS STRING) AS `CHAIN_APPLICATION_ID`,
    CAST(`POLICY_NUMBER` AS STRING) AS `CHAIN_POLICY_NUMBER`,
    LAG(CAST(`POLICY_NUMBER` AS STRING)) OVER (PARTITION BY `APPLICATION_ID` ORDER BY `POLICY_NUMBER` NULLS LAST) AS `PREVIOUS_POLICY_NO`,
    LEAD(CAST(`POLICY_NUMBER` AS STRING)) OVER (PARTITION BY `APPLICATION_ID` ORDER BY `POLICY_NUMBER` NULLS LAST) AS `RENEWED_POLICY_NO`
  FROM (
    SELECT DISTINCT
      `APPLICATION_ID`,
      `POLICY_NUMBER`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N' AND `POLICY_NUMBER` IS NOT NULL
  ) AS `chain_base`
), `CUSTOMER` AS (
  SELECT
    *
  FROM (
    SELECT
      CAST(a.`APPLICATION_ID` AS STRING) AS `CUST_APPLICATION_ID`,
      CAST(a.`CODE` AS STRING) AS `CUST_CODE`,
      CAST(c.`CODE` AS STRING) AS customer_id,
      CAST(a.`POLICY_NUMBER` AS STRING) AS `CUST_POLICY_NUMBER`,
      ROW_NUMBER() OVER (
        PARTITION BY a.`CODE`
        ORDER BY CASE
          WHEN a.`IND_LAST_APPROVED_VERSION` = 'Y'
          THEN 1
          WHEN a.`VERSION` = 1
          THEN 2
          ELSE 3
        END NULLS LAST
      ) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS a
    LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS b
      ON a.`ID` = b.`POLI_ID` AND b.is_deleted = 'N'
    LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS c
      ON b.`RELA_ID_PERS` = c.`ID` AND c.is_deleted = 'N'
    WHERE
      a.is_deleted = 'N'
      AND NOT CAST(a.`APPLICATION_ID` AS STRING) IN ('99999999999999', '81101598135')
      AND a.`POLICY_NUMBER` IS NOT NULL
  ) AS `cust`
  WHERE
    `cust`.`RN` = 1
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
), `REINSTATED` AS (
  SELECT
    `CODE`,
    `CREATION_DATE` AS reinstated_date
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
    AND `POLICY_TRANSACTION_TYPE` = 'REINSTATEMENT'
    AND `IND_LAST_APPROVED_VERSION` = 'Y'
), `POLEVENTHISTORY_DEDUP` AS (
  SELECT
    `BASE_TABLE_ID`,
    `TIMESTAMP`,
    ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `TIMESTAMP` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV
  WHERE
    `EVENT_CODES` = 'CORR-POL-DOC-GEN'
)
SELECT
  a.`ID`,
  a.`CODE`,
  CAST(a.`CODE` AS STRING) AS cont_no,
  CAST(a.`POLICY_NUMBER` AS STRING) AS policy_number,
  a.`DERIVED_APPLICATION_ID` AS application_id,
  CAST(a.`APPLICATION_ID` AS STRING) AS application_no,
  CU.customer_id AS customer_id,
  CH.`PREVIOUS_POLICY_NO` AS previous_policy_no,
  CH.`RENEWED_POLICY_NO` AS renewed__policy_no,
  CASE UPPER(a.`POLICY_SUB_STATUS`)
    WHEN 'ACTIVE'
    THEN 'Active'
    WHEN 'CANCELLED'
    THEN 'Cancelled'
    WHEN 'INACTIVE'
    THEN 'Inactive'
    ELSE INITCAP(a.`POLICY_SUB_STATUS`)
  END AS policy_status,
  CASE
    WHEN a.`POLICY_TERM` IS NULL
    THEN NULL
    ELSE CAST(SPLIT_PART(a.`POLICY_TERM`, '-', 1) AS INT) * 12
  END AS policy_tenure,
  b.`POLICY_SETTLEMENT_DATE` AS policy_issuance_date,
  CASE
    WHEN a.`PORTABILITY_OPTED_DESCR` = 'Yes'
    THEN CAST(1 AS BOOLEAN)
    ELSE CAST(0 AS BOOLEAN)
  END AS port_flag,
  a.`POLICY_FREQUENCY_DESCR` AS payment_frequency,
  c.`REASON_FOR_CANCELLATION` AS policy_termination_reason,
  c.`CANC_EFFECTIVE_DATE` AS policy_cancellation_effective_date,
  COALESCE(a.`CHILD_COVERED`, 0) + CAST(COALESCE(a.`ADULTS_COVERED`, 0) AS INT) AS policy_nol,
  CASE
    WHEN a.`POLICY_TERM` IS NULL
    THEN NULL
    ELSE CAST(SPLIT_PART(a.`POLICY_TERM`, '-', 1) AS INT)
  END AS bill_cycle,
  c.`DATE_OF_REQUEST` AS policy_cancellation_date,
  a.`CHANNEL_DESCR`,
  CAST(RIGHT(CAST(a.`POLICY_NUMBER` AS STRING), 2) AS INT) AS seq_no,
  a.`CREATION_DATE` AS create_datetime_src,
  a.`LAST_UPDATED_DATE` AS upd_datetime_src,
  a.`BRANCH` AS bupa_branch_code,
  a.`BRANCH_DESCR` AS branch_location,
  L.`TIMESTAMP` AS email_start_dat,
  CASE
    WHEN a.`POLICY_FREQUENCY_DESCR` IS NULL
    THEN NULL
    WHEN UPPER(a.`POLICY_FREQUENCY_DESCR`) LIKE 'H%'
    THEN 'Y'
    WHEN UPPER(a.`POLICY_FREQUENCY_DESCR`) LIKE 'M%'
    THEN 'Y'
    WHEN UPPER(a.`POLICY_FREQUENCY_DESCR`) LIKE 'Q%'
    THEN 'Y'
    ELSE 'N'
  END AS emi_flag,
  r.reinstated_date AS reinstated_date,
  a.etl_update_date,
  CASE
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '9103%'
    THEN sb.`SegmentVertical`
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '9106%'
    THEN HCCL.`Channel`
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '7610%'
    THEN HCCL.`SubChannel`
    ELSE NULL
  END AS sourcing_segment_name,
  CASE
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '9103%'
    THEN sb.`Channel`
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '9106%'
    THEN HCCL.`SubChannel`
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '7610%'
    THEN HCCL.`SubSegment`
    ELSE NULL
  END AS sourcing_sub_segment_name,
  EM.`EMI_PROVIDER_NAME` AS emi_provider_name,
  COALESCE(CAST(a.`RENEWAL_VERSION` AS DECIMAL), 0) AS renewal_version,
  CASE
    WHEN CAST(COALESCE(NULLIF(TRIM(a.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) = 0
    THEN 'NEW'
    WHEN CAST(COALESCE(NULLIF(TRIM(a.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) >= 1
    THEN 'RENEWAL'
  END AS business_type
FROM `POL_APPROVED` AS a
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS K
  ON a.`GID` = K.`POLICY_GID`
LEFT JOIN `POLEVENTHISTORY_DEDUP` AS L
  ON K.`ID` = L.`BASE_TABLE_ID` AND L.`RN` = 1
LEFT JOIN `MAIN_POLICYSETDATE` AS b
  ON a.`ID` = b.`BASE_TABLE_ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV AS c
  ON c.`BASE_TABLE_ID` = a.`ID` AND c.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_EMIRECORD_BV AS EM
  ON EM.`BASE_TABLE_ID` = a.`ID` AND EM.is_deleted = 'N'
LEFT JOIN `REINSTATED` AS r
  ON a.`CODE` = r.`CODE`
LEFT JOIN `CUSTOMER` AS CU
  ON CAST(a.`CODE` AS STRING) = CU.`CUST_CODE`
LEFT JOIN `POLICY_CHAIN` AS CH
  ON CAST(a.`APPLICATION_ID` AS STRING) = CH.`CHAIN_APPLICATION_ID`
  AND CAST(a.`POLICY_NUMBER` AS STRING) = CH.`CHAIN_POLICY_NUMBER`
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy AS BCCP
  ON CAST(a.`APPLICATION_ID` AS STRING) = BCCP.`ApplicationNumber`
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
  ON CAST(a.`APPLICATION_ID` AS STRING) = HCCL.`MaxAppNo` AND HCCL.`RWN` = 1
WHERE
  NOT a.`CODE` IN (
    SELECT
      `CODE`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N'
      AND `IND_LAST_APPROVED_VERSION` = 'Y'
      AND `POLICY_NUMBER` IS NOT NULL
      AND `POLICY_SUB_STATUS` = 'CANCELLED'
      AND `VERSION` = 1
  )
"""), ['ID', 'CODE', 'cont_no', 'policy_number', 'application_id', 'application_no', 'customer_id', 'previous_policy_no', 'renewed__policy_no', 'policy_status', 'policy_tenure', 'policy_issuance_date', 'port_flag', 'payment_frequency', 'policy_termination_reason', 'policy_cancellation_effective_date', 'policy_nol', 'bill_cycle', 'policy_cancellation_date', 'CHANNEL_DESCR', 'seq_no', 'create_datetime_src', 'upd_datetime_src', 'bupa_branch_code', 'branch_location', 'email_start_dat', 'emi_flag', 'reinstated_date', 'etl_update_date', 'sourcing_segment_name', 'sourcing_sub_segment_name', 'emi_provider_name', 'RENEWAL_VERSION', 'business_type'])
    df_row1 = talend_schema(df_row1, [('ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('cont_no', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('customer_id', 'String'), ('previous_policy_no', 'String'), ('renewed__policy_no', 'String'), ('policy_status', 'String'), ('policy_tenure', 'BigDecimal'), ('policy_issuance_date', 'Date'), ('port_flag', 'Boolean'), ('payment_frequency', 'String'), ('policy_termination_reason', 'String'), ('policy_cancellation_effective_date', 'Date'), ('policy_nol', 'Integer'), ('bill_cycle', 'Integer'), ('policy_cancellation_date', 'Date'), ('CHANNEL_DESCR', 'String'), ('seq_no', 'Integer'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('bupa_branch_code', 'String'), ('branch_location', 'String'), ('email_start_dat', 'String'), ('emi_flag', 'String'), ('reinstated_date', 'Date'), ('etl_update_date', 'Date'), ('sourcing_segment_name', 'String'), ('sourcing_sub_segment_name', 'String'), ('emi_provider_name', 'String'), ('RENEWAL_VERSION', 'BigDecimal'), ('business_type', 'String')])
    # --- tPostgresqlInput tDBInput_5 (MAIN_AGENTDETAIL)
    df_row8 = by_position(read_sql(f"""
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
    df_row8 = talend_schema(df_row8, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('AM_RM_CODE', 'String'), ('AM_RM_NAME', 'String'), ('TELESALES_CODE', 'String'), ('TELESALES_NAME', 'String')])
    # --- tPostgresqlInput tDBInput_6 (MAIN_BANCADET)
    df_row11 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `AGENT_CODE`,
  `LG_CODE`,
  `LG_NAME`,
  `SP_CODE`,
  `SP_NAME`,
  `BRANCH_NAME`,
  `BRANCH_CODE`,
  `BANK_CUSTOMER_ID`,
  `AM_RM_CODE`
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
    `AM_RM_CODE`,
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
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'LG_CODE', 'LG_NAME', 'SP_CODE', 'SP_NAME', 'BRANCH_NAME', 'BRANCH_CODE', 'BANK_CUSTOMER_ID', 'AM_RM_CODE'])
    df_row11 = talend_schema(df_row11, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('LG_CODE', 'String'), ('LG_NAME', 'String'), ('SP_CODE', 'String'), ('SP_NAME', 'String'), ('BRANCH_NAME', 'String'), ('BRANCH_CODE', 'String'), ('BANK_CUSTOMER_ID', 'String'), ('AM_RM_CODE', 'String')])
    # --- tPostgresqlInput tDBInput_7 (POLICYHOLDERS_BV)
    df_row12 = by_position(read_sql(f"""
SELECT DISTINCT
  a.`POLI_ID`,
  b.`CODE` AS customer_id,
  (
    b.`FIRST_NAME` || ' ' || b.`NAME`
  ) AS proposer_name
FROM (
  SELECT
    *
  FROM (
    SELECT
      ph.*,
      ROW_NUMBER() OVER (PARTITION BY ph.`POLI_ID` ORDER BY ph.`START_DATE` DESC NULLS FIRST) AS `PH_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS ph
    WHERE
      ph.is_deleted = 'N'
  ) AS `ph_ranked`
  WHERE
    `PH_RN` = 1
) AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS b
  ON a.`RELA_ID_PERS` = b.`ID` AND b.is_deleted = 'N'
WHERE
  a.is_deleted = 'N'
"""), ['POLI_ID', 'customer_id', 'proposer_name'])
    df_row12 = talend_schema(df_row12, [('POLI_ID', 'BigDecimal'), ('customer_id', 'String'), ('proposer_name', 'String')])
    # --- tPostgresqlInput tDBInput_8 (agent_to_channel_temp)
    df_row13 = by_position(read_sql(f"""
SELECT DISTINCT
  UPPER(TRIM(agent_code)) AS agent_code,
  UPPER(TRIM(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
"""), ['agent_code', 'sub_channel_id'])
    df_row13 = talend_schema(df_row13, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_9 (employee_master)
    df_row14 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(employee_code)) AS employee_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'sub_channel_id'])
    df_row14 = talend_schema(df_row14, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    # --- tMap tMap_3
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row2.BASE_TABLE_ID")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row7.POLI_ID")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row8.BASE_TABLE_ID")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row11.BASE_TABLE_ID")), 'left')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row12.POLI_ID")), 'left')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row8.AGENT_CODE")), F.col("row11.AGENT_CODE")).otherwise(F.col("row8.AGENT_CODE"))).eqNullSafe(F.col("row13.agent_code")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row8.AM_RM_CODE")), F.col("row8.TELESALES_CODE")).otherwise(F.col("row8.AM_RM_CODE"))).eqNullSafe(F.col("row14.employee_code")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row17.POLI_ID")), 'left')
    df_out1 = _m.select(
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row1.cont_no").alias('family_id'),
    F.col("row1.policy_number").alias('policy_number'),
    F.col("row1.policy_number").alias('master_policy_number'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_id").alias('application_no'),
    F.col("row1.policy_status").alias('policy_status'),
    F.col("row2.COVERAGE_TYPE_DESCR").alias('si_type'),
    F.col("row7.START_DATE").alias('policy_start_date'),
    F.col("row7.END_DATE").alias('policy_end_date'),
    F.col("row1.policy_tenure").alias('policy_tenure'),
    F.col("row1.port_flag").alias('port_flag'),
    F.col("row1.payment_frequency").alias('payment_frequency'),
    F.col("row1.policy_termination_reason").alias('policy_termination_reason'),
    F.col("row1.policy_cancellation_effective_date").alias('policy_cancellation_effective_date'),
    F.when(ISNULL(F.col("row8.AM_RM_CODE")), F.col("row8.TELESALES_CODE")).otherwise(F.col("row8.AM_RM_CODE")).alias('emp_code'),
    F.when(ISNULL(F.col("row8.AGENT_CODE")), F.col("row11.AGENT_CODE")).otherwise(F.col("row8.AGENT_CODE")).alias('agent_code'),
    F.when(ISNULL(F.col("row8.AGENT_CODE")), F.col("row11.AGENT_CODE")).otherwise(F.col("row8.AGENT_CODE")).alias('service_agent_code'),
    F.when(ISNULL(F.col("row8.AM_RM_CODE")), F.col("row8.TELESALES_CODE")).otherwise(F.col("row8.AM_RM_CODE")).alias('partner_fls'),
    F.col("row11.BRANCH_CODE").alias('e_branch_code'),
    F.col("row11.SP_CODE").alias('sp_code'),
    F.col("row1.policy_nol").alias('policy_nol'),
    F.col("row12.proposer_name").alias('proposer_name'),
    F.col("row1.bill_cycle").alias('bill_cycle'),
    F.col("row7.START_DATE").alias('policy_inception_date'),
    F.col("row1.policy_cancellation_date").alias('policy_cancellation_date'),
    F.when(ISNULL(F.col("row13.sub_channel_id")), F.col("row14.sub_channel_id")).otherwise(F.col("row13.sub_channel_id")).alias('sub_channel_id'),
    F.col("row1.CHANNEL_DESCR").alias('CHANNEL_DESCR'),
    F.col("row1.seq_no").alias('seq_no'),
    F.col("row12.customer_id").alias('customer_id'),
    F.col("row1.CODE").alias('CODE'),
    F.col("row17.eldest_member_age").alias('eldest_member_age'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.ID").alias('ID'),
    F.col("row1.bupa_branch_code").alias('bupa_branch_code'),
    F.col("row1.branch_location").alias('branch_location'),
    F.lit(None).alias('email_start_dat'),
    F.col("row1.emi_flag").alias('emi_flag'),
    F.col("row1.reinstated_date").alias('reinstated_date'),
    F.col("row1.etl_update_date").alias('replicationdatetime'),
    F.col("row1.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("row1.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    F.col("row1.emi_provider_name").alias('emi_provider_name')
)
    # --- tMap tMap_1
    _m = df_out1.alias('out1')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.sub_channel_id")).eqNullSafe(F.col("row15.sub_channel_id")), 'left')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.policy_number")).eqNullSafe(F.col("row16.policy_number")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.emp_code")).eqNullSafe(F.col("row18.employee_code")), 'left')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.ID")).eqNullSafe(F.col("row19.POLI_ID")), 'left')
    _lk = df_row35.alias('row35')
    _lk = dedupe_lookup(_lk, ['policy_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.policy_number")).eqNullSafe(F.col("row35.policy_no")), 'left')
    _lk = df_row37.alias('row37')
    _lk = dedupe_lookup(_lk, ['CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.cont_no")).eqNullSafe(F.col("row37.CODE")), 'left')
    _m = _m.withColumn("__var_var_channel", F.when(ISNULL(F.col("row15.channel_name")), F.col("out1.CHANNEL_DESCR")).otherwise(F.col("row15.channel_name")))
    df_out2 = _m.select(
    F.col("out1.cont_no").alias('cont_no'),
    F.col("out1.family_id").alias('family_id'),
    F.col("out1.policy_number").alias('policy_number'),
    F.col("out1.master_policy_number").alias('master_policy_number'),
    F.col("out1.application_id").alias('application_id'),
    F.col("out1.application_no").alias('application_no'),
    F.col("out1.policy_status").alias('policy_status'),
    F.col("out1.si_type").alias('si_type'),
    F.col("out1.policy_start_date").alias('policy_start_date'),
    F.col("out1.policy_end_date").alias('policy_end_date'),
    F.col("out1.policy_tenure").alias('policy_tenure'),
    F.col("out1.port_flag").alias('port_flag'),
    F.col("out1.payment_frequency").alias('payment_frequency'),
    F.col("out1.policy_termination_reason").alias('policy_termination_reason'),
    F.col("out1.policy_cancellation_effective_date").alias('policy_cancellation_effective_date'),
    F.col("out1.emp_code").alias('emp_code'),
    F.col("out1.agent_code").alias('agent_code'),
    F.col("out1.service_agent_code").alias('service_agent_code'),
    F.col("out1.partner_fls").alias('partner_fls'),
    F.col("out1.e_branch_code").alias('e_branch_code'),
    F.col("out1.sp_code").alias('sp_code'),
    F.col("out1.policy_nol").alias('policy_nol'),
    F.col("out1.proposer_name").alias('proposer_name'),
    F.col("out1.bill_cycle").alias('bill_cycle'),
    F.col("out1.policy_inception_date").alias('policy_inception_date'),
    F.col("out1.policy_cancellation_date").alias('policy_cancellation_date'),
    F.when(((~ISNULL(F.col("__var_var_channel"))) & ((F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('DST')), F.lit(False)) | F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('Telesales')), F.lit(False))) | F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('Online')), F.lit(False)))), F.lit('SBU')).otherwise(F.col("__var_var_channel")).alias('channel_name'),
    F.when(ISNULL(F.col("row15.sub_channel_name")), F.col("out1.CHANNEL_DESCR")).otherwise(F.col("row15.sub_channel_name")).alias('sub_channel_name'),
    F.when(ISNULL(F.col("row15.channel_name")), F.col("out1.CHANNEL_DESCR")).otherwise(F.col("row15.channel_name")).alias('agent_channel'),
    F.col("row16.SUM_INSURED").alias('policy_si'),
    F.col("out1.customer_id").alias('customer_id'),
    F.col("out1.eldest_member_age").alias('eldest_member_age'),
    F.col("row18.emp_branch_code").alias('i_branch_code'),
    F.col("row18.i_branch_name").alias('i_branch_name'),
    F.col("out1.create_datetime_src").alias('create_datetime_src'),
    F.col("out1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row19.product_code").alias('product_code'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('upd_date'),
    F.col("row18.logical_unit_code").alias('logical_unit_code'),
    F.lit('B2C').alias('lob'),
    F.lit('B2C').alias('business_model'),
    F.lit('Retail').alias('product_type'),
    F.lit('NEW').alias('business_type'),
    F.lit('N').alias('split_flag'),
    F.lit('N').alias('is_master_policy'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    F.col("out1.bupa_branch_code").alias('bupa_branch_code'),
    F.col("out1.branch_location").alias('branch_location'),
    F.col("row35.policy_issuance_date").alias('policy_issuance_date'),
    F.col("row35.net_premium").alias('net_premium'),
    F.col("row35.gross_premium").alias('gross_premium'),
    F.col("row37.agent_transfer").alias('agent_transfer'),
    F.lit(None).alias('email_start_dat'),
    F.col("out1.emi_flag").alias('emi_flag'),
    F.col("out1.reinstated_date").alias('reinstated_date'),
    F.col("out1.replicationdatetime").alias('replicationdatetime'),
    F.col("row19.uin").alias('uin_no'),
    F.col("out1.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("out1.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    F.col("out1.emi_provider_name").alias('emi_provider_name')
)
    # --- tPostgresqlOutput tDBOutput_2 (policy_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("cont_no").alias("cont_no"), F.col("family_id").alias("family_id"), F.col("policy_number").alias("policy_number"), F.col("master_policy_number").alias("master_policy_number"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("policy_status").alias("policy_status"), F.col("si_type").alias("si_type"), F.col("policy_start_date").alias("policy_start_date"), F.col("policy_end_date").alias("policy_end_date"), F.col("policy_tenure").alias("policy_tenure"), F.col("port_flag").alias("port_flag"), F.col("payment_frequency").alias("payment_frequency"), F.col("policy_termination_reason").alias("policy_termination_reason"), F.col("policy_cancellation_effective_date").alias("policy_cancellation_effective_date"), F.col("emp_code").alias("emp_code"), F.col("agent_code").alias("agent_code"), F.col("service_agent_code").alias("service_agent_code"), F.col("partner_fls").alias("partner_fls"), F.col("e_branch_code").alias("e_branch_code"), F.col("sp_code").alias("sp_code"), F.col("policy_nol").alias("policy_nol"), F.col("proposer_name").alias("proposer_name"), F.col("bill_cycle").alias("bill_cycle"), F.col("policy_inception_date").alias("policy_inception_date"), F.col("policy_cancellation_date").alias("policy_cancellation_date"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("agent_channel").alias("agent_channel"), F.col("policy_si").alias("policy_si"), F.col("customer_id").alias("customer_id"), F.col("eldest_member_age").alias("eldest_member_age"), F.col("i_branch_code").alias("i_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("product_code").alias("product_code"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("upd_date").alias("upd_date"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("lob").alias("lob"), F.col("business_model").alias("business_model"), F.col("product_type").alias("product_type"), F.col("business_type").alias("business_type"), F.col("split_flag").alias("split_flag"), F.col("is_master_policy").alias("is_master_policy"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("bupa_branch_code").alias("bupa_branch_code"), F.col("branch_location").alias("branch_location"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("agent_transfer").alias("agent_transfer"), F.col("email_start_dat").alias("email_start_dat"), F.col("emi_flag").alias("emi_flag"), F.col("reinstated_date").alias("reinstated_date"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("uin_no").alias("uin_no"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name"), F.col("emi_provider_name").alias("emi_provider_name")), _t, 'INSERT')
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
    is_deleted = 'N' AND etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV AS dr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON dr.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    dr.is_deleted = 'N' AND dr.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV AS dr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON dr.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    dr.is_deleted = 'N' AND dr.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_COVERAGETYPE_BV AS df
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON df.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    df.is_deleted = 'N' AND df.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV AS df
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON df.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    df.is_deleted = 'N' AND df.etl_update_date >= '{context.last_load_date}'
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
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV AS enr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND enr.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS a
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS b
    ON b.`ENPR_ID` = a.`ID` AND b.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS c
    ON c.`ID` = b.`POEN_ID` AND c.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON c.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
)
SELECT
  *
FROM INCREMENTAL_IDS
"""), ['base_id', 'base_code'])
    df_row22 = talend_schema(df_row22, [('base_id', 'BigDecimal'), ('base_code', 'BigDecimal')])
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_policy_master_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("base_id").alias("base_id"), F.col("base_code").alias("base_code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_15()  # SUBJOB_OK tDBInput_26 -> tDBInput_15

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
    'POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV',
    'POL_POLICIES_DF_COVERAGETYPE_BV',
    'POL_POLICY_CONTR_PERIODS_BV',
    'POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV',
    'POL_POLICIES_DR_BANCADETAIL_BV',
    'POL_POLICIES_DR_AGENTDETAILS_BV',
    'POL_POLICY_ENROLLMENTS_BV',
    'POL_POLICY_ENROLL_PRODUCTS_BV',
    'POL_ENROLLMENT_PRODUCTS_BV',
    'POL_PARAMETER_VALUES_BV',
    'POL_POLICYHOLDERS_BV',
    'REL_RELATIONS_BV',
    'POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV'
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

def sj_tDBInput_15():
    """Talend subjob starting at tDBInput_15."""
    globalMap["__current_component"] = 'tDBInput_15'
    # --- tPostgresqlInput tDBInput_15 (POL_POLICIES_BV)
    df_row20 = by_position(read_sql(f"""
WITH `POL_APPROVED` AS (
  SELECT
    *
  FROM (
    SELECT
      *,
      CASE
        WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
        THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
        ELSE CAST(`APPLICATION_ID` AS STRING)
      END AS `DERIVED_APPLICATION_ID`,
      ROW_NUMBER() OVER (PARTITION BY `POLICY_NUMBER` ORDER BY `VERSION` DESC NULLS FIRST) AS `ANCHOR_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N' AND `STATUS` = 'APPROVED' AND `POLICY_NUMBER` IS NOT NULL
  ) AS `ranked`
  WHERE
    `ANCHOR_RN` = 1
), `POLICY_CHAIN` AS (
  SELECT
    CAST(`APPLICATION_ID` AS STRING) AS `CHAIN_APPLICATION_ID`,
    CAST(`POLICY_NUMBER` AS STRING) AS `CHAIN_POLICY_NUMBER`,
    LAG(CAST(`POLICY_NUMBER` AS STRING)) OVER (PARTITION BY `APPLICATION_ID` ORDER BY `POLICY_NUMBER` NULLS LAST) AS `PREVIOUS_POLICY_NO`,
    LEAD(CAST(`POLICY_NUMBER` AS STRING)) OVER (PARTITION BY `APPLICATION_ID` ORDER BY `POLICY_NUMBER` NULLS LAST) AS `RENEWED_POLICY_NO`
  FROM (
    SELECT DISTINCT
      `APPLICATION_ID`,
      `POLICY_NUMBER`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N' AND `POLICY_NUMBER` IS NOT NULL
  ) AS `chain_base`
), `CUSTOMER` AS (
  SELECT
    *
  FROM (
    SELECT
      CAST(a.`APPLICATION_ID` AS STRING) AS `CUST_APPLICATION_ID`,
      CAST(a.`CODE` AS STRING) AS `CUST_CODE`,
      CAST(c.`CODE` AS STRING) AS customer_id,
      CAST(a.`POLICY_NUMBER` AS STRING) AS `CUST_POLICY_NUMBER`,
      ROW_NUMBER() OVER (
        PARTITION BY a.`CODE`
        ORDER BY CASE WHEN a.`STATUS` = 'APPROVED' THEN 1 WHEN a.`VERSION` = 1 THEN 2 ELSE 3 END NULLS LAST
      ) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS a
    LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS b
      ON a.`ID` = b.`POLI_ID` AND b.is_deleted = 'N'
    LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS c
      ON b.`RELA_ID_PERS` = c.`ID` AND c.is_deleted = 'N'
    WHERE
      a.is_deleted = 'N'
      AND NOT CAST(a.`APPLICATION_ID` AS STRING) IN ('99999999999999', '81101598135')
      AND a.`POLICY_NUMBER` IS NOT NULL
  ) AS `cust`
  WHERE
    `cust`.`RN` = 1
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
), `REINSTATED` AS (
  SELECT
    `CODE`,
    `CREATION_DATE` AS reinstated_date
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
    AND `POLICY_TRANSACTION_TYPE` = 'REINSTATEMENT'
    AND `STATUS` = 'APPROVED'
), `GLCHANNEL` AS (
  SELECT
    `CHANNELCODE`,
    MAX(`GLCHANNELCODE`) AS gl_channel
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_REFERENCE_SHEET_GLCHANNELVALUE_BV
  GROUP BY
    `CHANNELCODE`
), `POLEVENTHISTORY_DEDUP` AS (
  SELECT
    `BASE_TABLE_ID`,
    `TIMESTAMP`,
    ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `TIMESTAMP` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV
  WHERE
    `EVENT_CODES` = 'CORR-POL-DOC-GEN'
)
SELECT
  a.`ID`,
  a.`CODE`,
  CAST(a.`CODE` AS STRING) AS cont_no,
  CAST(a.`POLICY_NUMBER` AS STRING) AS policy_number,
  a.`DERIVED_APPLICATION_ID` AS application_id,
  CAST(a.`APPLICATION_ID` AS STRING) AS application_no,
  CU.customer_id AS customer_id,
  CH.`PREVIOUS_POLICY_NO` AS previous_policy_no,
  CH.`RENEWED_POLICY_NO` AS renewed__policy_no,
  CASE UPPER(a.`POLICY_SUB_STATUS`)
    WHEN 'ACTIVE'
    THEN 'Active'
    WHEN 'CANCELLED'
    THEN 'Cancelled'
    WHEN 'INACTIVE'
    THEN 'Inactive'
    ELSE INITCAP(a.`POLICY_SUB_STATUS`)
  END AS policy_status,
  CASE
    WHEN a.`POLICY_TERM` IS NULL
    THEN NULL
    ELSE CAST(SPLIT_PART(a.`POLICY_TERM`, '-', 1) AS INT) * 12
  END AS policy_tenure,
  b.`POLICY_SETTLEMENT_DATE` AS policy_issuance_date,
  CASE
    WHEN a.`PORTABILITY_OPTED_DESCR` = 'Yes'
    THEN CAST(1 AS BOOLEAN)
    ELSE CAST(0 AS BOOLEAN)
  END AS port_flag,
  a.`POLICY_FREQUENCY_DESCR` AS payment_frequency,
  c.`REASON_FOR_CANCELLATION` AS policy_termination_reason,
  c.`CANC_EFFECTIVE_DATE` AS policy_cancellation_effective_date,
  COALESCE(a.`CHILD_COVERED`, 0) + CAST(COALESCE(a.`ADULTS_COVERED`, 0) AS INT) AS policy_nol,
  CASE
    WHEN a.`POLICY_TERM` IS NULL
    THEN NULL
    ELSE CAST(SPLIT_PART(a.`POLICY_TERM`, '-', 1) AS INT)
  END AS bill_cycle,
  c.`DATE_OF_REQUEST` AS policy_cancellation_date,
  a.`CHANNEL_DESCR`,
  CAST(RIGHT(CAST(a.`POLICY_NUMBER` AS STRING), 2) AS INT) AS seq_no,
  a.`CREATION_DATE` AS create_datetime_src,
  a.`LAST_UPDATED_DATE` AS upd_datetime_src,
  a.`BRANCH` AS bupa_branch_code,
  a.`BRANCH_DESCR` AS branch_location,
  L.`TIMESTAMP` AS email_start_dat,
  CASE
    WHEN a.`POLICY_FREQUENCY_DESCR` IS NULL
    THEN NULL
    WHEN UPPER(a.`POLICY_FREQUENCY_DESCR`) LIKE 'H%'
    THEN 'Y'
    WHEN UPPER(a.`POLICY_FREQUENCY_DESCR`) LIKE 'M%'
    THEN 'Y'
    WHEN UPPER(a.`POLICY_FREQUENCY_DESCR`) LIKE 'Q%'
    THEN 'Y'
    ELSE 'N'
  END AS emi_flag,
  r.reinstated_date AS reinstated_date,
  a.etl_update_date,
  CASE
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '9103%'
    THEN sb.`SegmentVertical`
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '9106%'
    THEN HCCL.`Channel`
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '7610%'
    THEN HCCL.`SubChannel`
    ELSE NULL
  END AS sourcing_segment_name,
  CASE
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '9103%'
    THEN sb.`Channel`
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '9106%'
    THEN HCCL.`SubChannel`
    WHEN CAST(a.`APPLICATION_ID` AS STRING) LIKE '7610%'
    THEN HCCL.`SubSegment`
    ELSE NULL
  END AS sourcing_sub_segment_name,
  EM.`EMI_PROVIDER_NAME` AS emi_provider_name,
  COALESCE(CAST(a.`RENEWAL_VERSION` AS DECIMAL), 0) AS renewal_version,
  CASE
    WHEN CAST(COALESCE(NULLIF(TRIM(a.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) = 0
    THEN 'NEW'
    WHEN CAST(COALESCE(NULLIF(TRIM(a.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) >= 1
    THEN 'RENEWAL'
  END AS business_type,
  GL.gl_channel AS gl_channel
FROM `POL_APPROVED` AS a
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS K
  ON a.`GID` = K.`POLICY_GID`
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_master_incremental_id AS inc
  ON a.`ID` = inc.base_id
LEFT JOIN `POLEVENTHISTORY_DEDUP` AS L
  ON K.`ID` = L.`BASE_TABLE_ID` AND L.`RN` = 1
LEFT JOIN `MAIN_POLICYSETDATE` AS b
  ON a.`ID` = b.`BASE_TABLE_ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV AS c
  ON c.`BASE_TABLE_ID` = a.`ID` AND c.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_EMIRECORD_BV AS EM
  ON EM.`BASE_TABLE_ID` = a.`ID` AND EM.is_deleted = 'N'
LEFT JOIN `REINSTATED` AS r
  ON a.`CODE` = r.`CODE`
LEFT JOIN `CUSTOMER` AS CU
  ON CAST(a.`CODE` AS STRING) = CU.`CUST_CODE`
LEFT JOIN `POLICY_CHAIN` AS CH
  ON CAST(a.`APPLICATION_ID` AS STRING) = CH.`CHAIN_APPLICATION_ID`
  AND CAST(a.`POLICY_NUMBER` AS STRING) = CH.`CHAIN_POLICY_NUMBER`
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy AS BCCP
  ON CAST(a.`APPLICATION_ID` AS STRING) = BCCP.`ApplicationNumber`
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_SubChannel AS sb
  ON sb.`id` = BCCP.`SubChannelID`
LEFT JOIN `GLCHANNEL` AS GL
  ON a.`CHANNEL` = GL.`CHANNELCODE`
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
  ON CAST(a.`APPLICATION_ID` AS STRING) = HCCL.`MaxAppNo` AND HCCL.`RWN` = 1
WHERE
  NOT a.`CODE` IN (
    SELECT
      `CODE`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      is_deleted = 'N'
      AND `STATUS` = 'APPROVED'
      AND `POLICY_NUMBER` IS NOT NULL
      AND `POLICY_SUB_STATUS` = 'CANCELLED'
      AND `VERSION` = 1
  )
"""), ['ID', 'CODE', 'cont_no', 'policy_number', 'application_id', 'application_no', 'customer_id', 'previous_policy_no', 'renewed__policy_no', 'policy_status', 'policy_tenure', 'policy_issuance_date', 'port_flag', 'payment_frequency', 'policy_termination_reason', 'policy_cancellation_effective_date', 'policy_nol', 'bill_cycle', 'policy_cancellation_date', 'CHANNEL_DESCR', 'seq_no', 'create_datetime_src', 'upd_datetime_src', 'bupa_branch_code', 'branch_location', 'email_start_dat', 'emi_flag', 'reinstated_date', 'etl_update_date', 'sourcing_segment_name', 'sourcing_sub_segment_name', 'emi_provider_name', 'RENEWAL_VERSION', 'business_type', 'gl_channel'])
    df_row20 = talend_schema(df_row20, [('ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('cont_no', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('customer_id', 'String'), ('previous_policy_no', 'String'), ('renewed__policy_no', 'String'), ('policy_status', 'String'), ('policy_tenure', 'BigDecimal'), ('policy_issuance_date', 'Date'), ('port_flag', 'Boolean'), ('payment_frequency', 'String'), ('policy_termination_reason', 'String'), ('policy_cancellation_effective_date', 'Date'), ('policy_nol', 'Integer'), ('bill_cycle', 'Integer'), ('policy_cancellation_date', 'Date'), ('CHANNEL_DESCR', 'String'), ('seq_no', 'Integer'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('bupa_branch_code', 'String'), ('branch_location', 'String'), ('email_start_dat', 'String'), ('emi_flag', 'String'), ('reinstated_date', 'Date'), ('etl_update_date', 'Date'), ('sourcing_segment_name', 'String'), ('sourcing_sub_segment_name', 'String'), ('emi_provider_name', 'String'), ('RENEWAL_VERSION', 'BigDecimal'), ('business_type', 'String'), ('gl_channel', 'String')])
    # --- tPostgresqlInput tDBInput_16 (COVERAGETYPE_BV)
    df_row21 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `COVERAGE_TYPE_DESCR`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `COVERAGE_TYPE_DESCR`,
    ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_COVERAGETYPE_BV
  /* -(\"END_DATE\"::DATE IS NULL OR CURRENT_DATE <= \"END_DATE\"::DATE) AND */
  WHERE
    is_deleted = 'N'
    AND `BASE_TABLE_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_master_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'COVERAGE_TYPE_DESCR'])
    df_row21 = talend_schema(df_row21, [('BASE_TABLE_ID', 'BigDecimal'), ('COVERAGE_TYPE_DESCR', 'String')])
    # --- tPostgresqlInput tDBInput_17 (CONTR_PERIODS_BV)
    df_row24 = by_position(read_sql(f"""
WITH approved_anchor AS (
  SELECT
    `POLI_ID`
  FROM (
    SELECT
      `ID` AS `POLI_ID`,
      ROW_NUMBER() OVER (PARTITION BY `POLICY_NUMBER` ORDER BY `VERSION` DESC NULLS FIRST) AS `ANCHOR_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      `POLICY_NUMBER` IS NOT NULL AND `STATUS` = 'APPROVED'
  ) AS a
  WHERE
    `ANCHOR_RN` = 1
)
SELECT
  `POLI_ID`,
  `START_DATE`,
  `END_DATE`
FROM (
  SELECT
    Tb1.`POLI_ID`,
    `START_DATE`,
    `END_DATE`,
    ROW_NUMBER() OVER (PARTITION BY tb1.`POLI_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_CONTR_PERIODS_BV AS tb1
  INNER JOIN approved_anchor AS tb2
    ON tb1.`POLI_ID` = tb2.`POLI_ID`
  WHERE
    is_deleted = 'N'
    AND tb1.`POLI_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_master_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['POLI_ID', 'START_DATE', 'END_DATE'])
    df_row24 = talend_schema(df_row24, [('POLI_ID', 'BigDecimal'), ('START_DATE', 'Date'), ('END_DATE', 'Date')])
    # --- tPostgresqlInput tDBInput_18 (MAIN_AGENTDETAIL)
    df_row25 = by_position(read_sql(f"""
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
  /* -(\"END_DATE\"::DATE IS NULL OR CURRENT_DATE <= \"END_DATE\"::DATE) AND */
  WHERE
    is_deleted = 'N'
    AND `BASE_TABLE_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_master_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'AM_RM_CODE', 'AM_RM_NAME', 'TELESALES_CODE', 'TELESALES_NAME'])
    df_row25 = talend_schema(df_row25, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('AM_RM_CODE', 'String'), ('AM_RM_NAME', 'String'), ('TELESALES_CODE', 'String'), ('TELESALES_NAME', 'String')])
    # --- tPostgresqlInput tDBInput_19 (agent_to_channel_temp)
    df_row26 = by_position(read_sql(f"""
SELECT DISTINCT
  UPPER(TRIM(agent_code)) AS agent_code,
  UPPER(TRIM(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
"""), ['agent_code', 'sub_channel_id'])
    df_row26 = talend_schema(df_row26, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_20 (employee_master)
    df_row27 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(employee_code)) AS employee_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'sub_channel_id'])
    df_row27 = talend_schema(df_row27, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_21 (MAIN_BANCADET)
    df_row28 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `AGENT_CODE`,
  `LG_CODE`,
  `LG_NAME`,
  `SP_CODE`,
  `SP_NAME`,
  `BRANCH_NAME`,
  `BRANCH_CODE`,
  `BANK_CUSTOMER_ID`,
  `AM_RM_CODE`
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
    `AM_RM_CODE`,
    ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV
  /* -(\"END_DATE\"::DATE IS NULL OR CURRENT_DATE <= \"END_DATE\"::DATE) AND */
  WHERE
    is_deleted = 'N'
    AND `BASE_TABLE_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_master_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'LG_CODE', 'LG_NAME', 'SP_CODE', 'SP_NAME', 'BRANCH_NAME', 'BRANCH_CODE', 'BANK_CUSTOMER_ID', 'AM_RM_CODE'])
    df_row28 = talend_schema(df_row28, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('LG_CODE', 'String'), ('LG_NAME', 'String'), ('SP_CODE', 'String'), ('SP_NAME', 'String'), ('BRANCH_NAME', 'String'), ('BRANCH_CODE', 'String'), ('BANK_CUSTOMER_ID', 'String'), ('AM_RM_CODE', 'String')])
    # --- tPostgresqlInput tDBInput_22 (eldest_member_age)
    df_row29 = by_position(read_sql(f"""
SELECT
  `PE`.`POLI_ID`,
  MAX(CAST(`PE`.`AGE` AS DECIMAL)) AS eldest_member_age
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
  ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
GROUP BY
  `PE`.`POLI_ID`
"""), ['POLI_ID', 'eldest_member_age'])
    df_row29 = talend_schema(df_row29, [('POLI_ID', 'BigDecimal'), ('eldest_member_age', 'Integer')])
    # --- tPostgresqlInput tDBInput_23 (POLICYHOLDERS_BV)
    df_row30 = by_position(read_sql(f"""
SELECT DISTINCT
  a.`POLI_ID`,
  b.`CODE` AS customer_id,
  (
    b.`FIRST_NAME` || ' ' || b.`NAME`
  ) AS proposer_name
FROM (
  SELECT
    *
  FROM (
    SELECT
      ph.*,
      ROW_NUMBER() OVER (PARTITION BY ph.`POLI_ID` ORDER BY ph.`START_DATE` DESC NULLS FIRST) AS `PH_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS ph
    WHERE
      ph.is_deleted = 'N'
      AND ph.`POLI_ID` IN (
        SELECT
          base_id
        FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_master_incremental_id
      )
  ) AS `ph_ranked`
  WHERE
    `PH_RN` = 1
) AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS b
  ON a.`RELA_ID_PERS` = b.`ID` AND b.is_deleted = 'N'
WHERE
  a.is_deleted = 'N'
  AND a.`POLI_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_master_incremental_id
  )
"""), ['POLI_ID', 'customer_id', 'proposer_name'])
    df_row30 = talend_schema(df_row30, [('POLI_ID', 'BigDecimal'), ('customer_id', 'String'), ('proposer_name', 'String')])
    # --- tPostgresqlInput tDBInput_24 (SUM_INSURED)
    df_row31 = by_position(read_sql(f"""
WITH `CHANGED_PN` AS (
  SELECT DISTINCT
    p.`POLICY_NUMBER`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
  JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_master_incremental_id AS i
    ON i.base_id = p.`ID`
  WHERE
    p.`POLICY_NUMBER` IS NOT NULL
), `POL_VERSION` AS (
  SELECT
    `ID`,
    `POLICY_NUMBER`
  FROM (
    SELECT
      p.`ID` AS `ID`,
      p.`POLICY_NUMBER` AS `POLICY_NUMBER`,
      ROW_NUMBER() OVER (
        PARTITION BY p.`POLICY_NUMBER`
        ORDER BY p.`POLICY_NUMBER` NULLS LAST, p.`VERSION` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    JOIN `CHANGED_PN` AS cp
      ON cp.`POLICY_NUMBER` = p.`POLICY_NUMBER`
    WHERE
      p.is_deleted = 'N' AND p.`STATUS` = 'APPROVED' AND p.`POLICY_NUMBER` IS NOT NULL
  ) AS _t
  WHERE
    _row_number = 1
)
SELECT
  CAST(pol.`POLICY_NUMBER` AS STRING) AS policy_number,
  prm.`AMOUNT` AS `SUM_INSURED`
FROM `POL_VERSION` AS pol
LEFT JOIN (
  SELECT
    `ID`,
    __lat_k0
  FROM (
    SELECT
      e.`ID`,
      e.`POLI_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY e.`POLI_ID` ORDER BY e.`LAST_UPDATED_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS e
    WHERE
      e.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS b
  ON b.__lat_k0 = pol.`ID`
LEFT JOIN (
  SELECT
    `ID`,
    __lat_k0
  FROM (
    SELECT
      pe.`ID`,
      pe.`POEN_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY pe.`POEN_ID` ORDER BY pe.`START_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS pe
    WHERE
      pe.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS c
  ON c.__lat_k0 = b.`ID`
LEFT JOIN (
  SELECT
    `AMOUNT`,
    __lat_k0
  FROM (
    SELECT
      pv.`AMOUNT`,
      pv.`POEP_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY pv.`POEP_ID` ORDER BY pv.`START_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS pv
    WHERE
      pv.`PARA_ID` = CAST('215689595' AS DECIMAL) AND pv.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS prm
  ON prm.__lat_k0 = c.`ID`
"""), ['policy_number', 'SUM_INSURED'])
    df_row31 = talend_schema(df_row31, [('policy_number', 'String'), ('SUM_INSURED', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_25 (channel_master)
    df_row32 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row32 = talend_schema(df_row32, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_28 (ENROLLMENT_PRODUCTS)
    df_row33 = by_position(read_sql(f"""
SELECT DISTINCT
  a.`POLI_ID`,
  ep.`UIN` AS uin,
  ep.`PRODUCT_ID` AS product_code
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
LEFT JOIN (
  SELECT
    *
  FROM (
    SELECT
      b.*,
      ROW_NUMBER() OVER (PARTITION BY b.`POEN_ID` ORDER BY b.`START_DATE` DESC NULLS FIRST) AS `POEP_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS b
    WHERE
      b.is_deleted = 'N'
  ) AS `bb`
  WHERE
    `POEP_RN` = 1
) AS b
  ON b.`POEN_ID` = a.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS ep
  ON ep.`ID` = b.`ENPR_ID` AND ep.is_deleted = 'N'
WHERE
  a.is_deleted = 'N'
  AND a.`POLI_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_master_incremental_id
  )
"""), ['POLI_ID', 'uin_no', 'product_code'])
    df_row33 = talend_schema(df_row33, [('POLI_ID', 'BigDecimal'), ('uin_no', 'String'), ('product_code', 'String')])
    # --- tPostgresqlInput tDBInput_29 (employee_master)
    df_row34 = by_position(read_sql(f"""
SELECT
  employee_code,
  emp_branch_code,
  i_branch_name,
  logical_unit_code
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'emp_branch_code', 'i_branch_name', 'logical_unit_code'])
    df_row34 = talend_schema(df_row34, [('employee_code', 'String'), ('emp_branch_code', 'String'), ('i_branch_name', 'String'), ('logical_unit_code', 'String')])
    # --- tPostgresqlInput tDBInput_31 (policy_premium)
    df_row36 = by_position(read_sql(f"""
SELECT
  policy_no,
  MIN(transaction_date) AS policy_issuance_date,
  SUM(net_premium) AS net_premium,
  SUM(gross_premium) AS gross_premium
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_premium
WHERE
  source_application = 'OHI'
GROUP BY
  policy_no
"""), ['policy_no', 'policy_issuance_date', 'net_premium', 'gross_premium'])
    df_row36 = talend_schema(df_row36, [('policy_no', 'String'), ('policy_issuance_date', 'Date'), ('net_premium', 'BigDecimal'), ('gross_premium', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_33
    df_row38 = by_position(read_sql(f"""
WITH `AGENT` AS (
  SELECT
    `BASE_TABLE_ID`,
    `AGENT_CODE`
  FROM (
    SELECT
      `BASE_TABLE_ID`,
      `AGENT_CODE`,
      ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV
    /* (\"END_DATE\"::DATE IS NULL OR CURRENT_DATE <= \"END_DATE\"::DATE) AND */
    WHERE
      is_deleted = 'N'
  ) AS `AB`
  WHERE
    `RN` = 1
), `VERSIONED` /* AND a.\"CODE\" = '65728623' */ AS (
  SELECT
    a.`ID`,
    a.`CODE`,
    ROW_NUMBER() OVER (
      PARTITION BY a.`POLICY_NUMBER`
      ORDER BY CASE WHEN a.`STATUS` = 'APPROVED' THEN 1 WHEN a.`VERSION` = 1 THEN 2 ELSE 3 END NULLS LAST
    ) AS `RN`,
    b.`AGENT_CODE`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS a
  LEFT JOIN `AGENT` AS b
    ON a.`ID` = b.`BASE_TABLE_ID`
  WHERE
    a.is_deleted = 'N'
), `LATEST` AS (
  SELECT
    `CODE`,
    `AGENT_CODE` AS `LATEST_AGENT`
  FROM `VERSIONED`
  WHERE
    `RN` = 1
), `PREVIOUS` AS (
  SELECT
    `CODE`,
    `AGENT_CODE` AS `PREVIOUS_AGENT`
  FROM `VERSIONED`
  WHERE
    `RN` = 2
)
SELECT
  CAST(l.`CODE` AS STRING),
  l.`LATEST_AGENT`,
  COALESCE(p.`PREVIOUS_AGENT`, l.`LATEST_AGENT`) AS `PREVIOUS_AGENT`,
  CASE
    WHEN p.`PREVIOUS_AGENT` IS NULL
    THEN 'N'
    WHEN l.`LATEST_AGENT` = p.`PREVIOUS_AGENT`
    THEN 'N'
    ELSE 'Y'
  END AS agent_transfer
FROM `LATEST` AS l
LEFT JOIN `PREVIOUS` AS p
  ON l.`CODE` = p.`CODE`
"""), ['CODE', 'LATEST_AGENT', 'PREVIOUS_AGENT', 'agent_transfer'])
    df_row38 = talend_schema(df_row38, [('CODE', 'String'), ('LATEST_AGENT', 'String'), ('PREVIOUS_AGENT', 'String'), ('agent_transfer', 'String')])
    # --- tMap tMap_4
    _m = df_row20.alias('row20')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row20.ID")).eqNullSafe(F.col("row21.BASE_TABLE_ID")), 'left')
    _lk = df_row24.alias('row24')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row20.ID")).eqNullSafe(F.col("row24.POLI_ID")), 'left')
    _lk = df_row25.alias('row25')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row20.ID")).eqNullSafe(F.col("row25.BASE_TABLE_ID")), 'left')
    _lk = df_row28.alias('row28')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row20.ID")).eqNullSafe(F.col("row28.BASE_TABLE_ID")), 'left')
    _lk = df_row30.alias('row30')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row20.ID")).eqNullSafe(F.col("row30.POLI_ID")), 'left')
    _lk = df_row26.alias('row26')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row25.AGENT_CODE")), F.col("row28.AGENT_CODE")).otherwise(F.col("row25.AGENT_CODE"))).eqNullSafe(F.col("row26.agent_code")), 'left')
    _lk = df_row27.alias('row27')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row25.AM_RM_CODE")), F.col("row25.TELESALES_CODE")).otherwise(F.col("row25.AM_RM_CODE"))).eqNullSafe(F.col("row27.employee_code")), 'left')
    _lk = df_row29.alias('row29')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row20.ID")).eqNullSafe(F.col("row29.POLI_ID")), 'left')
    _m = _m.withColumn("__var_agent_var", F.when(ISNULL(F.col("row25.AGENT_CODE")), F.col("row28.AGENT_CODE")).otherwise(F.col("row25.AGENT_CODE")))
    df_out10 = _m.select(
    F.col("row20.cont_no").alias('cont_no'),
    F.col("row20.cont_no").alias('family_id'),
    F.col("row20.policy_number").alias('policy_number'),
    F.col("row20.policy_number").alias('master_policy_number'),
    F.col("row20.application_id").alias('application_id'),
    F.col("row20.application_no").alias('application_no'),
    F.col("row20.policy_status").alias('policy_status'),
    F.col("row20.previous_policy_no").alias('previous_policy_no'),
    F.col("row20.renewed__policy_no").alias('renewed__policy_no'),
    F.col("row21.COVERAGE_TYPE_DESCR").alias('si_type'),
    F.col("row24.START_DATE").alias('policy_start_date'),
    F.col("row24.END_DATE").alias('policy_end_date'),
    F.col("row20.policy_tenure").alias('policy_tenure'),
    F.col("row20.port_flag").alias('port_flag'),
    F.col("row20.payment_frequency").alias('payment_frequency'),
    F.col("row20.policy_termination_reason").alias('policy_termination_reason'),
    F.col("row20.policy_cancellation_effective_date").alias('policy_cancellation_effective_date'),
    F.when(ISNULL(F.col("__var_agent_var")), F.col("row25.TELESALES_CODE")).otherwise(F.when(ISNULL(F.col("row25.AM_RM_CODE")), F.col("row28.AM_RM_CODE")).otherwise(F.col("row25.AM_RM_CODE"))).alias('emp_code'),
    F.when(ISNULL(F.col("row25.AGENT_CODE")), F.col("row28.AGENT_CODE")).otherwise(F.col("row25.AGENT_CODE")).alias('agent_code'),
    F.when(ISNULL(F.col("row25.AGENT_CODE")), F.col("row28.AGENT_CODE")).otherwise(F.col("row25.AGENT_CODE")).alias('service_agent_code'),
    F.when(ISNULL(F.col("row25.AM_RM_CODE")), F.col("row25.TELESALES_CODE")).otherwise(F.col("row25.AM_RM_CODE")).alias('partner_fls'),
    F.col("row28.BRANCH_CODE").alias('e_branch_code'),
    F.col("row28.SP_CODE").alias('sp_code'),
    F.col("row20.policy_nol").alias('policy_nol'),
    F.col("row30.proposer_name").alias('proposer_name'),
    F.col("row20.bill_cycle").alias('bill_cycle'),
    F.col("row24.START_DATE").alias('policy_inception_date'),
    F.col("row20.policy_cancellation_date").alias('policy_cancellation_date'),
    F.when(ISNULL(F.col("row26.sub_channel_id")), F.col("row27.sub_channel_id")).otherwise(F.col("row26.sub_channel_id")).alias('sub_channel_id'),
    F.col("row20.CHANNEL_DESCR").alias('CHANNEL_DESCR'),
    F.col("row20.seq_no").alias('seq_no'),
    F.when(F.col("row30.customer_id").isNotNull(), F.col("row30.customer_id")).otherwise(F.col("row20.customer_id")).alias('customer_id'),
    F.col("row20.CODE").alias('CODE'),
    F.col("row29.eldest_member_age").alias('eldest_member_age'),
    F.col("row20.create_datetime_src").alias('create_datetime_src'),
    F.col("row20.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row20.ID").alias('ID'),
    F.col("row20.bupa_branch_code").alias('bupa_branch_code'),
    F.col("row20.branch_location").alias('branch_location'),
    F.lit(None).alias('email_start_dat'),
    F.col("row20.emi_flag").alias('emi_flag'),
    F.col("row20.reinstated_date").alias('reinstated_date'),
    F.col("row20.etl_update_date").alias('replicationdatetime'),
    F.col("row20.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("row20.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    F.col("row20.emi_provider_name").alias('emi_provider_name'),
    F.col("row20.RENEWAL_VERSION").alias('renew_year_no'),
    F.col("row20.business_type").alias('business_type'),
    F.col("row20.gl_channel").alias('gl_channel')
)
    # --- tMap tMap_5
    _m = df_out10.alias('out10')
    _lk = df_row32.alias('row32')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out10.sub_channel_id")).eqNullSafe(F.col("row32.sub_channel_id")), 'left')
    _lk = df_row31.alias('row31')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out10.policy_number")).eqNullSafe(F.col("row31.policy_number")), 'left')
    _lk = df_row34.alias('row34')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out10.emp_code")).eqNullSafe(F.col("row34.employee_code")), 'left')
    _lk = df_row36.alias('row36')
    _lk = dedupe_lookup(_lk, ['policy_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out10.policy_number")).eqNullSafe(F.col("row36.policy_no")), 'left')
    _lk = df_row38.alias('row38')
    _lk = dedupe_lookup(_lk, ['CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out10.cont_no")).eqNullSafe(F.col("row38.CODE")), 'left')
    _lk = df_row33.alias('row33')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out10.ID")).eqNullSafe(F.col("row33.POLI_ID")), 'left')
    _m = _m.withColumn("__var_var_channel", F.when(ISNULL(F.col("row32.channel_name")), F.col("out10.CHANNEL_DESCR")).otherwise(F.col("row32.channel_name")))
    df_out12 = _m.select(
    F.col("out10.cont_no").alias('cont_no'),
    F.col("out10.family_id").alias('family_id'),
    F.col("out10.policy_number").alias('policy_number'),
    F.col("out10.master_policy_number").alias('master_policy_number'),
    F.col("out10.application_id").alias('application_id'),
    F.col("out10.application_no").alias('application_no'),
    F.col("out10.policy_status").alias('policy_status'),
    F.col("out10.si_type").alias('si_type'),
    F.col("out10.policy_start_date").alias('policy_start_date'),
    F.col("out10.policy_end_date").alias('policy_end_date'),
    F.col("out10.policy_tenure").alias('policy_tenure'),
    F.col("out10.port_flag").alias('port_flag'),
    F.col("out10.payment_frequency").alias('payment_frequency'),
    F.col("out10.policy_termination_reason").alias('policy_termination_reason'),
    F.col("out10.policy_cancellation_effective_date").alias('policy_cancellation_effective_date'),
    F.col("out10.emp_code").alias('emp_code'),
    F.col("out10.agent_code").alias('agent_code'),
    F.col("out10.service_agent_code").alias('service_agent_code'),
    F.col("out10.partner_fls").alias('partner_fls'),
    F.col("out10.e_branch_code").alias('e_branch_code'),
    F.col("out10.sp_code").alias('sp_code'),
    F.col("out10.policy_nol").alias('policy_nol'),
    F.col("out10.proposer_name").alias('proposer_name'),
    F.col("out10.bill_cycle").alias('bill_cycle'),
    F.col("out10.policy_inception_date").alias('policy_inception_date'),
    F.col("out10.policy_cancellation_date").alias('policy_cancellation_date'),
    F.when(((~ISNULL(F.col("__var_var_channel"))) & ((F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('DST')), F.lit(False)) | F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('Telesales')), F.lit(False))) | F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('Online')), F.lit(False)))), F.lit('SBU')).otherwise(F.col("__var_var_channel")).alias('channel_name'),
    F.when(ISNULL(F.col("row32.sub_channel_name")), F.col("out10.CHANNEL_DESCR")).otherwise(F.col("row32.sub_channel_name")).alias('sub_channel_name'),
    F.when(ISNULL(F.col("row32.channel_name")), F.col("out10.CHANNEL_DESCR")).otherwise(F.col("row32.channel_name")).alias('agent_channel'),
    F.col("row31.SUM_INSURED").alias('policy_si'),
    F.col("out10.customer_id").alias('customer_id'),
    F.col("out10.eldest_member_age").alias('eldest_member_age'),
    F.col("row34.emp_branch_code").alias('i_branch_code'),
    F.col("row34.i_branch_name").alias('i_branch_name'),
    F.col("out10.create_datetime_src").alias('create_datetime_src'),
    F.col("out10.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row33.product_code").alias('product_code'),
    getCurrentDate().alias('upd_date'),
    F.col("row34.logical_unit_code").alias('logical_unit_code'),
    F.lit('B2C').alias('lob'),
    F.lit('B2C').alias('business_model'),
    F.lit('Retail').alias('product_type'),
    F.col("out10.business_type").alias('business_type'),
    F.lit('N').alias('split_flag'),
    F.lit('N').alias('is_master_policy'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    F.col("out10.bupa_branch_code").alias('bupa_branch_code'),
    F.col("out10.branch_location").alias('branch_location'),
    F.col("row36.policy_issuance_date").alias('policy_issuance_date'),
    F.col("row36.net_premium").alias('net_premium'),
    F.col("row36.gross_premium").alias('gross_premium'),
    F.col("row38.agent_transfer").alias('agent_transfer'),
    F.lit(None).alias('email_start_dat'),
    F.col("out10.emi_flag").alias('emi_flag'),
    F.col("out10.reinstated_date").alias('reinstated_date'),
    F.col("out10.replicationdatetime").alias('replicationdatetime'),
    F.col("row33.uin_no").alias('uin_no'),
    F.col("out10.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("out10.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("out10.emi_provider_name").alias('emi_provider_name'),
    F.col("out10.renew_year_no").alias('renew_year_no'),
    F.col("out10.renewed__policy_no").alias('renewed__policy_no'),
    F.col("out10.previous_policy_no").alias('previous_policy_no'),
    F.col("out10.gl_channel").alias('gl_channel')
)
    # --- tPostgresqlOutput tDBOutput_8 (policy_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out12.select(F.col("cont_no").alias("cont_no"), F.col("family_id").alias("family_id"), F.col("policy_number").alias("policy_number"), F.col("master_policy_number").alias("master_policy_number"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("policy_status").alias("policy_status"), F.col("si_type").alias("si_type"), F.col("policy_start_date").alias("policy_start_date"), F.col("policy_end_date").alias("policy_end_date"), F.col("policy_tenure").alias("policy_tenure"), F.col("port_flag").alias("port_flag"), F.col("payment_frequency").alias("payment_frequency"), F.col("policy_termination_reason").alias("policy_termination_reason"), F.col("policy_cancellation_effective_date").alias("policy_cancellation_effective_date"), F.col("emp_code").alias("emp_code"), F.col("agent_code").alias("agent_code"), F.col("service_agent_code").alias("service_agent_code"), F.col("partner_fls").alias("partner_fls"), F.col("e_branch_code").alias("e_branch_code"), F.col("sp_code").alias("sp_code"), F.col("policy_nol").alias("policy_nol"), F.col("proposer_name").alias("proposer_name"), F.col("bill_cycle").alias("bill_cycle"), F.col("policy_inception_date").alias("policy_inception_date"), F.col("policy_cancellation_date").alias("policy_cancellation_date"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("agent_channel").alias("agent_channel"), F.col("policy_si").alias("policy_si"), F.col("customer_id").alias("customer_id"), F.col("eldest_member_age").alias("eldest_member_age"), F.col("i_branch_code").alias("i_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("product_code").alias("product_code"), F.col("upd_date").alias("upd_date"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("lob").alias("lob"), F.col("business_model").alias("business_model"), F.col("product_type").alias("product_type"), F.col("business_type").alias("business_type"), F.col("split_flag").alias("split_flag"), F.col("is_master_policy").alias("is_master_policy"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("bupa_branch_code").alias("bupa_branch_code"), F.col("branch_location").alias("branch_location"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("agent_transfer").alias("agent_transfer"), F.col("email_start_dat").alias("email_start_dat"), F.col("emi_flag").alias("emi_flag"), F.col("reinstated_date").alias("reinstated_date"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("uin_no").alias("uin_no"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("emi_provider_name").alias("emi_provider_name"), F.col("renew_year_no").alias("renew_year_no"), F.col("renewed__policy_no").alias("renewed__policy_no"), F.col("previous_policy_no").alias("previous_policy_no"), F.col("gl_channel").alias("gl_channel")), _t, 'UPDATE_OR_INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    sj_tDBInput_35()  # SUBJOB_OK tDBInput_15 -> tDBInput_35

def sj_tDBInput_34():
    """Talend subjob starting at tDBInput_34."""
    globalMap["__current_component"] = 'tDBInput_34'
    # --- tPostgresqlInput tDBInput_34 (POL_POLICIES_BV)
    # tPostgresqlInput tDBInput_34 is deactivated in Talend
    # --- tPostgresqlOutput tDBOutput_10 (policy_master)
    # tPostgresqlOutput tDBOutput_10 is deactivated in Talend
    # --- tMap tMap_6
    # tMap tMap_6 is deactivated in Talend
    pass

def sj_tDBInput_35():
    """Talend subjob starting at tDBInput_35."""
    globalMap["__current_component"] = 'tDBInput_35'
    # --- tPostgresqlInput tDBInput_35 (policy_master)
    df_row40 = by_position(read_sql(f"""
SELECT
  policy_number,
  LEAD(policy_number) OVER (
    PARTITION BY application_no
    ORDER BY COALESCE(renew_year_no, '0') NULLS LAST, policy_number NULLS LAST
  ) AS renewed_policy_no
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'OHI' AND business_model = 'B2C'
"""), ['policy_number', 'renewed_policy_no'])
    df_row40 = talend_schema(df_row40, [('policy_number', 'String'), ('renewed_policy_no', 'String')])
    # --- tMap tMap_7
    _m = df_row40.alias('row40')
    df_out11 = _m.select(
    F.col("row40.policy_number").alias('policy_number'),
    F.col("row40.renewed_policy_no").alias('renewed__policy_no')
)
    # --- tPostgresqlOutput tDBOutput_11 (policy_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out11.select(F.col("policy_number").alias("policy_number"), F.col("renewed__policy_no").alias("renewed__policy_no")), _t, 'UPDATE', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v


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
