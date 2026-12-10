# Databricks notebook source
# Translated from Talend job customer_master_login_ohi 3.6 (OHI JOBS/customer_master_login_ohi/process/customer_master_login_ohi_3.6.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'customer_master_login_ohi'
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
 'target_table_name': 'customer_master_login',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_customer_master_login_ohi.csv"',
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
) AS ab /* select '2026-03-31 00:00:00' as last_load_date */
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
    # --- tPostgresqlInput tDBInput_11 (POL_INSURABLE_CLASSES_BV)
    df_row15 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    b.`ID` AS `POL_POLICY_ENROLLMENTS_BV_ID`,
    a.`CODE`,
    b.`POLI_ID`,
    PICC.`CODE` AS relationship_with_proposer,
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
    AND b.`POLI_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_customer_master_login_incremental_id
    )
) AS t
WHERE
  t.`RN` = 1
"""), ['POL_POLICY_ENROLLMENTS_BV_ID', 'CODE', 'POLI_ID', 'relationship_with_proposer', 'RN'])
    df_row15 = talend_schema(df_row15, [('POL_POLICY_ENROLLMENTS_BV_ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('POLI_ID', 'BigDecimal'), ('relationship_with_proposer', 'String'), ('RN', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_2 (POLICYHOLDERS_BV)
    df_row2 = by_position(read_sql(f"""
SELECT
  a.`POLI_ID`,
  CAST(b.`CODE` AS STRING) AS membership_id,
  CAST(b.`CODE` AS STRING) AS member_no,
  CAST(b.`CODE` AS STRING) AS customer_id,
  CAST(a.`AGE` AS DECIMAL) AS age,
  CASE WHEN c.`ID` = d.`RELA_ID_PERS` THEN 'Y' ELSE 'N' END AS is_proposer,
  c.`INITIALS` AS title,
  CONCAT(
    COALESCE(c.`FIRST_NAME`, ''),
    ' ',
    COALESCE(`MIDDLE_NAME`, ''),
    ' ',
    COALESCE(`NAME`, '')
  ) AS name,
  c.`FIRST_NAME` AS first_name,
  c.`MIDDLE_NAME` AS middle_name,
  c.`NAME` AS last_name,
  c.`DATE_OF_BIRTH` AS dob,
  c.`GENDER` AS gender,
  c.`INSURED_HEIGHT_INCH` AS height,
  CAST(c.`INSURED_WEIGHT` AS DECIMAL) AS weight,
  c.`NATIONALITY_DESCR` AS nationality,
  c.`PHONE_NUMBER_MOBILE` AS mobile_number,
  c.`EMAIL_ADDRESS_1` AS email_id,
  CAST(c.`MB_GROSS_ANNUAL_INCOME` AS DECIMAL) AS annual_income,
  c.`OCCUPATION_DESCR` AS occupation,
  c.`EDUCATIONAL_QUALIFICATION_DESCR` AS education_details,
  c.`CITIZENSHIP_COUNTRY_DESCR` AS citizenship,
  c.`IS_PEP` AS pep,
  CASE WHEN c.`ID` = d.`RELA_ID_PERS` THEN 'Y' ELSE 'N' END AS is_proposer_insured,
  a.`ID` AS pol_policy_enrollments_bv_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS d
  ON d.`POLI_ID` = a.`POLI_ID` AND d.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS b
  ON a.`INSE_ID` = b.`ID` AND b.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS c
  ON b.`CODE` = c.`CODE` AND c.is_deleted = 'N' AND c.`ID` <> '1191816799094'
WHERE
  a.is_deleted = 'N'
"""), ['POLI_ID', 'membership_id', 'member_no', 'customer_id', 'age', 'is_proposer', 'title', 'name', 'first_name', 'middle_name', 'last_name', 'dob', 'gender', 'height', 'weight', 'nationality', 'mobile_number', 'email_id', 'annual_income', 'occupation', 'education_details', 'citizenship', 'pep', 'is_proposer_insured', 'pol_policy_enrollments_bv_id'])
    df_row2 = talend_schema(df_row2, [('POLI_ID', 'BigDecimal'), ('membership_id', 'String'), ('member_no', 'String'), ('customer_id', 'String'), ('age', 'Integer'), ('is_proposer', 'String'), ('title', 'String'), ('name', 'String'), ('first_name', 'String'), ('middle_name', 'String'), ('last_name', 'String'), ('dob', 'Date'), ('gender', 'String'), ('height', 'String'), ('weight', 'BigDecimal'), ('nationality', 'String'), ('mobile_number', 'String'), ('email_id', 'String'), ('annual_income', 'BigDecimal'), ('occupation', 'String'), ('education_details', 'String'), ('citizenship', 'String'), ('pep', 'String'), ('is_proposer_insured', 'String'), ('pol_policy_enrollments_bv_id', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_3 (MAIN_AGENTDETAIL)
    df_row7 = by_position(read_sql(f"""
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
    df_row7 = talend_schema(df_row7, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('AM_RM_CODE', 'String'), ('AM_RM_NAME', 'String'), ('TELESALES_CODE', 'String'), ('TELESALES_NAME', 'String')])
    # --- tPostgresqlInput tDBInput_4 (POL_POLICIES_BV)
    # @@STUB:Sa4bc5db052@@ sql: invalid in the Talend source: IN with an empty list
    raise NotImplementedError("Sa4bc5db052: tPostgresqlInput tDBInput_4, see todo.json")
    # --- tPostgresqlInput tDBInput_9 (MAIN_BANCADET)
    df_row14 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `LG_CODE`,
  `LG_NAME`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `LG_CODE`,
    `LG_NAME`,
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
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_customer_master_login_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'LG_CODE', 'LG_NAME'])
    df_row14 = talend_schema(df_row14, [('BASE_TABLE_ID', 'BigDecimal'), ('LG_CODE', 'String'), ('LG_NAME', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row2.POLI_ID")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row7.BASE_TABLE_ID")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row14.BASE_TABLE_ID")), 'left')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['POL_POLICY_ENROLLMENTS_BV_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.pol_policy_enrollments_bv_id")).eqNullSafe(F.col("row15.POL_POLICY_ENROLLMENTS_BV_ID")), 'left')
    df_out1 = _m.select(
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_no").alias('application_no'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row2.membership_id").alias('membership_id'),
    F.col("row2.member_no").alias('member_no'),
    F.col("row2.customer_id").alias('customer_id'),
    F.col("row2.age").alias('age'),
    F.col("row2.is_proposer").alias('is_proposer'),
    F.col("row2.title").alias('title'),
    F.col("row2.name").alias('name'),
    F.col("row2.first_name").alias('first_name'),
    F.col("row2.middle_name").alias('middle_name'),
    F.col("row2.last_name").alias('last_name'),
    F.col("row2.dob").alias('dob'),
    F.col("row2.gender").alias('gender'),
    F.col("row2.height").alias('height'),
    F.col("row2.weight").alias('weight'),
    F.col("row2.nationality").alias('nationality'),
    F.col("row2.mobile_number").alias('mobile_number'),
    F.col("row2.email_id").alias('email_id'),
    F.col("row2.annual_income").alias('annual_income'),
    F.col("row2.occupation").alias('occupation'),
    F.col("row2.education_details").alias('education_details'),
    F.col("row2.citizenship").alias('citizenship'),
    F.col("row2.pep").alias('pep'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.application_no").alias('application_form_id'),
    F.when((~ISNULL(F.col("row14.LG_NAME"))), F.col("row14.LG_NAME")).otherwise(F.lit('')).alias('partner_fls_name'),
    F.col("row1.payer_relationship_with_proposer").alias('payer_relationship_with_proposer'),
    F.col("row2.is_proposer_insured").alias('is_proposer_insured'),
    F.lit('NA').alias('premium_paid_by'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row15.relationship_with_proposer").alias('relationship_with_proposer'),
    F.col("row1.update_date").alias('upd_date'),
    F.col("row1.create_date").alias('create_date'),
    F.lit('NA').alias('entity_id'),
    F.lit('NA').alias('certificate_number')
)
    # --- tPostgresqlOutput tDBOutput_2 (customer_master_login)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("cont_no").alias("cont_no"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("age").alias("age"), F.col("is_proposer").alias("is_proposer"), F.col("title").alias("title"), F.col("name").alias("name"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("dob").alias("dob"), F.col("gender").alias("gender"), F.col("height").alias("height"), F.col("weight").alias("weight"), F.col("nationality").alias("nationality"), F.col("mobile_number").alias("mobile_number"), F.col("email_id").alias("email_id"), F.col("annual_income").alias("annual_income"), F.col("occupation").alias("occupation"), F.col("education_details").alias("education_details"), F.col("citizenship").alias("citizenship"), F.col("pep").alias("pep"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("application_form_id").alias("application_form_id"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("payer_relationship_with_proposer").alias("payer_relationship_with_proposer"), F.col("is_proposer_insured").alias("is_proposer_insured"), F.col("premium_paid_by").alias("premium_paid_by"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("upd_date").alias("upd_date"), F.col("create_date").alias("create_date"), F.col("entity_id").alias("entity_id"), F.col("certificate_number").alias("certificate_number")), _t, 'INSERT')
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
    globalMap['recordCount'] = globalMap.get('tDBOutput_12_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_12_NB_LINE_UPDATED')

def sj_tDBInput_26():
    """Talend subjob starting at tDBInput_26."""
    globalMap["__current_component"] = 'tDBInput_26'
    # --- tPostgresqlInput tDBInput_26
    df_row22 = by_position(read_sql(f"""
SELECT
  `ID` AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
WHERE
  is_deleted = 'N' AND etl_update_date >= '{context.last_load_date}'
UNION
SELECT
  b.`ID` AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS b
  ON a.`POLI_ID` = b.`ID` AND b.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
UNION
SELECT
  p.`ID` AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS rel
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS ph
  ON rel.`ID` = ph.`RELA_ID_PERS` AND ph.is_deleted = 'N'
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
  ON ph.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
WHERE
  rel.is_deleted = 'N' AND rel.etl_update_date >= '{context.last_load_date}'
UNION
SELECT
  b.`ID` AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS b
  ON a.`POLI_ID` = b.`ID` AND b.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
UNION
SELECT
  b.`ID` AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS b
  ON a.`BASE_TABLE_ID` = b.`ID` AND b.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
UNION
SELECT
  p.`ID` AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS a
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS b
  ON b.`INSE_ID` = a.`ID` AND b.is_deleted = 'N'
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
  ON b.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
UNION
SELECT
  b.`ID` AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_PAYMENTDETAILS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS b
  ON a.`BASE_TABLE_ID` = b.`ID` AND b.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
UNION
/* Branch 8: Banca detail change → policy */
SELECT
  b.`ID` AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS b
  ON a.`BASE_TABLE_ID` = b.`ID` AND b.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
UNION
/* Branch 9: Enrollment insurance class change → policy */
SELECT
  p.`ID` AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POL_ENROLL_INS_CLASSES_BV AS a
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS b
  ON a.`POEN_ID` = b.`ID` AND b.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
  ON b.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
UNION
/* Branch 10: Member enrollment status change → policy */
SELECT
  p.`ID` AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV AS a
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS b
  ON a.`BASE_TABLE_ID` = b.`ID` AND b.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
  ON b.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
"""), ['base_id'])
    df_row22 = talend_schema(df_row22, [('base_id', 'BigDecimal')])
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_customer_master_login_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("base_id").alias("base_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_5()  # SUBJOB_OK tDBInput_26 -> tDBInput_5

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
    'POL_POLICYHOLDERS_BV',
    'REL_RELATIONS_BV',
    'POL_POLICY_ENROLLMENTS_BV',
    'OHI_INSURABLE_ENTITIES_BV',
    'POL_POLICIES_DR_AGENTDETAILS_BV',
    'POL_POLICIES_DR_BANCADETAIL_BV'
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

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_12 (POL_INSURABLE_CLASSES_BV)
    df_row16 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    b.`ID` AS `POL_POLICY_ENROLLMENTS_BV_ID`,
    a.`CODE`,
    b.`POLI_ID`,
    PICC.`CODE` AS relationship_with_proposer,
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
    AND b.`POLI_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_customer_master_login_incremental_id
    )
) AS t
WHERE
  t.`RN` = 1
"""), ['POL_POLICY_ENROLLMENTS_BV_ID', 'CODE', 'POLI_ID', 'relationship_with_proposer', 'RN'])
    df_row16 = talend_schema(df_row16, [('POL_POLICY_ENROLLMENTS_BV_ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('POLI_ID', 'BigDecimal'), ('relationship_with_proposer', 'String'), ('RN', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_5 (POL_POLICIES_BV)
    df_row8 = by_position(read_sql(f"""
WITH `POL_POLICY_ENROLLMENTS_BV` AS (
  SELECT DISTINCT
    a.`POLI_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
  INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS b
    ON a.`INSE_ID` = b.`ID` AND b.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N'
    AND a.`POLI_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_customer_master_login_incremental_id
    )
), `POL_POLICIES_BASE` /* AND \"STATUS\" = 'APPROVED' */ AS (
  SELECT
    *,
    CASE
      WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
      THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
      ELSE CAST(`APPLICATION_ID` AS STRING)
    END AS `DERIVED_APPLICATION_ID`,
    ROW_NUMBER() OVER (
      PARTITION BY CASE
        WHEN CAST(COALESCE(NULLIF(TRIM(`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
        THEN CAST(`APPLICATION_ID` AS STRING) || '_' || CAST(`RENEWAL_VERSION` AS STRING)
        ELSE CAST(`APPLICATION_ID` AS STRING)
      END
      ORDER BY `VERSION` DESC NULLS FIRST
    ) AS `ANCHOR_RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N'
)
SELECT
  *
FROM (
  SELECT
    a.`ID`,
    CAST(a.`CODE` AS STRING) AS cont_no,
    a.`DERIVED_APPLICATION_ID` AS application_id,
    CAST(a.`APPLICATION_ID` AS STRING) AS application_no,
    a.`LAST_UPDATED_DATE` AS upd_datetime_src,
    a.`CREATION_DATE` AS create_datetime_src,
    DR.`PAYER_RELATIONSHIP` AS payer_relationship_with_proposer,
    a.`CREATION_DATE` AS create_date,
    a.`LAST_UPDATED_DATE` AS update_date,
    a.`etl_update_date` AS replicationdatetime,
    a.`ANCHOR_RN` AS `RN`
  FROM `POL_POLICIES_BASE` AS a
  INNER JOIN `POL_POLICY_ENROLLMENTS_BV` AS b
    ON a.`ID` = b.`POLI_ID`
  INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_PAYMENTDETAILS_BV AS DR
    ON a.`ID` = DR.`BASE_TABLE_ID` AND DR.is_deleted = 'N'
  WHERE
    a.`ANCHOR_RN` = 1
    AND NOT CAST(a.`APPLICATION_ID` AS STRING) IN ('99999999999999', '81101598135')
    AND NOT a.`APPLICATION_ID` IN (
      SELECT
        `APPLICATION_ID`
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
      WHERE
        is_deleted = 'N' AND `ADULTS_COVERED` IS NULL AND `CHILD_COVERED` IS NULL
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['ID', 'cont_no', 'application_id', 'application_no', 'upd_datetime_src', 'create_datetime_src', 'payer_relationship_with_proposer', 'create_date', 'update_date', 'replicationdatetime', 'RN'])
    df_row8 = talend_schema(df_row8, [('ID', 'BigDecimal'), ('cont_no', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('upd_datetime_src', 'Date'), ('create_datetime_src', 'Date'), ('payer_relationship_with_proposer', 'String'), ('create_date', 'Date'), ('update_date', 'Date'), ('replicationdatetime', 'Date'), ('RN', 'Long')])
    # --- tPostgresqlInput tDBInput_6 (POLICYHOLDERS_BV)
    df_row11 = by_position(read_sql(f"""
SELECT
  a.`POLI_ID`,
  CAST(b.`CODE` AS STRING) AS membership_id,
  CAST(b.`CODE` AS STRING) AS member_no,
  CAST(b.`CODE` AS STRING) AS customer_id,
  CAST(a.`AGE` AS DECIMAL) AS age,
  CASE WHEN c2.`ID` = d.`RELA_ID_PERS` THEN 'Yes' ELSE 'No' END AS is_proposer,
  c2.`INITIALS` AS title,
  CONCAT(
    COALESCE(c2.`FIRST_NAME`, ''),
    ' ',
    COALESCE(c2.`MIDDLE_NAME`, ''),
    ' ',
    COALESCE(c2.`NAME`, '')
  ) AS name,
  c2.`FIRST_NAME` AS first_name,
  c2.`MIDDLE_NAME` AS middle_name,
  c2.`NAME` AS last_name,
  c2.`DATE_OF_BIRTH` AS dob,
  c2.`GENDER` AS gender,
  CAST(c2.`INSURED_HEIGHT_INCH` AS STRING) AS height,
  CAST(c2.`INSURED_WEIGHT` AS DECIMAL) AS weight,
  c2.`NATIONALITY_DESCR` AS nationality,
  COALESCE(c2.`PHONE_NUMBER_MOBILE`, c1.`PHONE_NUMBER_MOBILE`) AS mobile_number,
  COALESCE(c2.`EMAIL_ADDRESS_1`, c1.`EMAIL_ADDRESS_1`) AS email_id,
  CAST(c2.`MB_GROSS_ANNUAL_INCOME` AS DECIMAL) AS annual_income,
  c2.`OCCUPATION_DESCR` AS occupation,
  c2.`EDUCATIONAL_QUALIFICATION_DESCR` AS education_details,
  c2.`CITIZENSHIP_COUNTRY_DESCR` AS citizenship,
  c2.`IS_PEP` AS pep,
  CASE WHEN c2.`ID` = d.`RELA_ID_PERS` THEN 'Y' ELSE 'N' END AS is_proposer_insured,
  a.`ID` AS pol_policy_enrollments_bv_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS d
  ON d.`POLI_ID` = a.`POLI_ID` AND d.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS b
  ON a.`INSE_ID` = b.`ID` AND b.is_deleted = 'N'
/* Priority 1: policyholder person */
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS c1
  ON c1.`ID` = d.`RELA_ID_PERS` AND c1.is_deleted = 'N' AND c1.`ID` <> '1191816799094'
/* Priority 2: insurable entity code */
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS c2
  ON c2.`CODE` = b.`CODE` AND c2.is_deleted = 'N' AND c2.`ID` <> '1191816799094'
WHERE
  a.is_deleted = 'N'
  AND a.`POLI_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_customer_master_login_incremental_id
  )
"""), ['POLI_ID', 'membership_id', 'member_no', 'customer_id', 'age', 'is_proposer', 'title', 'name', 'first_name', 'middle_name', 'last_name', 'dob', 'gender', 'height', 'weight', 'nationality', 'mobile_number', 'email_id', 'annual_income', 'occupation', 'education_details', 'citizenship', 'pep', 'is_proposer_insured', 'pol_policy_enrollments_bv_id'])
    df_row11 = talend_schema(df_row11, [('POLI_ID', 'BigDecimal'), ('membership_id', 'String'), ('member_no', 'String'), ('customer_id', 'String'), ('age', 'Integer'), ('is_proposer', 'String'), ('title', 'String'), ('name', 'String'), ('first_name', 'String'), ('middle_name', 'String'), ('last_name', 'String'), ('dob', 'Date'), ('gender', 'String'), ('height', 'String'), ('weight', 'BigDecimal'), ('nationality', 'String'), ('mobile_number', 'String'), ('email_id', 'String'), ('annual_income', 'BigDecimal'), ('occupation', 'String'), ('education_details', 'String'), ('citizenship', 'String'), ('pep', 'String'), ('is_proposer_insured', 'String'), ('pol_policy_enrollments_bv_id', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_7 (MAIN_AGENTDETAIL)
    df_row12 = by_position(read_sql(f"""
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
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_customer_master_login_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'AM_RM_CODE', 'AM_RM_NAME', 'TELESALES_CODE', 'TELESALES_NAME'])
    df_row12 = talend_schema(df_row12, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('AM_RM_CODE', 'String'), ('AM_RM_NAME', 'String'), ('TELESALES_CODE', 'String'), ('TELESALES_NAME', 'String')])
    # --- tPostgresqlInput tDBInput_8 (MAIN_BANCADET)
    df_row13 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `LG_CODE`,
  `LG_NAME`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `LG_CODE`,
    `LG_NAME`,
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
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_customer_master_login_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'LG_CODE', 'LG_NAME'])
    df_row13 = talend_schema(df_row13, [('BASE_TABLE_ID', 'BigDecimal'), ('LG_CODE', 'String'), ('LG_NAME', 'String')])
    # --- tMap tMap_3
    _m = df_row8.alias('row8')
    _lk = df_row11.alias('row11')
    _m = _m.join(_lk, (F.col("row8.ID")).eqNullSafe(F.col("row11.POLI_ID")), 'left')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.ID")).eqNullSafe(F.col("row12.BASE_TABLE_ID")), 'left')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.ID")).eqNullSafe(F.col("row13.BASE_TABLE_ID")), 'left')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['POL_POLICY_ENROLLMENTS_BV_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.pol_policy_enrollments_bv_id")).eqNullSafe(F.col("row16.POL_POLICY_ENROLLMENTS_BV_ID")), 'left')
    df_copyOfout1_0 = _m.select(
    F.col("row8.cont_no").alias('cont_no'),
    F.col("row8.application_id").alias('application_id'),
    F.col("row8.application_no").alias('application_no'),
    F.col("row8.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row8.create_datetime_src").alias('create_datetime_src'),
    F.when(ISNULL(F.col("row11.membership_id")), F.lit('NA')).otherwise(F.col("row11.membership_id")).alias('membership_id'),
    F.when(ISNULL(F.col("row11.member_no")), F.lit('NA')).otherwise(F.col("row11.member_no")).alias('member_no'),
    F.col("row11.customer_id").alias('customer_id'),
    F.col("row11.age").alias('age'),
    F.col("row11.is_proposer").alias('is_proposer'),
    F.col("row11.title").alias('title'),
    F.col("row11.name").alias('name'),
    F.col("row11.first_name").alias('first_name'),
    F.col("row11.middle_name").alias('middle_name'),
    F.col("row11.last_name").alias('last_name'),
    F.col("row11.dob").alias('dob'),
    F.col("row11.gender").alias('gender'),
    F.col("row11.height").alias('height'),
    F.col("row11.weight").alias('weight'),
    F.col("row11.nationality").alias('nationality'),
    F.col("row11.mobile_number").alias('mobile_number'),
    F.col("row11.email_id").alias('email_id'),
    F.col("row11.annual_income").alias('annual_income'),
    F.col("row11.occupation").alias('occupation'),
    F.col("row11.education_details").alias('education_details'),
    F.col("row11.citizenship").alias('citizenship'),
    F.col("row11.pep").alias('pep'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row8.application_id").alias('application_form_id'),
    F.when((~ISNULL(F.col("row13.LG_NAME"))), F.col("row13.LG_NAME")).otherwise(F.lit('')).alias('partner_fls_name'),
    F.col("row8.payer_relationship_with_proposer").alias('payer_relationship_with_proposer'),
    F.col("row11.is_proposer_insured").alias('is_proposer_insured'),
    F.lit('NA').alias('premium_paid_by'),
    F.col("row8.replicationdatetime").alias('replicationdatetime'),
    F.col("row16.relationship_with_proposer").alias('relationship_with_proposer'),
    F.col("row8.update_date").alias('upd_date'),
    F.col("row8.create_date").alias('create_date'),
    F.lit('NA').alias('entity_id'),
    F.lit('NA').alias('certificate_number')
)
    # --- tPostgresqlOutput tDBOutput_12 (customer_master_login)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1_0.select(F.col("cont_no").alias("cont_no"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("age").alias("age"), F.col("is_proposer").alias("is_proposer"), F.col("title").alias("title"), F.col("name").alias("name"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("dob").alias("dob"), F.col("gender").alias("gender"), F.col("height").alias("height"), F.col("weight").alias("weight"), F.col("nationality").alias("nationality"), F.col("mobile_number").alias("mobile_number"), F.col("email_id").alias("email_id"), F.col("annual_income").alias("annual_income"), F.col("occupation").alias("occupation"), F.col("education_details").alias("education_details"), F.col("citizenship").alias("citizenship"), F.col("pep").alias("pep"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("application_form_id").alias("application_form_id"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("payer_relationship_with_proposer").alias("payer_relationship_with_proposer"), F.col("is_proposer_insured").alias("is_proposer_insured"), F.col("premium_paid_by").alias("premium_paid_by"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("upd_date").alias("upd_date"), F.col("create_date").alias("create_date"), F.col("entity_id").alias("entity_id"), F.col("certificate_number").alias("certificate_number")), _t, 'UPDATE_OR_INSERT', keys=['application_id', 'membership_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    sj_tDBInput_10()  # SUBJOB_OK tDBInput_5 -> tDBInput_10

def sj_tDBInput_10():
    """Talend subjob starting at tDBInput_10."""
    globalMap["__current_component"] = 'tDBInput_10'
    # --- tPostgresqlInput tDBInput_10 (POL_POLICIES_BV)
    # REVIEW: LIMIT without ORDER BY in a subquery/CTE - which row is kept is arbitrary (Postgres and Spark may pick different rows when several match)
    df_row17 = by_position(read_sql(f"""
WITH `POL_POLICY_ENROLLMENTS_INCR` AS (
  SELECT DISTINCT
    a.`POLI_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
  INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS b
    ON a.`INSE_ID` = b.`ID` AND b.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N'
    AND a.`POLI_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_customer_master_login_incremental_id
    )
), `POL_POLICIES_BASE` /* AND \"STATUS\" = 'APPROVED' */ AS (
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
), `POL_POLICIES_RANKED` AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY `DERIVED_APPLICATION_ID` ORDER BY `VERSION` DESC NULLS FIRST) AS `ANCHOR_RN`
  FROM `POL_POLICIES_BASE`
)
SELECT
  *
FROM (
  SELECT
    a.`ID`,
    a.`CREATION_DATE` AS create_date,
    a.`LAST_UPDATED_DATE` AS update_date,
    a.`DERIVED_APPLICATION_ID` AS application_form_id,
    c.`INITIALS` AS title,
    CAST(a.`POLICY_NUMBER` AS STRING),
    c.`OCCUPATION_DESCR`,
    CAST(c.`CODE` AS STRING) AS customer_id,
    CAST(c.`CODE` AS STRING) AS membership_id,
    CAST(c.`CODE` AS STRING) AS member_no,
    CAST(a.`CODE` AS STRING) AS cont_no,
    CONCAT(
      COALESCE(c.`FIRST_NAME`, ''),
      ' ',
      COALESCE(c.`MIDDLE_NAME`, ''),
      ' ',
      COALESCE(c.`NAME`, '')
    ) AS cust_name,
    c.`FIRST_NAME`,
    c.`MIDDLE_NAME`,
    c.`NAME` AS last_name,
    c.`DATE_OF_BIRTH` AS cust_dob,
    CAST(EXTRACT(YEAR FROM AGE(CURRENT_DATE, c.`DATE_OF_BIRTH`)) AS INT) AS age,
    c.`CREATION_DATE` AS creation_date_src,
    a.`LAST_UPDATED_DATE` AS updation_date_src,
    a.`etl_update_date` AS replicationdatetime,
    CAST(c.`INSURED_HEIGHT_INCH` AS STRING) AS height,
    CAST(c.`INSURED_WEIGHT` AS DECIMAL) AS weight,
    c.`NATIONALITY_DESCR` AS nationality,
    c.`PHONE_NUMBER_MOBILE` AS mobile_number,
    c.`EMAIL_ADDRESS_1` AS email_id,
    CAST(c.`MB_GROSS_ANNUAL_INCOME` AS DECIMAL) AS annual_income,
    c.`OCCUPATION_DESCR` AS occupation,
    c.`EDUCATIONAL_QUALIFICATION_DESCR` AS education_details,
    c.`CITIZENSHIP_COUNTRY_DESCR` AS citizenship,
    c.`IS_PEP` AS pep,
    c.`PHONE_NUMBER_MOBILE` AS alternate_number2,
    c.`PHONE_NUMBER_BUSINESS` AS landline_no,
    c.`PHONE_NUMBER_PRIVATE` AS alternate_no_1,
    c.`PAN_NUMBER` AS pan_no,
    c.`AADHAR_NUMBER` AS aadhar_no,
    d.`ADDITIONAL_PART_1` AS corr_caddr1,
    d.`ADDITIONAL_PART_2` AS corr_caddr2,
    d.`ADDITIONAL_PART_3` AS corr_caddr3,
    d.`ADDITIONAL_PART_4` AS corr_caddr4,
    CAST(d.`PINCODE_ADDRESS` AS STRING) AS corr_cpin_code,
    d.`CITY` AS corr_ccity_code,
    d.`PINCODE_ADDRESS_DESCR` AS corr_cstate_code,
    c.`GENDER` AS sex,
    d.`PINCODE_ADDRESS_DESCR` AS state,
    'Yes' AS is_proposer,
    CASE
      WHEN NOT EXISTS(
        SELECT
          1
        FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS pe
        JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS e
          ON pe.`INSE_ID` = e.`ID` AND e.is_deleted = 'N'
        WHERE
          pe.`POLI_ID` = a.`ID` AND pe.is_deleted = 'N' AND e.`CODE` = c.`CODE`
      )
      THEN 'N'
      ELSE 'Y'
    END AS is_proposer_insured,
    banca.`LG_NAME` AS partner_fls_name,
    a.`ANCHOR_RN` AS `RN`
  FROM `POL_POLICIES_RANKED` AS a
  INNER JOIN `POL_POLICY_ENROLLMENTS_INCR` AS incr
    ON a.`ID` = incr.`POLI_ID`
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS b
    ON a.`ID` = b.`POLI_ID` AND b.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS c
    ON b.`RELA_ID_PERS` = c.`ID` AND c.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_ADDRESSES_BV AS d
    ON d.`RELA_ID` = c.`ID`
    AND d.is_deleted = 'N'
    AND d.`ADTY_ID` = (
      SELECT
        `ID`
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_ADDRESS_TYPES_BV
      WHERE
        `CODE` = 'CURRENT' AND is_deleted = 'N'
      LIMIT 1
    )
  LEFT JOIN (
    SELECT
      `BASE_TABLE_ID`,
      `LG_CODE`,
      `LG_NAME`
    FROM (
      SELECT
        `BASE_TABLE_ID`,
        `LG_CODE`,
        `LG_NAME`,
        ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV
      WHERE
        (
          CAST(`END_DATE` AS DATE) IS NULL OR CURRENT_DATE <= CAST(`END_DATE` AS DATE)
        )
        AND is_deleted = 'N'
    ) AS `BANCA_DEDUP`
    WHERE
      `RN` = 1
  ) AS banca
    ON banca.`BASE_TABLE_ID` = a.`ID`
  WHERE
    a.`ANCHOR_RN` = 1
    AND NOT CAST(a.`APPLICATION_ID` AS STRING) IN ('99999999999999', '81101598135')
    AND NOT a.`APPLICATION_ID` IN (
      SELECT
        `APPLICATION_ID`
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
      WHERE
        is_deleted = 'N' AND `ADULTS_COVERED` IS NULL AND `CHILD_COVERED` IS NULL
    )
    AND NOT EXISTS(
      SELECT
        1
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS pe
      JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS e
        ON pe.`INSE_ID` = e.`ID` AND e.is_deleted = 'N'
      WHERE
        pe.`POLI_ID` = a.`ID` AND pe.is_deleted = 'N' AND e.`CODE` = c.`CODE`
    )
) AS AB
WHERE
  `RN` = 1 AND membership_id IS NOT NULL
"""), ['ID', 'create_date', 'update_date', 'application_form_id', 'title', 'POLICY_NUMBER', 'OCCUPATION_DESCR', 'customer_id', 'membership_id', 'member_no', 'cont_no', 'cust_name', 'FIRST_NAME', 'MIDDLE_NAME', 'last_name', 'cust_dob', 'age', 'creation_date_src', 'updation_date_src', 'replicationdatetime', 'height', 'weight', 'nationality', 'mobile_number', 'email_id', 'annual_income', 'occupation', 'education_details', 'citizenship', 'pep', 'alternate_number2', 'landline_no', 'alternate_no_1', 'pan_no', 'aadhar_no', 'corr_caddr1', 'corr_caddr2', 'corr_caddr3', 'corr_caddr4', 'corr_cpin_code', 'corr_ccity_code', 'corr_cstate_code', 'sex', 'state', 'is_proposer', 'is_proposer_insured', 'partner_fls_name', 'RN'])
    df_row17 = talend_schema(df_row17, [('ID', 'BigDecimal'), ('create_date', 'Date'), ('update_date', 'Date'), ('application_form_id', 'String'), ('title', 'String'), ('POLICY_NUMBER', 'String'), ('OCCUPATION_DESCR', 'String'), ('customer_id', 'String'), ('membership_id', 'String'), ('member_no', 'String'), ('cont_no', 'String'), ('cust_name', 'String'), ('FIRST_NAME', 'String'), ('MIDDLE_NAME', 'String'), ('last_name', 'String'), ('cust_dob', 'Date'), ('age', 'BigDecimal'), ('creation_date_src', 'Date'), ('updation_date_src', 'Date'), ('replicationdatetime', 'Date'), ('height', 'String'), ('weight', 'BigDecimal'), ('nationality', 'String'), ('mobile_number', 'String'), ('email_id', 'String'), ('annual_income', 'BigDecimal'), ('occupation', 'String'), ('education_details', 'String'), ('citizenship', 'String'), ('pep', 'String'), ('alternate_number2', 'String'), ('landline_no', 'String'), ('alternate_no_1', 'String'), ('pan_no', 'String'), ('aadhar_no', 'String'), ('corr_caddr1', 'String'), ('corr_caddr2', 'String'), ('corr_caddr3', 'String'), ('corr_caddr4', 'String'), ('corr_cpin_code', 'String'), ('corr_ccity_code', 'String'), ('corr_cstate_code', 'String'), ('sex', 'String'), ('state', 'String'), ('is_proposer', 'String'), ('is_proposer_insured', 'String'), ('partner_fls_name', 'String'), ('RN', 'BigDecimal')])
    # --- tMap tMap_4
    _m = df_row17.alias('row17')
    df_out55 = _m.select(
    F.lit('NA').alias('entity_id'),
    F.col("row17.title").alias('title'),
    F.col("row17.cust_name").alias('name'),
    F.col("row17.FIRST_NAME").alias('first_name'),
    F.col("row17.MIDDLE_NAME").alias('middle_name'),
    F.col("row17.last_name").alias('last_name'),
    F.col("row17.cust_dob").alias('dob'),
    F.col("row17.age").alias('age'),
    F.col("row17.sex").alias('gender'),
    F.col("row17.height").alias('height'),
    F.col("row17.weight").alias('weight'),
    F.col("row17.nationality").alias('nationality'),
    F.col("row17.landline_no").alias('landlinenumber'),
    F.col("row17.mobile_number").alias('mobile_number'),
    F.col("row17.email_id").alias('email_id'),
    F.lit('NA').alias('certificate_number'),
    F.col("row17.alternate_no_1").alias('alternate_number1'),
    F.col("row17.annual_income").alias('annual_income'),
    F.col("row17.occupation").alias('occupation'),
    F.lit('NA').alias('marital_status'),
    F.col("row17.education_details").alias('education_details'),
    F.col("row17.citizenship").alias('citizenship'),
    F.col("row17.pep").alias('pep'),
    F.col("row17.alternate_number2").alias('alternate_number2'),
    F.col("row17.membership_id").alias('membership_id'),
    F.col("row17.member_no").alias('member_no'),
    F.col("row17.customer_id").alias('customer_id'),
    F.col("row17.is_proposer").alias('is_proposer'),
    F.col("row17.is_proposer_insured").alias('is_proposer_insured'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row17.cont_no").alias('cont_no'),
    F.lit('SELF').alias('payer_relationship_with_proposer'),
    F.col("row17.application_form_id").alias('application_form_id'),
    F.col("row17.application_form_id").alias('application_id'),
    F.when((~ISNULL(F.col("row17.partner_fls_name"))), F.col("row17.partner_fls_name")).otherwise(F.lit('')).alias('partner_fls_name'),
    F.col("row17.create_date").alias('create_date'),
    F.col("row17.update_date").alias('upd_date'),
    F.lit('SELF').alias('relationship_with_proposer'),
    F.col("row17.creation_date_src").alias('create_datetime_src'),
    F.col("row17.creation_date_src").alias('upd_datetime_src'),
    F.col("row17.replicationdatetime").alias('replicationdatetime'),
    F.col("row17.application_form_id").alias('application_no'),
    F.lit('NA').alias('premium_paid_by')
)
    # --- tPostgresqlOutput tDBOutput_10 (customer_master_login)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_out55.select(F.col("entity_id").alias("entity_id"), F.col("title").alias("title"), F.col("name").alias("name"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("gender").alias("gender"), F.col("height").alias("height"), F.col("weight").alias("weight"), F.col("nationality").alias("nationality"), F.col("landlinenumber").alias("landlinenumber"), F.col("mobile_number").alias("mobile_number"), F.col("email_id").alias("email_id"), F.col("certificate_number").alias("certificate_number"), F.col("alternate_number1").alias("alternate_number1"), F.col("annual_income").alias("annual_income"), F.col("occupation").alias("occupation"), F.col("marital_status").alias("marital_status"), F.col("education_details").alias("education_details"), F.col("citizenship").alias("citizenship"), F.col("pep").alias("pep"), F.col("alternate_number2").alias("alternate_number2"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("is_proposer").alias("is_proposer"), F.col("is_proposer_insured").alias("is_proposer_insured"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("cont_no").alias("cont_no"), F.col("payer_relationship_with_proposer").alias("payer_relationship_with_proposer"), F.col("application_form_id").alias("application_form_id"), F.col("application_id").alias("application_id"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("application_no").alias("application_no"), F.col("premium_paid_by").alias("premium_paid_by")), _t, 'UPDATE_OR_INSERT', keys=['membership_id', 'source_application', 'application_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    sj_tDBInput_14()  # SUBJOB_OK tDBInput_10 -> tDBInput_14

def sj_tDBInput_14():
    """Talend subjob starting at tDBInput_14."""
    globalMap["__current_component"] = 'tDBInput_14'
    # --- tPostgresqlInput tDBInput_14 (POL_POLICIES_BV)
    df_row19 = by_position(read_sql(f"""
WITH `POL_POLICIES_BASE` /* AND \"STATUS\" = 'APPROVED' */ AS (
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
), `POL_POLICIES_RANKED` AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY `DERIVED_APPLICATION_ID` ORDER BY `VERSION` DESC NULLS FIRST) AS `ANCHOR_RN`
  FROM `POL_POLICIES_BASE`
)
SELECT
  *
FROM (
  SELECT
    a.`DERIVED_APPLICATION_ID` AS application_id,
    CAST(c.`CODE` AS STRING) AS customer_id,
    a.`ANCHOR_RN` AS `RN`
  FROM `POL_POLICIES_RANKED` AS a
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS b
    ON a.`ID` = b.`POLI_ID` AND b.is_deleted = 'N'
  LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS c
    ON b.`RELA_ID_PERS` = c.`ID` AND c.is_deleted = 'N'
  WHERE
    a.`ANCHOR_RN` = 1
    AND NOT CAST(a.`APPLICATION_ID` AS STRING) IN ('99999999999999', '81101598135')
    AND a.`ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_customer_master_login_incremental_id
    )
) AS t
WHERE
  t.`RN` = 1
"""), ['application_id', 'customer_id', 'RN'])
    df_row19 = talend_schema(df_row19, [('application_id', 'String'), ('customer_id', 'String'), ('RN', 'BigDecimal')])
    # --- tMap tMap_5
    _m = df_row19.alias('row19')
    df_out33 = _m.select(
    F.col("row19.customer_id").alias('customer_id'),
    F.col("row19.application_id").alias('application_id'),
    F.lit('OHI').alias('source_application')
)
    # --- tPostgresqlOutput tDBOutput_11 (customer_master_login)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_out33.select(F.col("customer_id").alias("customer_id"), F.col("application_id").alias("application_id"), F.col("source_application").alias("source_application")), _t, 'UPDATE', keys=['application_id', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v

def sj_tDBOutput_8():
    """Talend subjob starting at tDBOutput_8."""
    globalMap["__current_component"] = 'tDBOutput_8'
    # --- tPostgresqlOutput tDBOutput_8 (customer_master_login)
    # tPostgresqlOutput tDBOutput_8 is deactivated in Talend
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
