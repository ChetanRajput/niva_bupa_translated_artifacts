# Databricks notebook source
# Translated from Talend job financialreceipt_ohi 1.1 (OHI JOBS/financialreceipt_ohi/process/financialreceipt_ohi_1.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'financialreceipt_ohi'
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
 'targetdbmainschema': 'cur_finance',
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
 'target_table_name': 'financialreceipt',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_financialreceipt_ohi.csv"',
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
) AS ab /* select '2026-04-10 00:00:00' as last_load_date */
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
    # --- tPostgresqlInput tDBInput_3 (PAYMENTDETAILS_BV)
    df_row7 = by_position(read_sql(f"""
WITH latest_policy AS (
  SELECT
    `ID`,
    `APPLICATION_ID`
  FROM (
    SELECT
      `ID` AS `ID`,
      `APPLICATION_ID` AS `APPLICATION_ID`,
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
)
SELECT
  CAST(a.`APPLICATION_ID` AS STRING),
  b.`PAID_BY`
FROM latest_policy AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_PAYMENTDETAILS_BV AS b
  ON a.`ID` = b.`BASE_TABLE_ID` AND b.is_deleted = 'N'
"""), ['APPLICATION_ID', 'PAID_BY'])
    df_row7 = talend_schema(df_row7, [('APPLICATION_ID', 'String'), ('PAID_BY', 'String')])
    # --- tPostgresqlInput tDBInput_4 (FIN_REGISTRATIONS_BV)
    df_row1 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    CAST(a.`APPLICATION_ID` AS STRING) AS application_number,
    a.`TRANSACTION_DATE` AS transaction_date,
    a.`RECEIPT_NUMBER` AS receipt_id,
    a.`TRANSACTION_DATE` AS receipt_date,
    a.`MODE_OF_PAYMENT_DESCR` AS mode_of_payment,
    a.`PAN_NUMBER` AS pannumber,
    a.`AMOUNT` AS receipt_amount, /* ,a.\"BANK_IDENTIFIER_CODE\"::numeric as bankid */
    CAST(a.`BANK_ACCOUNT_NUMBER` AS STRING) AS account_no,
    CAST(a.`PAYMENT_BRANCH` AS STRING) AS bankbranch,
    a.`CARD_NO` AS cardno,
    a.`BUSINESS_TYPE` AS business_type,
    a.`PAPER_REMITTANCE_CODE` AS transaction_ref_num,
    a.`CREATION_DATE` AS create_datetime_src,
    a.`LAST_UPDATED_DATE` AS upd_datetime_src,
    CAST(TO_TIMESTAMP(a.`RTF_DATE_TIME`, 'd-M-yy H:m:s') AS TIMESTAMP) AS cheque_date, /* ,a.\"REGISTRATION_SUB_STATUS\" as status */
    a.`CREATED_BY` AS userid, /* ,a.\"CARD_TYPE_DESCR\"	as cardtypeid */
    ROW_NUMBER() OVER (
      PARTITION BY a.`APPLICATION_ID`, a.`RECEIPT_NUMBER`
      ORDER BY a.`LAST_UPDATED_DATE` DESC NULLS FIRST
    ) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_REGISTRATIONS_BV AS a
  WHERE
    a.is_deleted = 'N'
    AND a.`RECEIPT_NUMBER` IS NOT NULL
    AND a.`APPLICATION_ID` IS NOT NULL
) AS an
WHERE
  `RN` = 1
"""), ['application_number', 'transaction_date', 'receipt_id', 'receipt_date', 'mode_of_payment', 'pannumber', 'receipt_amount', 'account_no', 'bankbranch', 'cardno', 'business_type', 'transaction_ref_num', 'create_datetime_src', 'upd_datetime_src', 'cheque_date', 'userid'])
    df_row1 = talend_schema(df_row1, [('application_number', 'String'), ('transaction_date', 'Date'), ('receipt_id', 'String'), ('receipt_date', 'Date'), ('mode_of_payment', 'String'), ('pannumber', 'String'), ('receipt_amount', 'BigDecimal'), ('account_no', 'String'), ('bankbranch', 'String'), ('cardno', 'String'), ('business_type', 'String'), ('transaction_ref_num', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('cheque_date', 'Date'), ('userid', 'BigDecimal')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_number")).eqNullSafe(F.col("row7.APPLICATION_ID")), 'left')
    df_out1 = _m.select(
    F.col("row1.transaction_date").alias('transaction_date'),
    F.col("row1.receipt_id").alias('receipt_id'),
    F.col("row1.receipt_date").alias('receipt_date'),
    F.col("row1.mode_of_payment").alias('mode_of_payment'),
    F.col("row1.pannumber").alias('pannumber'),
    F.col("row1.receipt_amount").alias('receipt_amount'),
    F.col("row1.account_no").alias('account_no'),
    F.col("row1.bankbranch").alias('bankbranch'),
    F.col("row1.cardno").alias('cardno'),
    F.col("row1.business_type").alias('business_type'),
    F.col("row1.transaction_ref_num").alias('transaction_ref_num'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.cheque_date").alias('cheque_date'),
    F.col("row1.userid").alias('userid'),
    F.col("row1.transaction_ref_num").alias('instrumentno'),
    F.col("row1.mode_of_payment").alias('instrumenttype'),
    F.col("row1.application_number").alias('application_number'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('data_source'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('NA').alias('certificate_number'),
    F.col("row1.business_type").alias('collectionfor'),
    F.col("row7.PAID_BY").alias('payername')
)
    # --- tPostgresqlOutput tDBOutput_2 (financialreceipt)
    _t = f"nivabupa_{env}_finance_catalog.nivabupa_finance_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("transaction_date").alias("transaction_date"), F.col("receipt_id").alias("receipt_id"), F.col("receipt_date").alias("receipt_date"), F.col("mode_of_payment").alias("mode_of_payment"), F.col("pannumber").alias("pannumber"), F.col("receipt_amount").alias("receipt_amount"), F.col("account_no").alias("account_no"), F.col("bankbranch").alias("bankbranch"), F.col("cardno").alias("cardno"), F.col("business_type").alias("business_type"), F.col("transaction_ref_num").alias("transaction_ref_num"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("cheque_date").alias("cheque_date"), F.col("userid").alias("userid"), F.col("instrumentno").alias("instrumentno"), F.col("instrumenttype").alias("instrumenttype"), F.col("application_number").alias("application_number"), F.col("deletion_status").alias("deletion_status"), F.col("data_source").alias("data_source"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("certificate_number").alias("certificate_number"), F.col("collectionfor").alias("collectionfor"), F.col("payername").alias("payername")), _t, 'INSERT')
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
SELECT
  CAST(`ID` AS STRING) AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_REGISTRATIONS_BV
WHERE
  is_deleted = 'N' AND etl_update_date >= '{context.last_load_date}'
UNION
SELECT DISTINCT
  CAST(b.`ID` AS STRING) AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS a
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_REGISTRATIONS_BV AS b
  ON a.`APPLICATION_ID` = b.`APPLICATION_ID` AND b.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
UNION
SELECT DISTINCT
  CAST(b.`ID` AS STRING) AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_PAYMENTDETAILS_BV AS a
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS c
  ON a.`BASE_TABLE_ID` = c.`ID` AND c.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_REGISTRATIONS_BV AS b
  ON c.`APPLICATION_ID` = b.`APPLICATION_ID` AND b.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
"""), ['base_id'])
    df_row22 = talend_schema(df_row22, [('base_id', 'String')])
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_financialreceipt_incremental_id"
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
  AND t_table_name IN ('FIN_REGISTRATIONS_BV')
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
    # --- tPostgresqlInput tDBInput_2 (FIN_REGISTRATIONS_BV)
    df_row2 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    CAST(a.`APPLICATION_ID` AS STRING) AS application_number,
    a.`TRANSACTION_DATE` AS transaction_date,
    a.`RECEIPT_NUMBER` AS receipt_id,
    a.`TRANSACTION_DATE` AS receipt_date,
    a.`MODE_OF_PAYMENT_DESCR` AS mode_of_payment,
    a.`PAN_NUMBER` AS pannumber,
    a.`AMOUNT` AS receipt_amount, /* ,a.\"BANK_IDENTIFIER_CODE\"::numeric as bankid */
    CAST(a.`BANK_ACCOUNT_NUMBER` AS STRING) AS account_no,
    CAST(a.`PAYMENT_BRANCH` AS STRING) AS bankbranch,
    a.`CARD_NO` AS cardno,
    a.`BUSINESS_TYPE` AS business_type,
    a.`PAPER_REMITTANCE_CODE` AS transaction_ref_num,
    a.`CREATION_DATE` AS create_datetime_src,
    a.`LAST_UPDATED_DATE` AS upd_datetime_src,
    CAST(TO_TIMESTAMP(a.`RTF_DATE_TIME`, 'd-M-yy H:m:s') AS TIMESTAMP) AS cheque_date, /* ,a.\"REGISTRATION_SUB_STATUS\" as status */
    a.`CREATED_BY` AS userid, /* ,a.\"CARD_TYPE_DESCR\"	as cardtypeid */
    ROW_NUMBER() OVER (
      PARTITION BY a.`APPLICATION_ID`, a.`RECEIPT_NUMBER`
      ORDER BY a.`LAST_UPDATED_DATE` DESC NULLS FIRST
    ) AS `RN`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_REGISTRATIONS_BV AS a
  WHERE
    a.is_deleted = 'N'
    AND a.`CODE_TYPE` = 'BILL'
    AND /* and a.\"CODE\" like 'LN%'	*/ a.`APPLICATION_ID` IS NOT NULL
    AND a.`RECEIPT_NUMBER` IS NOT NULL
    AND CAST(a.`ID` AS STRING) IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_financialreceipt_incremental_id
    )
) AS an
WHERE
  `RN` = 1 /* LIMIT 50 */
"""), ['application_number', 'transaction_date', 'receipt_id', 'receipt_date', 'mode_of_payment', 'pannumber', 'receipt_amount', 'account_no', 'bankbranch', 'cardno', 'business_type', 'transaction_ref_num', 'create_datetime_src', 'upd_datetime_src', 'cheque_date', 'userid'])
    df_row2 = talend_schema(df_row2, [('application_number', 'String'), ('transaction_date', 'Date'), ('receipt_id', 'String'), ('receipt_date', 'Date'), ('mode_of_payment', 'String'), ('pannumber', 'String'), ('receipt_amount', 'BigDecimal'), ('account_no', 'String'), ('bankbranch', 'String'), ('cardno', 'String'), ('business_type', 'String'), ('transaction_ref_num', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('cheque_date', 'Date'), ('userid', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_5 (PAYMENTDETAILS_BV)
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
    is_deleted = 'N' AND `POLICY_NUMBER` IS NOT NULL
), `POL_POLICIES_BASE` AS (
  SELECT
    `DERIVED_APPLICATION_ID`,
    MIN(`VERSION`) AS `MIN_VERSION`
  FROM `POL_POLICIES_DERIVED`
  GROUP BY
    `DERIVED_APPLICATION_ID`
), latest_policy AS (
  SELECT
    a.`ID`,
    a.`DERIVED_APPLICATION_ID` AS `APPLICATION_ID`,
    a.`RENEWAL_VERSION`
  FROM `POL_POLICIES_DERIVED` AS a
  INNER JOIN `POL_POLICIES_BASE` AS BASE
    ON a.`DERIVED_APPLICATION_ID` = BASE.`DERIVED_APPLICATION_ID`
    AND a.`VERSION` = BASE.`MIN_VERSION`
)
SELECT
  CAST(a.`APPLICATION_ID` AS STRING),
  b.`PAID_BY`,
  CASE
    WHEN CAST(COALESCE(NULLIF(TRIM(a.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) = 0
    THEN 'NEW'
    WHEN CAST(COALESCE(NULLIF(TRIM(a.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) >= 1
    THEN 'RENEWAL'
  END AS business_type
FROM latest_policy AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_PAYMENTDETAILS_BV AS b
  ON a.`ID` = b.`BASE_TABLE_ID` AND b.is_deleted = 'N'
"""), ['APPLICATION_ID', 'PAID_BY', 'business_type'])
    df_row8 = talend_schema(df_row8, [('APPLICATION_ID', 'String'), ('PAID_BY', 'String'), ('business_type', 'String')])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['APPLICATION_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.application_number")).eqNullSafe(F.col("row8.APPLICATION_ID")), 'left')
    df_copyOfout1_0 = _m.select(
    F.col("row2.transaction_date").alias('transaction_date'),
    F.col("row2.receipt_id").alias('receipt_id'),
    F.col("row2.receipt_date").alias('receipt_date'),
    F.col("row2.mode_of_payment").alias('mode_of_payment'),
    F.col("row2.pannumber").alias('pannumber'),
    F.col("row2.receipt_amount").alias('receipt_amount'),
    F.col("row2.account_no").alias('account_no'),
    F.col("row2.bankbranch").alias('bankbranch'),
    F.col("row2.cardno").alias('cardno'),
    F.col("row8.business_type").alias('business_type'),
    F.col("row2.transaction_ref_num").alias('transaction_ref_num'),
    F.col("row2.create_datetime_src").alias('create_datetime_src'),
    F.col("row2.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row2.cheque_date").alias('cheque_date'),
    F.col("row2.userid").alias('userid'),
    F.col("row2.transaction_ref_num").alias('instrumentno'),
    F.col("row2.mode_of_payment").alias('instrumenttype'),
    F.col("row2.application_number").alias('application_number'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('data_source'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('NA').alias('certificate_number'),
    F.col("row2.business_type").alias('collectionfor'),
    F.col("row8.PAID_BY").alias('payername')
)
    # --- tPostgresqlOutput tDBOutput_8 (financialreceipt)
    _t = f"nivabupa_{env}_finance_catalog.nivabupa_finance_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1_0.select(F.col("transaction_date").alias("transaction_date"), F.col("receipt_id").alias("receipt_id"), F.col("receipt_date").alias("receipt_date"), F.col("mode_of_payment").alias("mode_of_payment"), F.col("pannumber").alias("pannumber"), F.col("receipt_amount").alias("receipt_amount"), F.col("account_no").alias("account_no"), F.col("bankbranch").alias("bankbranch"), F.col("cardno").alias("cardno"), F.col("business_type").alias("business_type"), F.col("transaction_ref_num").alias("transaction_ref_num"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("cheque_date").alias("cheque_date"), F.col("userid").alias("userid"), F.col("instrumentno").alias("instrumentno"), F.col("instrumenttype").alias("instrumenttype"), F.col("application_number").alias("application_number"), F.col("deletion_status").alias("deletion_status"), F.col("data_source").alias("data_source"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("certificate_number").alias("certificate_number"), F.col("collectionfor").alias("collectionfor"), F.col("payername").alias("payername")), _t, 'UPDATE_OR_INSERT', keys=['receipt_id', 'application_number'])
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
