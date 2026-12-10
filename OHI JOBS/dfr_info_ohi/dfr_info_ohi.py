# Databricks notebook source
# Translated from Talend job dfr_info_ohi 3.2 (OHI JOBS/dfr_info_ohi/process/dfr_info_ohi_3.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'dfr_info_ohi'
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
 'target_table_name': 'dfr_info',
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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc='carbon@example.com', bcc='blindcarbon@example.com', text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc='carbon@example.com', bcc='blindcarbon@example.com', text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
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
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc='carbon@example.com', bcc='blindcarbon@example.com', text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    sj_tDBInput_14()  # COMPONENT_OK tJava_6 -> tDBInput_14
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
    sj_tDBInput_3()  # COMPONENT_OK tJava_9 -> tDBInput_3
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_8_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_8_NB_LINE_UPDATED')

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc='carbon@example.com', bcc='blindcarbon@example.com', text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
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
    'POL_ATTACHED_POLICY_DATA_BV',
    'POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV',
    'POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRSAVINGUPSERT_BV',
    'POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBENEFITOSUPSERT_BV'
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

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3
    df_row7 = by_position(read_sql(f"""
SELECT DISTINCT
  CAST(b.`ID` AS STRING) AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV AS b
WHERE
  b.is_deleted = 'N' AND b.etl_update_date >= '{context.last_load_date}'
UNION
SELECT DISTINCT
  CAST(b.`ID` AS STRING) AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS apd
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV AS b
  ON b.`BASE_TABLE_ID` = apd.`ID` AND b.is_deleted = 'N'
WHERE
  apd.is_deleted = 'N' AND apd.etl_update_date >= '{context.last_load_date}'
UNION
SELECT DISTINCT
  CAST(b.`ID` AS STRING) AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS pol
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS apd
  ON apd.`POLICY_GID` = pol.`GID` AND apd.is_deleted = 'N'
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV AS b
  ON b.`BASE_TABLE_ID` = apd.`ID` AND b.is_deleted = 'N'
WHERE
  pol.is_deleted = 'N' AND pol.etl_update_date >= '{context.last_load_date}'
UNION
SELECT DISTINCT
  CAST(b.`ID` AS STRING) AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRSAVINGUPSERT_BV AS s
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV AS b
  ON b.`BASE_TABLE_ID` = s.`BASE_TABLE_ID` AND b.is_deleted = 'N'
WHERE
  s.is_deleted = 'N' AND s.etl_update_date >= '{context.last_load_date}'
UNION
SELECT DISTINCT
  CAST(b.`ID` AS STRING) AS base_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBENEFITOSUPSERT_BV AS be
INNER JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV AS b
  ON b.`BASE_TABLE_ID` = be.`BASE_TABLE_ID` AND b.is_deleted = 'N'
WHERE
  be.is_deleted = 'N' AND be.etl_update_date >= '{context.last_load_date}'
"""), ['base_id'])
    df_row7 = talend_schema(df_row7, [('base_id', 'BigDecimal')])
    # --- tPostgresqlOutput tDBOutput_10
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_dfr_info_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row7.select(F.col("base_id").alias("base_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    sj_tDBInput_2()  # SUBJOB_OK tDBInput_3 -> tDBInput_2

def sj_tDBInput_14():
    """Talend subjob starting at tDBInput_14."""
    globalMap["__current_component"] = 'tDBInput_14'
    # --- tPostgresqlInput tDBInput_14 (POL_POLICIES_BV)
    df_row1 = by_position(read_sql(f"""
WITH base AS (
  SELECT
    *
  FROM (
    SELECT
      b.*,
      apd.`ID` AS apd_id,
      pol.`POLICY_NUMBER` AS due_policy_number,
      pol.`APPLICATION_ID` AS due_application_id,
      ROW_NUMBER() OVER (
        PARTITION BY b.`BASE_TABLE_ID`
        ORDER BY b.`VERSION` DESC NULLS FIRST, TO_TIMESTAMP(b.`CREATION_TIMESTAMP`, 'yyyy-M-d H:m:s') DESC NULLS FIRST
      ) AS rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV AS b
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS apd
      ON apd.`ID` = b.`BASE_TABLE_ID` AND apd.is_deleted = 'N'
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS pol
      ON pol.`GID` = apd.`POLICY_GID`
      AND pol.`VERSION` = b.`VERSION`
      AND pol.is_deleted = 'N'
    WHERE
      b.is_deleted = 'N' AND pol.`POLICY_SUB_STATUS` = 'ACTIVE'
  ) AS x
  WHERE
    rn = 1
), saving AS (
  SELECT
    *
  FROM (
    SELECT
      s.*,
      ROW_NUMBER() OVER (
        PARTITION BY s.`BASE_TABLE_ID`, s.`VERSION`, s.`MEMBER_CODE`
        ORDER BY s.`RUN_DATE` DESC, s.`CREATION_TIMESTAMP` DESC
      ) AS rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRSAVINGUPSERT_BV AS s
    WHERE
      s.is_deleted = 'N'
  ) AS x
  WHERE
    rn = 1
), benefit AS (
  SELECT
    *
  FROM (
    SELECT
      be.*,
      ROW_NUMBER() OVER (
        PARTITION BY be.`BASE_TABLE_ID`, be.`VERSION`, be.`MEMBER_CODE`
        ORDER BY be.`RUN_DATE` DESC, be.`CREATION_TIMESTAMP` DESC
      ) AS rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBENEFITOSUPSERT_BV AS be
    WHERE
      be.is_deleted = 'N'
  ) AS x
  WHERE
    rn = 1
)
SELECT
  CAST(base.`ID` AS STRING) AS base_id,
  CAST(base.due_policy_number AS STRING) AS due_policy_number,
  CAST(base.due_application_id AS STRING) AS due_application_id,
  CAST(base.`IS_SPLIT` AS BOOLEAN) AS due_split_flag,
  base.`GROSS_PREM_1_Y` AS due_policy_gwp,
  CAST(base.`GROSS_PREM_2_Y` AS STRING) AS gross_premium_two_year_z2,
  CAST(base.`GROSS_PREM_1_Y` AS STRING) AS gross_premium_z2,
  CAST(saving.`NET_PREM_2_YZ_2` AS STRING) AS net_premium_two_year_z2,
  CAST(saving.`NET_PREM_Z_2` AS STRING) AS net_premium_z2,
  CAST(benefit.`NCB_ACCUMULATOR_AMOUNT` AS STRING) AS no_claim_bonus,
  benefit.`SAFEGUARD_PLUS_AMOUNT` AS due_safe_gaurd_premium,
  CAST(benefit.`OS_NET_PREM_2_Y` AS STRING) AS online_staff_net_premium_two_yr,
  CAST(benefit.`OS_NET_PREM_3_Y` AS STRING) AS online_staff_net_premium_three_yr,
  CAST(benefit.`OS_NET_PREM_1_Y` AS STRING) AS online_staff_net_premium
FROM base
LEFT JOIN saving
  ON saving.`BASE_TABLE_ID` = base.`BASE_TABLE_ID`
  AND CAST(saving.`VERSION` AS DECIMAL) = CAST(base.`VERSION` AS DECIMAL)
  AND saving.`MEMBER_CODE` = base.`MEMBER_CODE`
LEFT JOIN benefit
  ON benefit.`BASE_TABLE_ID` = base.`BASE_TABLE_ID`
  AND CAST(benefit.`VERSION` AS DECIMAL) = CAST(base.`VERSION` AS DECIMAL)
  AND benefit.`MEMBER_CODE` = base.`MEMBER_CODE`
WHERE
  base.rn = 1
"""), ['base_id', 'due_policy_number', 'due_application_id', 'due_split_flag', 'due_policy_gwp', 'gross_premium_two_year_z2', 'gross_premium_z2', 'net_premium_two_year_z2', 'net_premium_z2', 'no_claim_bonus', 'due_safe_gaurd_premium', 'online_staff_net_premium_two_yr', 'online_staff_net_premium_three_yr', 'online_staff_net_premium'])
    df_row1 = talend_schema(df_row1, [('base_id', 'String'), ('due_policy_number', 'String'), ('due_application_id', 'String'), ('due_split_flag', 'Boolean'), ('due_policy_gwp', 'BigDecimal'), ('gross_premium_two_year_z2', 'String'), ('gross_premium_z2', 'String'), ('net_premium_two_year_z2', 'String'), ('net_premium_z2', 'String'), ('no_claim_bonus', 'BigDecimal'), ('due_safe_gaurd_premium', 'BigDecimal'), ('online_staff_net_premium_two_yr', 'String'), ('online_staff_net_premium_three_yr', 'String'), ('online_staff_net_premium', 'String')])
    # --- tPostgresqlInput tDBInput_19 (application_master)
    df_row2 = by_position(read_sql(f"""
SELECT
  application_number AS due_application_number,
  application_logged_date AS due_application_logged_date,
  customer_id AS due_customer_id,
  application_id AS due_application_id,
  deletion_status
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
WHERE
  source_application = 'OHI'
"""), ['due_application_number', 'due_application_logged_date', 'due_customer_id', 'due_application_id', 'deletion_status'])
    df_row2 = talend_schema(df_row2, [('due_application_number', 'String'), ('due_application_logged_date', 'Date'), ('due_customer_id', 'String'), ('due_application_id', 'String'), ('deletion_status', 'String')])
    # --- tPostgresqlInput tDBInput_20 (policy_master)
    df_row8 = by_position(read_sql(f"""
SELECT
  policy_number,
  policy_status AS due_policy_status,
  policy_start_date AS due_policy_start_date,
  policy_end_date AS due_policy_end_date,
  policy_nol AS due_policy_nol,
  plan_id AS due_plan_id,
  product_code AS due_product_code,
  policy_tenure AS due_policy_tenure,
  agent_channel AS due_agent_channel,
  policy_si AS due_policy_si,
  i_branch_code,
  policy_issuance_date AS due_policy_issuance_date,
  channel_name AS due_channel_name,
  business_model AS due_business_model,
  agent_code AS due_agent_code,
  si_type AS due_si_type
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'OHI'
"""), ['policy_number', 'due_policy_status', 'due_policy_start_date', 'due_policy_end_date', 'due_policy_nol', 'due_plan_id', 'due_product_code', 'due_policy_tenure', 'due_agent_channel', 'due_policy_si', 'i_branch_code', 'due_policy_issuance_date', 'due_channel_name', 'due_business_model', 'due_agent_code', 'due_si_type'])
    df_row8 = talend_schema(df_row8, [('policy_number', 'String'), ('due_policy_status', 'String'), ('due_policy_start_date', 'Date'), ('due_policy_end_date', 'Date'), ('due_policy_nol', 'BigDecimal'), ('due_plan_id', 'String'), ('due_product_code', 'String'), ('due_policy_tenure', 'BigDecimal'), ('due_agent_channel', 'String'), ('due_policy_si', 'BigDecimal'), ('i_branch_code', 'String'), ('due_policy_issuance_date', 'Date'), ('due_channel_name', 'String'), ('due_business_model', 'String'), ('due_agent_code', 'String'), ('due_si_type', 'String')])
    # --- tPostgresqlInput tDBInput_21 (policy_product)
    df_row11 = by_position(read_sql(f"""
SELECT
  policy_number,
  name_of_the_product AS due_name_of_the_product,
  card_type_variant AS due_variant,
  product_name AS due_product_name,
  product_version AS due_product_version,
  product_name_desc AS due_product_name_desc
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product
WHERE
  source_application = 'OHI'
"""), ['policy_number', 'due_name_of_the_product', 'due_variant', 'due_product_name', 'due_product_version', 'due_product_name_desc'])
    df_row11 = talend_schema(df_row11, [('policy_number', 'String'), ('due_name_of_the_product', 'String'), ('due_variant', 'String'), ('due_product_name', 'String'), ('due_product_version', 'String'), ('due_product_name_desc', 'String')])
    # --- tPostgresqlInput tDBInput_22 (financialreceipt)
    df_row12 = by_position(read_sql(f"""
SELECT
  application_number,
  mode_of_payment AS due_mode_of_payment,
  transaction_date AS due_date_of_payment
FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt
WHERE
  source_application = 'OHI'
"""), ['application_number', 'due_mode_of_payment', 'due_date_of_payment'])
    df_row12 = talend_schema(df_row12, [('application_number', 'String'), ('due_mode_of_payment', 'String'), ('due_date_of_payment', 'Date')])
    # --- tMap tMap_5
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['due_application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.due_application_id")).eqNullSafe(F.col("row2.due_application_id")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.due_policy_number")).eqNullSafe(F.col("row8.policy_number")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.due_policy_number")).eqNullSafe(F.col("row11.policy_number")), 'left')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['application_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.due_application_id")).eqNullSafe(F.col("row12.application_number")), 'left')
    df_out2 = _m.select(
    F.col("row2.due_application_number").alias('due_application_number'),
    F.col("row1.due_application_id").alias('due_application_id'),
    F.col("row2.due_application_logged_date").alias('due_application_logged_date'),
    F.col("row1.due_policy_number").alias('due_policy_number'),
    F.col("row2.due_customer_id").alias('due_customer_id'),
    F.col("row8.due_policy_status").alias('due_policy_status'),
    F.col("row8.due_policy_start_date").alias('due_policy_start_date'),
    F.col("row8.due_policy_end_date").alias('due_policy_end_date'),
    F.col("row8.due_policy_end_date").alias('due_renewal_date'),
    F.col("row8.due_policy_nol").alias('due_policy_nol'),
    F.col("row11.due_product_name_desc").alias('due_product_name_desc'),
    F.col("row8.due_plan_id").alias('due_plan_id'),
    F.col("row8.due_product_code").alias('due_product_code'),
    F.col("row8.due_policy_tenure").alias('due_policy_tenure'),
    F.col("row8.due_agent_channel").alias('due_agent_channel'),
    F.col("row1.due_safe_gaurd_premium").alias('due_safe_gaurd_premium'),
    F.col("row1.due_policy_gwp").alias('due_policy_gwp'),
    F.col("row1.due_split_flag").alias('due_split_flag'),
    F.col("row8.due_policy_si").alias('due_policy_si'),
    F.lit(None).alias('payment_url'),
    F.col("row8.i_branch_code").alias('i_branch_code'),
    F.col("row8.due_agent_code").alias('agent_code'),
    F.col("row1.no_claim_bonus").alias('no_claim_bonus'),
    F.col("row11.due_name_of_the_product").alias('due_name_of_the_product'),
    F.col("row11.due_variant").alias('due_variant'),
    F.col("row8.due_policy_issuance_date").alias('due_policy_issuance_date'),
    F.col("row8.due_channel_name").alias('due_channel_name'),
    F.col("row8.due_business_model").alias('due_business_model'),
    F.col("row8.due_agent_code").alias('due_agent_code'),
    F.col("row11.due_product_version").alias('due_product_version'),
    F.col("row12.due_mode_of_payment").alias('due_mode_of_payment'),
    F.col("row12.due_date_of_payment").alias('due_date_of_payment'),
    F.col("row8.due_si_type").alias('due_si_type'),
    F.lit(None).alias('claim_taken'),
    F.lit(None).alias('create_datetime_src'),
    getCurrentDate().alias('upd_datetime_src'),
    getCurrentDate().alias('replication_date'),
    F.lit(False).alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row11.due_product_name").alias('due_product_name'),
    F.col("row1.net_premium_two_year_z2").alias('net_premium_two_year_z2'),
    F.col("row1.gross_premium_two_year_z2").alias('gross_premium_two_year_z2'),
    F.col("row1.net_premium_z2").alias('net_premium_z2'),
    F.col("row1.gross_premium_z2").alias('gross_premium_z2'),
    F.col("row1.online_staff_net_premium_two_yr").alias('online_staff_net_premium_two_yr'),
    F.col("row1.online_staff_net_premium_three_yr").alias('online_staff_net_premium_three_yr'),
    F.col("row1.online_staff_net_premium").alias('online_staff_net_premium'),
    F.lit('NA').alias('online_staff_gross_premium_two_yr'),
    F.lit('NA').alias('online_staff_gross_premium_three_yr'),
    F.lit('NA').alias('online_staff_gross_premium')
)
    # --- tPostgresqlOutput tDBOutput_2 (dfr_info_ohi)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("due_application_number").alias("due_application_number"), F.col("due_application_id").alias("due_application_id"), F.col("due_application_logged_date").alias("due_application_logged_date"), F.col("due_policy_number").alias("due_policy_number"), F.col("due_customer_id").alias("due_customer_id"), F.col("due_policy_status").alias("due_policy_status"), F.col("due_policy_start_date").alias("due_policy_start_date"), F.col("due_policy_end_date").alias("due_policy_end_date"), F.col("due_renewal_date").alias("due_renewal_date"), F.col("due_policy_nol").alias("due_policy_nol"), F.col("due_product_name_desc").alias("due_product_name_desc"), F.col("due_plan_id").alias("due_plan_id"), F.col("due_product_code").alias("due_product_code"), F.col("due_policy_tenure").alias("due_policy_tenure"), F.col("due_agent_channel").alias("due_agent_channel"), F.col("due_safe_gaurd_premium").alias("due_safe_gaurd_premium"), F.col("due_policy_gwp").alias("due_policy_gwp"), F.col("due_split_flag").alias("due_split_flag"), F.col("due_policy_si").alias("due_policy_si"), F.col("payment_url").alias("payment_url"), F.col("i_branch_code").alias("i_branch_code"), F.col("agent_code").alias("agent_code"), F.col("no_claim_bonus").alias("no_claim_bonus"), F.col("due_name_of_the_product").alias("due_name_of_the_product"), F.col("due_variant").alias("due_variant"), F.col("due_policy_issuance_date").alias("due_policy_issuance_date"), F.col("due_channel_name").alias("due_channel_name"), F.col("due_business_model").alias("due_business_model"), F.col("due_agent_code").alias("due_agent_code"), F.col("due_product_version").alias("due_product_version"), F.col("due_mode_of_payment").alias("due_mode_of_payment"), F.col("due_date_of_payment").alias("due_date_of_payment"), F.col("due_si_type").alias("due_si_type"), F.col("claim_taken").alias("claim_taken"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replication_date").alias("replication_date"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("due_product_name").alias("due_product_name"), F.col("net_premium_two_year_z2").alias("net_premium_two_year_z2"), F.col("gross_premium_two_year_z2").alias("gross_premium_two_year_z2"), F.col("net_premium_z2").alias("net_premium_z2"), F.col("gross_premium_z2").alias("gross_premium_z2"), F.col("online_staff_net_premium_two_yr").alias("online_staff_net_premium_two_yr"), F.col("online_staff_net_premium_three_yr").alias("online_staff_net_premium_three_yr"), F.col("online_staff_net_premium").alias("online_staff_net_premium"), F.col("online_staff_gross_premium_two_yr").alias("online_staff_gross_premium_two_yr"), F.col("online_staff_gross_premium_three_yr").alias("online_staff_gross_premium_three_yr"), F.col("online_staff_gross_premium").alias("online_staff_gross_premium")), _t, 'UPDATE_OR_INSERT', keys=['due_policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (POL_POLICIES_BV)
    df_row13 = by_position(read_sql(f"""
WITH base AS (
  SELECT
    *
  FROM (
    SELECT
      b.*,
      apd.`ID` AS apd_id,
      pol.`POLICY_NUMBER` AS due_policy_number,
      pol.`APPLICATION_ID` AS due_application_id,
      ROW_NUMBER() OVER (
        PARTITION BY b.`BASE_TABLE_ID`
        ORDER BY b.`VERSION` DESC NULLS FIRST, TO_TIMESTAMP(b.`CREATION_TIMESTAMP`, 'yyyy-M-d H:m:s') DESC NULLS FIRST
      ) AS rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV AS b
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS apd
      ON apd.`ID` = b.`BASE_TABLE_ID` AND apd.is_deleted = 'N'
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS pol
      ON pol.`GID` = apd.`POLICY_GID`
      AND pol.`VERSION` = b.`VERSION`
      AND pol.is_deleted = 'N'
    WHERE
      b.is_deleted = 'N' AND pol.`POLICY_SUB_STATUS` = 'ACTIVE'
  ) AS x
  WHERE
    rn = 1
), saving AS (
  SELECT
    *
  FROM (
    SELECT
      s.*,
      ROW_NUMBER() OVER (
        PARTITION BY s.`BASE_TABLE_ID`, s.`VERSION`, s.`MEMBER_CODE`
        ORDER BY s.`RUN_DATE` DESC, s.`CREATION_TIMESTAMP` DESC
      ) AS rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRSAVINGUPSERT_BV AS s
    WHERE
      s.is_deleted = 'N'
  ) AS x
  WHERE
    rn = 1
), benefit AS (
  SELECT
    *
  FROM (
    SELECT
      be.*,
      ROW_NUMBER() OVER (
        PARTITION BY be.`BASE_TABLE_ID`, be.`VERSION`, be.`MEMBER_CODE`
        ORDER BY be.`RUN_DATE` DESC, be.`CREATION_TIMESTAMP` DESC
      ) AS rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBENEFITOSUPSERT_BV AS be
    WHERE
      be.is_deleted = 'N'
  ) AS x
  WHERE
    rn = 1
)
SELECT
  CAST(base.`ID` AS STRING) AS base_id,
  CAST(base.due_policy_number AS STRING) AS due_policy_number,
  CAST(base.due_application_id AS STRING) AS due_application_id,
  CAST(base.`IS_SPLIT` AS BOOLEAN) AS due_split_flag,
  base.`GROSS_PREM_1_Y` AS due_policy_gwp,
  CAST(base.`GROSS_PREM_2_Y` AS STRING) AS gross_premium_two_year_z2,
  CAST(base.`GROSS_PREM_1_Y` AS STRING) AS gross_premium_z2,
  CAST(base.`GROSS_PREM_3_Y` AS STRING) AS gross_premium_three_year_z2,
  CAST(base.`GROSS_PREM_4_Y` AS STRING) AS gross_premium_four_year_z2,
  CAST(base.`GROSS_PREM_5_Y` AS STRING) AS gross_premium_five_year_z2,
  CAST(saving.`NET_PREM_2_YZ_2` AS STRING) AS net_premium_two_year_z2,
  CAST(saving.`NET_PREM_Z_2` AS STRING) AS net_premium_z2,
  CAST(benefit.`BOOSTER_PLUS_AMOUNT` AS STRING) AS no_claim_bonus,
  benefit.`SAFEGUARD_PLUS_AMOUNT` AS due_safe_gaurd_premium,
  CAST(benefit.`OS_NET_PREM_2_Y` AS STRING) AS online_staff_net_premium_two_yr,
  CAST(benefit.`OS_NET_PREM_3_Y` AS STRING) AS online_staff_net_premium_three_yr,
  CAST(benefit.`OS_NET_PREM_1_Y` AS STRING) AS online_staff_net_premium,
  CAST(benefit.`OS_NET_PREM_4_Y` AS STRING) AS online_staff_net_premium_four_yr,
  CAST(benefit.`OS_NET_PREM_5_Y` AS STRING) AS online_staff_net_premium_four_yr,
  CAST(base.`NET_PREM_OTH_Y` AS STRING)
FROM base
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_dfr_info_incremental_id AS inc
  ON base.`ID` = inc.base_id
LEFT JOIN saving
  ON saving.`BASE_TABLE_ID` = base.`BASE_TABLE_ID`
  AND CAST(saving.`VERSION` AS DECIMAL) = CAST(base.`VERSION` AS DECIMAL)
  AND saving.`MEMBER_CODE` = base.`MEMBER_CODE`
LEFT JOIN benefit
  ON benefit.`BASE_TABLE_ID` = base.`BASE_TABLE_ID`
  AND CAST(benefit.`VERSION` AS DECIMAL) = CAST(base.`VERSION` AS DECIMAL)
  AND benefit.`MEMBER_CODE` = base.`MEMBER_CODE`
WHERE
  base.rn = 1
"""), ['base_id', 'due_policy_number', 'due_application_id', 'due_split_flag', 'due_policy_gwp', 'gross_premium_two_year_z2', 'gross_premium_z2', 'gross_premium_three_year_z2', 'gross_premium_four_year_z2', 'gross_premium_five_year_z2', 'net_premium_two_year_z2', 'net_premium_z2', 'no_claim_bonus', 'due_safe_gaurd_premium', 'online_staff_net_premium_two_yr', 'online_staff_net_premium_three_yr', 'online_staff_net_premium', 'online_staff_net_premium_four_yr', 'online_staff_net_premium_five_yr', 'net_prem_oth_y'])
    df_row13 = talend_schema(df_row13, [('base_id', 'String'), ('due_policy_number', 'String'), ('due_application_id', 'String'), ('due_split_flag', 'Boolean'), ('due_policy_gwp', 'BigDecimal'), ('gross_premium_two_year_z2', 'String'), ('gross_premium_z2', 'String'), ('gross_premium_three_year_z2', 'String'), ('gross_premium_four_year_z2', 'String'), ('gross_premium_five_year_z2', 'String'), ('net_premium_two_year_z2', 'String'), ('net_premium_z2', 'String'), ('no_claim_bonus', 'BigDecimal'), ('due_safe_gaurd_premium', 'BigDecimal'), ('online_staff_net_premium_two_yr', 'String'), ('online_staff_net_premium_three_yr', 'String'), ('online_staff_net_premium', 'String'), ('online_staff_net_premium_four_yr', 'String'), ('online_staff_net_premium_five_yr', 'String'), ('net_prem_oth_y', 'String')])
    # --- tPostgresqlInput tDBInput_5 (policy_master)
    df_row14 = by_position(read_sql(f"""
SELECT
  policy_number,
  policy_status AS due_policy_status,
  policy_start_date AS due_policy_start_date,
  policy_end_date AS due_policy_end_date,
  policy_nol AS due_policy_nol,
  plan_id AS due_plan_id,
  product_code AS due_product_code,
  policy_tenure AS due_policy_tenure,
  agent_channel AS due_agent_channel,
  policy_si AS due_policy_si,
  i_branch_code,
  policy_issuance_date AS due_policy_issuance_date,
  channel_name AS due_channel_name,
  business_model AS due_business_model,
  agent_code AS due_agent_code,
  si_type AS due_si_type
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'OHI'
"""), ['policy_number', 'due_policy_status', 'due_policy_start_date', 'due_policy_end_date', 'due_policy_nol', 'due_plan_id', 'due_product_code', 'due_policy_tenure', 'due_agent_channel', 'due_policy_si', 'i_branch_code', 'due_policy_issuance_date', 'due_channel_name', 'due_business_model', 'due_agent_code', 'due_si_type'])
    df_row14 = talend_schema(df_row14, [('policy_number', 'String'), ('due_policy_status', 'String'), ('due_policy_start_date', 'Date'), ('due_policy_end_date', 'Date'), ('due_policy_nol', 'BigDecimal'), ('due_plan_id', 'String'), ('due_product_code', 'String'), ('due_policy_tenure', 'BigDecimal'), ('due_agent_channel', 'String'), ('due_policy_si', 'BigDecimal'), ('i_branch_code', 'String'), ('due_policy_issuance_date', 'Date'), ('due_channel_name', 'String'), ('due_business_model', 'String'), ('due_agent_code', 'String'), ('due_si_type', 'String')])
    # --- tPostgresqlInput tDBInput_6 (financialreceipt)
    df_row15 = by_position(read_sql(f"""
SELECT
  application_number,
  mode_of_payment AS due_mode_of_payment,
  transaction_date AS due_date_of_payment
FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt
WHERE
  source_application = 'OHI'
"""), ['application_number', 'due_mode_of_payment', 'due_date_of_payment'])
    df_row15 = talend_schema(df_row15, [('application_number', 'String'), ('due_mode_of_payment', 'String'), ('due_date_of_payment', 'Date')])
    # --- tPostgresqlInput tDBInput_7 (application_master)
    df_row16 = by_position(read_sql(f"""
SELECT
  application_number AS due_application_number,
  application_logged_date AS due_application_logged_date,
  customer_id AS due_customer_id,
  application_id AS due_application_id,
  deletion_status
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
WHERE
  source_application = 'OHI'
"""), ['due_application_number', 'due_application_logged_date', 'due_customer_id', 'due_application_id', 'deletion_status'])
    df_row16 = talend_schema(df_row16, [('due_application_number', 'String'), ('due_application_logged_date', 'Date'), ('due_customer_id', 'String'), ('due_application_id', 'String'), ('deletion_status', 'String')])
    # --- tPostgresqlInput tDBInput_8 (policy_product)
    df_row17 = by_position(read_sql(f"""
SELECT
  policy_number,
  name_of_the_product AS due_name_of_the_product,
  card_type_variant AS due_variant,
  product_name AS due_product_name,
  product_version AS due_product_version,
  product_name_desc AS due_product_name_desc
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product
WHERE
  source_application = 'OHI'
"""), ['policy_number', 'due_name_of_the_product', 'due_variant', 'due_product_name', 'due_product_version', 'due_product_name_desc'])
    df_row17 = talend_schema(df_row17, [('policy_number', 'String'), ('due_name_of_the_product', 'String'), ('due_variant', 'String'), ('due_product_name', 'String'), ('due_product_version', 'String'), ('due_product_name_desc', 'String')])
    # --- tMap tMap_1
    _m = df_row13.alias('row13')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['due_application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.due_application_id")).eqNullSafe(F.col("row16.due_application_id")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.due_policy_number")).eqNullSafe(F.col("row14.policy_number")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.due_policy_number")).eqNullSafe(F.col("row17.policy_number")), 'left')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['application_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.due_application_id")).eqNullSafe(F.col("row15.application_number")), 'left')
    df_copyOfout2 = _m.select(
    F.col("row16.due_application_number").alias('due_application_number'),
    F.col("row13.due_application_id").alias('due_application_id'),
    F.col("row16.due_application_logged_date").alias('due_application_logged_date'),
    F.col("row13.due_policy_number").alias('due_policy_number'),
    F.col("row16.due_customer_id").alias('due_customer_id'),
    F.col("row14.due_policy_status").alias('due_policy_status'),
    F.col("row14.due_policy_start_date").alias('due_policy_start_date'),
    F.col("row14.due_policy_end_date").alias('due_policy_end_date'),
    F.col("row14.due_policy_end_date").alias('due_renewal_date'),
    F.col("row14.due_policy_nol").alias('due_policy_nol'),
    F.col("row17.due_product_name_desc").alias('due_product_name_desc'),
    F.col("row14.due_plan_id").alias('due_plan_id'),
    F.col("row14.due_product_code").alias('due_product_code'),
    F.col("row14.due_policy_tenure").alias('due_policy_tenure'),
    F.col("row14.due_agent_channel").alias('due_agent_channel'),
    F.col("row13.due_safe_gaurd_premium").alias('due_safe_gaurd_premium'),
    F.col("row13.due_policy_gwp").alias('due_policy_gwp'),
    F.col("row13.due_split_flag").alias('due_split_flag'),
    F.col("row14.due_policy_si").alias('due_policy_si'),
    F.lit(None).alias('payment_url'),
    F.col("row14.i_branch_code").alias('i_branch_code'),
    F.col("row14.due_agent_code").alias('agent_code'),
    F.col("row13.no_claim_bonus").alias('no_claim_bonus'),
    F.col("row17.due_name_of_the_product").alias('due_name_of_the_product'),
    F.col("row17.due_variant").alias('due_variant'),
    F.col("row14.due_policy_issuance_date").alias('due_policy_issuance_date'),
    F.col("row14.due_channel_name").alias('due_channel_name'),
    F.col("row14.due_business_model").alias('due_business_model'),
    F.col("row14.due_agent_code").alias('due_agent_code'),
    F.col("row17.due_product_version").alias('due_product_version'),
    F.col("row15.due_mode_of_payment").alias('due_mode_of_payment'),
    F.col("row15.due_date_of_payment").alias('due_date_of_payment'),
    F.col("row14.due_si_type").alias('due_si_type'),
    F.lit(None).alias('claim_taken'),
    F.lit(None).alias('create_datetime_src'),
    getCurrentDate().alias('upd_datetime_src'),
    getCurrentDate().alias('replication_date'),
    F.lit(False).alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row17.due_product_name").alias('due_product_name'),
    F.col("row13.net_premium_two_year_z2").alias('net_premium_two_year_z2'),
    F.col("row13.gross_premium_two_year_z2").alias('gross_premium_two_year_z2'),
    F.col("row13.net_premium_z2").alias('net_premium_z2'),
    F.col("row13.gross_premium_z2").alias('gross_premium_z2'),
    F.col("row13.online_staff_net_premium_two_yr").alias('online_staff_net_premium_two_yr'),
    F.col("row13.online_staff_net_premium_three_yr").alias('online_staff_net_premium_three_yr'),
    F.col("row13.online_staff_net_premium").alias('online_staff_net_premium'),
    F.lit('NA').alias('online_staff_gross_premium_two_yr'),
    F.lit('NA').alias('online_staff_gross_premium_three_yr'),
    F.lit('NA').alias('online_staff_gross_premium'),
    F.col("row13.online_staff_net_premium_four_yr").alias('online_staff_net_premium_four_yr'),
    F.col("row13.online_staff_net_premium_five_yr").alias('online_staff_net_premium_five_yr'),
    F.col("row13.gross_premium_three_year_z2").alias('gross_premium_three_year_z2'),
    F.col("row13.gross_premium_four_year_z2").alias('gross_premium_four_year_z2'),
    F.col("row13.gross_premium_five_year_z2").alias('gross_premium_five_year_z2'),
    F.col("row13.net_prem_oth_y").alias('net_prem_oth_y')
)
    # --- tPostgresqlOutput tDBOutput_8 (dfr_info_ohi)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout2.select(F.col("due_application_number").alias("due_application_number"), F.col("due_application_id").alias("due_application_id"), F.col("due_application_logged_date").alias("due_application_logged_date"), F.col("due_policy_number").alias("due_policy_number"), F.col("due_customer_id").alias("due_customer_id"), F.col("due_policy_status").alias("due_policy_status"), F.col("due_policy_start_date").alias("due_policy_start_date"), F.col("due_policy_end_date").alias("due_policy_end_date"), F.col("due_renewal_date").alias("due_renewal_date"), F.col("due_policy_nol").alias("due_policy_nol"), F.col("due_product_name_desc").alias("due_product_name_desc"), F.col("due_plan_id").alias("due_plan_id"), F.col("due_product_code").alias("due_product_code"), F.col("due_policy_tenure").alias("due_policy_tenure"), F.col("due_agent_channel").alias("due_agent_channel"), F.col("due_safe_gaurd_premium").alias("due_safe_gaurd_premium"), F.col("due_policy_gwp").alias("due_policy_gwp"), F.col("due_split_flag").alias("due_split_flag"), F.col("due_policy_si").alias("due_policy_si"), F.col("payment_url").alias("payment_url"), F.col("i_branch_code").alias("i_branch_code"), F.col("agent_code").alias("agent_code"), F.col("no_claim_bonus").alias("no_claim_bonus"), F.col("due_name_of_the_product").alias("due_name_of_the_product"), F.col("due_variant").alias("due_variant"), F.col("due_policy_issuance_date").alias("due_policy_issuance_date"), F.col("due_channel_name").alias("due_channel_name"), F.col("due_business_model").alias("due_business_model"), F.col("due_agent_code").alias("due_agent_code"), F.col("due_product_version").alias("due_product_version"), F.col("due_mode_of_payment").alias("due_mode_of_payment"), F.col("due_date_of_payment").alias("due_date_of_payment"), F.col("due_si_type").alias("due_si_type"), F.col("claim_taken").alias("claim_taken"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replication_date").alias("replication_date"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("due_product_name").alias("due_product_name"), F.col("net_premium_two_year_z2").alias("net_premium_two_year_z2"), F.col("gross_premium_two_year_z2").alias("gross_premium_two_year_z2"), F.col("net_premium_z2").alias("net_premium_z2"), F.col("gross_premium_z2").alias("gross_premium_z2"), F.col("online_staff_net_premium_two_yr").alias("online_staff_net_premium_two_yr"), F.col("online_staff_net_premium_three_yr").alias("online_staff_net_premium_three_yr"), F.col("online_staff_net_premium").alias("online_staff_net_premium"), F.col("online_staff_gross_premium_two_yr").alias("online_staff_gross_premium_two_yr"), F.col("online_staff_gross_premium_three_yr").alias("online_staff_gross_premium_three_yr"), F.col("online_staff_gross_premium").alias("online_staff_gross_premium"), F.col("online_staff_net_premium_four_yr").alias("online_staff_net_premium_four_yr"), F.col("online_staff_net_premium_five_yr").alias("online_staff_net_premium_five_yr"), F.col("gross_premium_three_year_z2").alias("gross_premium_three_year_z2"), F.col("gross_premium_four_year_z2").alias("gross_premium_four_year_z2"), F.col("gross_premium_five_year_z2").alias("gross_premium_five_year_z2"), F.col("net_prem_oth_y").alias("net_prem_oth_y")), _t, 'UPDATE_OR_INSERT', keys=['due_policy_number'])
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
