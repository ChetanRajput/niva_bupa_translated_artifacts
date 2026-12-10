# Databricks notebook source
# Translated from Talend job internal_external_branchemployee_ohi 2.2 (OHI JOBS/internal_external_branchemployee_ohi/process/internal_external_branchemployee_ohi_2.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'internal_external_branchemployee_ohi'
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
 'target_table_name': 'internal_external_branchemployee',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_internal_external_branchemployee_ohi.csv"',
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
    # --- tPostgresqlInput tDBInput_17 (POL_POLICIES_DR_OTHERAGENTDETAILS_BV)
    df_row24 = by_position(read_sql(f"""
SELECT DISTINCT
  `P`.`ID`,
  OA.`LEAD_ID` AS lead_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS `P`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_OTHERAGENTDETAILS_BV AS OA
  ON OA.`BASE_TABLE_ID` = `P`.`ID` AND OA.is_deleted = 'N'
WHERE
  `P`.is_deleted = 'N'
  AND OA.`BASE_TABLE_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_internal_external_branchemployee_incremental_id
  )
"""), ['ID', 'lead_id'])
    df_row24 = talend_schema(df_row24, [('ID', 'BigDecimal'), ('lead_id', 'String')])
    # --- tPostgresqlInput tDBInput_2 (MAIN_AGENTDETAIL)
    df_row2 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `AGENT_CODE`,
  `AM_RM_CODE`,
  `AM_RM_NAME`,
  `TELESALES_CODE`,
  `TELESALES_NAME`,
  `BM_CODE`,
  `AM_RM_MOBILE_NUMBER`,
  `AM_RM_EMAIL`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `START_DATE`,
    `AGENT_CODE`,
    `AM_RM_CODE`,
    `AM_RM_NAME`,
    `TELESALES_CODE`,
    `TELESALES_NAME`,
    `BM_CODE`,
    CAST(`AM_RM_MOBILE_NUMBER` AS STRING),
    `AM_RM_EMAIL`,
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
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'AM_RM_CODE', 'AM_RM_NAME', 'TELESALES_CODE', 'TELESALES_NAME', 'BM_CODE', 'AM_RM_MOBILE_NUMBER', 'AM_RM_EMAIL'])
    df_row2 = talend_schema(df_row2, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('AM_RM_CODE', 'String'), ('AM_RM_NAME', 'String'), ('TELESALES_CODE', 'String'), ('TELESALES_NAME', 'String'), ('BM_CODE', 'String'), ('AM_RM_MOBILE_NUMBER', 'String'), ('AM_RM_EMAIL', 'String')])
    # --- tPostgresqlInput tDBInput_3 (MAIN_BANCADET)
    df_row7 = by_position(read_sql(f"""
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
    df_row7 = talend_schema(df_row7, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('LG_CODE', 'String'), ('LG_NAME', 'String'), ('SP_CODE', 'String'), ('SP_NAME', 'String'), ('BRANCH_NAME', 'String'), ('BRANCH_CODE', 'String'), ('BANK_CUSTOMER_ID', 'String'), ('AM_RM_CODE', 'String')])
    # --- tPostgresqlInput tDBInput_4 (POL_POLICIES_BV)
    df_row1 = by_position(read_sql(f"""
SELECT
  `P`.`ID`,
  `P`.`CODE`,
  CAST(`P`.`APPLICATION_ID` AS STRING) AS application_id,
  `P`.`CREATION_DATE` AS application_logged_date,
  `P`.`LAST_UPDATED_DATE` AS upd_datetime_src,
  `P`.`CREATION_DATE` AS create_datetime_src,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS policy_number,
  `P`.`CHANNEL_DESCR`,
  CASE WHEN BCRD.`Referrer_Id` = '' THEN NULL ELSE BCRD.`Referrer_Id` END AS bancaotc_referrer_id,
  BCCP.`Channel` AS bancaotc_channel,
  CASE WHEN TRIM(HCCP.`CreatedBy`) = '' THEN NULL ELSE HCCP.`CreatedBy` END AS hdfclms_createdby,
  CASE WHEN TRIM(HCCL.`TSEBDRCode`) = '' THEN NULL ELSE HCCL.`TSEBDRCode` END AS hdfclms_tsebdrcode,
  CASE WHEN TRIM(HCCL.`SubChannel`) = '' THEN NULL ELSE HCCL.`SubChannel` END AS hdfclms_sub_channel,
  HCCL.`Channel` AS hdfclms_channel,
  CASE WHEN BCRD.`Referrer_IdLG` = '' THEN NULL ELSE BCRD.`Referrer_IdLG` END AS bancaotclive_referrer_idlg,
  BCRD.`Referrer_IdRM` AS bancaotclive_referrer_idrm,
  BCCP.`AssignedToUser` AS bancaotclive_assignedtouser,
  CASE
    WHEN TRIM(BCCP.`G_CreatedUserRole`) = ''
    THEN NULL
    ELSE BCCP.`G_CreatedUserRole`
  END AS bancaotclive_g_createduserrole,
  BCCP.`G_SourcingType` AS bancaotclive_g_sourcingtype,
  HCCL.`BankVerifierID` AS hdfclms_bankverifierid,
  `P`.`BRANCH_DESCR` AS wdms_branch_name,
  BCRD.reference_code,
  BCCP.`TPPI_CustomerId` AS cif_number, /* sourcing_segment_name logic */
  CASE
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9103%'
    THEN sb.`SegmentVertical`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9106%'
    THEN HCCL.`Channel`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '7610%'
    THEN HCCL.`SubChannel`
    ELSE NULL
  END AS sourcing_segment_name, /* sourcing_sub_segment_name logic */
  CASE
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9103%'
    THEN sb.`Channel`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '9106%'
    THEN HCCL.`SubChannel`
    WHEN CAST(`P`.`APPLICATION_ID` AS STRING) LIKE '7610%'
    THEN HCCL.`SubSegment`
    ELSE NULL
  END AS sourcing_sub_segment_name
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS `P`
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy AS BCCP
  ON CAST(`P`.`APPLICATION_ID` AS STRING) = BCCP.`ApplicationNumber`
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_SubChannel AS sb
  ON sb.`id` = BCCP.`SubChannelID`
LEFT JOIN (
  SELECT
    `Referrer_IdLG`,
    `Referrer_Id`,
    `Referrer_IdRM`,
    `ClientCode`,
    `CustomerId` AS reference_code,
    ROW_NUMBER() OVER (PARTITION BY `ClientCode` ORDER BY `Id` DESC NULLS FIRST) AS `RWN`
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Referrer_Detail
) AS BCRD
  ON BCCP.`ClientCode` = BCRD.`ClientCode` AND BCRD.`RWN` = 1
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Policy AS HCCP
  ON CAST(`P`.`APPLICATION_ID` AS STRING) = HCCP.`ApplicationNumber`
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
WHERE
  `P`.is_deleted = 'N'
  AND NOT CAST(`P`.`APPLICATION_ID` AS STRING) IN ('99999999999999')
  AND `P`.`VERSION` = 1
"""), ['ID', 'CODE', 'application_id', 'application_logged_date', 'upd_datetime_src', 'create_datetime_src', 'policy_number', 'CHANNEL_DESCR', 'bancaotc_referrer_id', 'bancaotc_channel', 'hdfclms_createdby', 'hdfclms_tsebdrcode', 'hdfclms_sub_channel', 'hdfclms_channel', 'bancaotclive_referrer_idlg', 'bancaotclive_referrer_idrm', 'bancaotclive_assignedtouser', 'bancaotclive_g_createduserrole', 'bancaotclive_g_sourcingtype', 'hdfclms_bankverifierid', 'wdms_branch_name', 'reference_code', 'cif_number', 'sourcing_segment_name', 'sourcing_sub_segment_name'])
    df_row1 = talend_schema(df_row1, [('ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('application_id', 'String'), ('application_logged_date', 'Date'), ('upd_datetime_src', 'Date'), ('create_datetime_src', 'Date'), ('policy_number', 'String'), ('CHANNEL_DESCR', 'String'), ('bancaotc_referrer_id', 'String'), ('bancaotc_channel', 'String'), ('hdfclms_createdby', 'String'), ('hdfclms_tsebdrcode', 'String'), ('hdfclms_sub_channel', 'String'), ('hdfclms_channel', 'String'), ('bancaotclive_referrer_idlg', 'String'), ('bancaotclive_referrer_idrm', 'String'), ('bancaotclive_assignedtouser', 'String'), ('bancaotclive_g_createduserrole', 'String'), ('bancaotclive_g_sourcingtype', 'String'), ('hdfclms_bankverifierid', 'String'), ('wdms_branch_name', 'String'), ('reference_code', 'String'), ('cif_number', 'String'), ('sourcing_segment_name', 'String'), ('sourcing_sub_segment_name', 'String')])
    # --- tPostgresqlInput tDBInput_5 (employee_master)
    df_row11 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(employee_code)) AS employee_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'sub_channel_id'])
    df_row11 = talend_schema(df_row11, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_6 (agent_to_channel_temp)
    df_row8 = by_position(read_sql(f"""
SELECT DISTINCT
  UPPER(TRIM(agent_code)) AS agent_code,
  UPPER(TRIM(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
"""), ['agent_code', 'sub_channel_id'])
    df_row8 = talend_schema(df_row8, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_7 (channel_master)
    df_row12 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row12 = talend_schema(df_row12, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_8 (employee_master)
    df_row13 = by_position(read_sql(f"""
SELECT
  employee_code,
  emp_branch_code,
  i_branch_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'emp_branch_code', 'i_branch_name'])
    df_row13 = talend_schema(df_row13, [('employee_code', 'String'), ('emp_branch_code', 'String'), ('i_branch_name', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row2.BASE_TABLE_ID")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row7.BASE_TABLE_ID")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row2.AGENT_CODE")), F.col("row7.AGENT_CODE")).otherwise(F.col("row2.AGENT_CODE"))).eqNullSafe(F.col("row8.agent_code")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row2.AM_RM_CODE")), F.col("row2.TELESALES_CODE")).otherwise(F.col("row2.AM_RM_CODE"))).eqNullSafe(F.col("row11.employee_code")), 'left')
    _lk = df_row24.alias('row24')
    _lk = dedupe_lookup(_lk, ['ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row24.ID")), 'left')
    _m = _m.withColumn("__var_agent_var", F.when(ISNULL(F.col("row2.AGENT_CODE")), F.col("row7.AGENT_CODE")).otherwise(F.col("row2.AGENT_CODE")))
    df_out1 = _m.select(
    F.col("row1.ID").alias('ID'),
    F.col("row1.CODE").alias('CODE'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_id").alias('application_form_id'),
    F.col("row1.application_id").alias('application_no'),
    F.col("row1.application_logged_date").alias('application_logged_date'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.policy_number").alias('policy_number'),
    F.col("__var_agent_var").alias('agent_code'),
    F.col("row2.TELESALES_CODE").alias('wdms_telesales_code'),
    F.when(ISNULL(F.col("row2.AM_RM_CODE")), F.col("row7.AM_RM_CODE")).otherwise(F.col("row2.AM_RM_CODE")).alias('wdms_am_rm_code'),
    F.col("row7.LG_CODE").alias('wdms_lg_code'),
    F.col("row7.LG_NAME").alias('wdms_lg_name'),
    F.col("row7.SP_CODE").alias('wdms_sp_code'),
    F.col("row7.SP_NAME").alias('wdms_sp_name'),
    F.col("row2.BM_CODE").alias('wdms_bm_code'),
    F.col("row2.AM_RM_MOBILE_NUMBER").alias('wdms_am_mobile_number'),
    F.col("row2.AM_RM_EMAIL").alias('wdms_am_email'),
    F.col("row2.AM_RM_NAME").alias('wdms_am_rm'),
    F.col("row7.BRANCH_NAME").alias('wdms_banca_branch'),
    F.col("row7.BRANCH_CODE").alias('wdms_banca_branch_code'),
    F.col("row7.BRANCH_CODE").alias('e_branch_code'),
    F.when(ISNULL(F.col("row8.sub_channel_id")), F.col("row11.sub_channel_id")).otherwise(F.col("row8.sub_channel_id")).alias('sub_channel_id'),
    F.col("row1.CHANNEL_DESCR").alias('CHANNEL_DESCR'),
    F.col("row7.LG_CODE").alias('partner_fls'),
    F.when(ISNULL(F.col("__var_agent_var")), F.col("row2.TELESALES_CODE")).otherwise(F.when(ISNULL(F.col("row2.AM_RM_CODE")), F.col("row7.AM_RM_CODE")).otherwise(F.col("row2.AM_RM_CODE"))).alias('emp_code'),
    F.col("row1.bancaotc_referrer_id").alias('bancaotc_referrer_id'),
    F.col("row1.bancaotc_channel").alias('bancaotc_channel'),
    F.col("row1.hdfclms_createdby").alias('hdfclms_createdby'),
    F.col("row1.hdfclms_tsebdrcode").alias('hdfclms_tsebdrcode'),
    F.col("row1.hdfclms_sub_channel").alias('hdfclms_sub_channel'),
    F.col("row1.hdfclms_channel").alias('hdfclms_channel'),
    F.col("row1.bancaotclive_referrer_idlg").alias('bancaotclive_referrer_idlg'),
    F.col("row1.bancaotclive_referrer_idrm").alias('bancaotclive_referrer_idrm'),
    F.col("row1.bancaotclive_assignedtouser").alias('bancaotclive_assignedtouser'),
    F.col("row1.bancaotclive_g_createduserrole").alias('bancaotclive_g_createduserrole'),
    F.col("row1.bancaotclive_g_sourcingtype").alias('bancaotclive_g_sourcingtype'),
    F.col("row1.hdfclms_bankverifierid").alias('hdfclms_bankverifierid'),
    F.col("row1.wdms_branch_name").alias('wdms_branch_name'),
    F.col("row1.reference_code").alias('reference_code'),
    F.col("row1.cif_number").alias('cif_number'),
    F.col("row24.lead_id").alias('bankleadid'),
    F.when(ISNULL(F.col("row2.AM_RM_CODE")), F.col("row7.AM_RM_CODE")).otherwise(F.col("row2.AM_RM_CODE")).alias('wdms_mb_rm_code'),
    F.col("row1.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("row1.sourcing_sub_segment_name").alias('sourcing_sub_segment_name')
)
    # --- tMap tMap_3
    _m = df_out1.alias('out1')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.sub_channel_id")).eqNullSafe(F.col("row12.sub_channel_id")), 'left')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out1.emp_code")).eqNullSafe(F.col("row13.employee_code")), 'left')
    _m = _m.withColumn("__var_var_channel", F.when(ISNULL(F.col("row12.channel_name")), F.when(ISNULL(F.col("out1.CHANNEL_DESCR")), F.lit('NA')).otherwise(F.col("out1.CHANNEL_DESCR"))).otherwise(F.col("row12.channel_name")))
    df_out2 = _m.select(
    F.col("out1.application_id").alias('application_id'),
    F.col("out1.application_form_id").alias('application_form_id'),
    F.col("out1.application_no").alias('application_no'),
    F.col("out1.application_logged_date").alias('application_logged_date'),
    F.col("out1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("out1.create_datetime_src").alias('create_datetime_src'),
    F.col("out1.policy_number").alias('policy_number'),
    F.col("out1.agent_code").alias('agent_code'),
    F.col("out1.wdms_telesales_code").alias('wdms_telesales_code'),
    F.col("out1.wdms_am_rm_code").alias('wdms_am_rm_code'),
    F.col("out1.wdms_lg_code").alias('wdms_lg_code'),
    F.col("out1.wdms_lg_name").alias('wdms_lg_name'),
    F.col("out1.wdms_sp_code").alias('wdms_sp_code'),
    F.col("out1.wdms_sp_name").alias('wdms_sp_name'),
    F.col("out1.wdms_bm_code").alias('wdms_bm_code'),
    F.col("out1.wdms_am_mobile_number").alias('wdms_am_mobile_number'),
    F.col("out1.wdms_am_email").alias('wdms_am_email'),
    F.col("out1.wdms_am_rm").alias('wdms_am_rm'),
    F.col("out1.wdms_banca_branch").alias('wdms_banca_branch'),
    F.col("out1.wdms_banca_branch_code").alias('wdms_banca_branch_code'),
    F.when(ISNULL(F.col("out1.e_branch_code")), F.lit('NA')).otherwise(F.col("out1.e_branch_code")).alias('e_branch_code'),
    F.when(((~ISNULL(F.col("__var_var_channel"))) & ((F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('DST')), F.lit(False)) | F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('Telesales')), F.lit(False))) | F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('Online')), F.lit(False)))), F.lit('SBU')).otherwise(F.col("__var_var_channel")).alias('channel_name'),
    F.when(ISNULL(F.col("row12.sub_channel_name")), F.when(ISNULL(F.col("out1.CHANNEL_DESCR")), F.lit('NA')).otherwise(F.col("out1.CHANNEL_DESCR"))).otherwise(F.col("row12.sub_channel_name")).alias('sub_channel_name'),
    F.when(ISNULL(F.col("row12.channel_name")), F.col("out1.CHANNEL_DESCR")).otherwise(F.col("row12.channel_name")).alias('source_channel'),
    F.when(ISNULL(F.col("row12.sub_channel_name")), F.col("out1.CHANNEL_DESCR")).otherwise(F.col("row12.sub_channel_name")).alias('source_sub_channel'),
    F.col("out1.partner_fls").alias('partner_fls'),
    F.when(ISNULL(F.col("out1.emp_code")), F.lit('NA')).otherwise(F.col("out1.emp_code")).alias('emp_code'),
    F.when(ISNULL(F.col("row13.emp_branch_code")), F.lit('NA')).otherwise(F.col("row13.emp_branch_code")).alias('i_branch_code'),
    F.when(ISNULL(F.col("row13.i_branch_name")), F.lit('NA')).otherwise(F.col("row13.i_branch_name")).alias('i_branch_name'),
    F.col("out1.bancaotc_referrer_id").alias('bancaotc_referrer_id'),
    F.col("out1.bancaotc_channel").alias('bancaotc_channel'),
    F.col("out1.hdfclms_createdby").alias('hdfclms_createdby'),
    F.col("out1.hdfclms_tsebdrcode").alias('hdfclms_tsebdrcode'),
    F.col("out1.hdfclms_sub_channel").alias('hdfclms_sub_channel'),
    F.col("out1.hdfclms_channel").alias('hdfclms_channel'),
    F.col("out1.bancaotclive_referrer_idlg").alias('bancaotclive_referrer_idlg'),
    F.col("out1.bancaotclive_referrer_idrm").alias('bancaotclive_referrer_idrm'),
    F.col("out1.bancaotclive_assignedtouser").alias('bancaotclive_assignedtouser'),
    F.col("out1.bancaotclive_g_createduserrole").alias('bancaotclive_g_createduserrole'),
    F.col("out1.bancaotclive_g_sourcingtype").alias('bancaotclive_g_sourcingtype'),
    F.col("out1.hdfclms_bankverifierid").alias('hdfclms_bankverifierid'),
    F.lit('OHI').alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('NEW APPLICATION').alias('business_type'),
    F.lit('NA').alias('certificate_number'),
    F.col("out1.wdms_sp_code").alias('sp_code'),
    F.col("out1.wdms_branch_name").alias('wdms_branch_name'),
    F.col("out1.reference_code").alias('reference_code'),
    F.col("out1.cif_number").alias('cif_number'),
    F.col("out1.bankleadid").alias('bankleadid'),
    F.col("out1.wdms_mb_rm_code").alias('wdms_mb_rm_code'),
    F.col("out1.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("out1.sourcing_sub_segment_name").alias('sourcing_sub_segment_name')
)
    # --- tPostgresqlOutput tDBOutput_2 (internal_external_branchemployee)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("application_id").alias("application_id"), F.col("application_form_id").alias("application_form_id"), F.col("application_no").alias("application_no"), F.col("application_logged_date").alias("application_logged_date"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("policy_number").alias("policy_number"), F.col("agent_code").alias("agent_code"), F.col("wdms_telesales_code").alias("wdms_telesales_code"), F.col("wdms_am_rm_code").alias("wdms_am_rm_code"), F.col("wdms_lg_code").alias("wdms_lg_code"), F.col("wdms_lg_name").alias("wdms_lg_name"), F.col("wdms_sp_code").alias("wdms_sp_code"), F.col("wdms_sp_name").alias("wdms_sp_name"), F.col("wdms_bm_code").alias("wdms_bm_code"), F.col("wdms_am_mobile_number").alias("wdms_am_mobile_number"), F.col("wdms_am_email").alias("wdms_am_email"), F.col("wdms_am_rm").alias("wdms_am_rm"), F.col("wdms_banca_branch").alias("wdms_banca_branch"), F.col("wdms_banca_branch_code").alias("wdms_banca_branch_code"), F.col("e_branch_code").alias("e_branch_code"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("source_channel").alias("source_channel"), F.col("source_sub_channel").alias("source_sub_channel"), F.col("partner_fls").alias("partner_fls"), F.col("emp_code").alias("emp_code"), F.col("i_branch_code").alias("i_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("bancaotc_referrer_id").alias("bancaotc_referrer_id"), F.col("bancaotc_channel").alias("bancaotc_channel"), F.col("hdfclms_createdby").alias("hdfclms_createdby"), F.col("hdfclms_tsebdrcode").alias("hdfclms_tsebdrcode"), F.col("hdfclms_sub_channel").alias("hdfclms_sub_channel"), F.col("hdfclms_channel").alias("hdfclms_channel"), F.col("bancaotclive_referrer_idlg").alias("bancaotclive_referrer_idlg"), F.col("bancaotclive_referrer_idrm").alias("bancaotclive_referrer_idrm"), F.col("bancaotclive_assignedtouser").alias("bancaotclive_assignedtouser"), F.col("bancaotclive_g_createduserrole").alias("bancaotclive_g_createduserrole"), F.col("bancaotclive_g_sourcingtype").alias("bancaotclive_g_sourcingtype"), F.col("hdfclms_bankverifierid").alias("hdfclms_bankverifierid"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("business_type").alias("business_type"), F.col("certificate_number").alias("certificate_number"), F.col("sp_code").alias("sp_code"), F.col("wdms_branch_name").alias("wdms_branch_name"), F.col("reference_code").alias("reference_code"), F.col("cif_number").alias("cif_number"), F.col("bankleadid").alias("bankleadid"), F.col("wdms_mb_rm_code").alias("wdms_mb_rm_code"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name")), _t, 'INSERT')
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
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy AS dr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON dr.`ApplicationNumber` = CAST(p.`APPLICATION_ID` AS STRING)
    AND p.is_deleted = 'N'
    AND dr.`REPLICATIONDATETIME` >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Policy AS dr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON dr.`ApplicationNumber` = CAST(p.`APPLICATION_ID` AS STRING)
    AND p.is_deleted = 'N'
    AND dr.`REPLICATIONDATETIME` >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Lead AS dr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON dr.`MaxAppNo` = CAST(p.`APPLICATION_ID` AS STRING)
    AND p.is_deleted = 'N'
    AND dr.`REPLICATIONDATETIME` >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Referrer_Detail AS dr
  JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy AS yt
    ON dr.`ClientCode` = yt.`ClientCode`
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON yt.`ApplicationNumber` = CAST(p.`APPLICATION_ID` AS STRING)
    AND p.is_deleted = 'N'
    AND dr.`REPLICATIONDATETIME` >= '{context.last_load_date}'
)
SELECT
  *
FROM INCREMENTAL_IDS
"""), ['base_id', 'base_code'])
    df_row22 = talend_schema(df_row22, [('base_id', 'BigDecimal'), ('base_code', 'BigDecimal')])
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_internal_external_branchemployee_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("base_id").alias("base_id"), F.col("base_code").alias("base_code")), _t, 'INSERT')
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
    'POL_POLICIES_BV',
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

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_10 (MAIN_AGENTDETAIL)
    df_row15 = by_position(read_sql(f"""
SELECT
  `BASE_TABLE_ID`,
  `AGENT_CODE`,
  `AM_RM_CODE`,
  `AM_RM_NAME`,
  `TELESALES_CODE`,
  `TELESALES_NAME`,
  `BM_CODE`,
  `AM_RM_MOBILE_NUMBER`,
  `AM_RM_EMAIL`
FROM (
  SELECT
    `BASE_TABLE_ID`,
    `START_DATE`,
    `AGENT_CODE`,
    `AM_RM_CODE`,
    `AM_RM_NAME`,
    `TELESALES_CODE`,
    `TELESALES_NAME`,
    `BM_CODE`,
    CAST(`AM_RM_MOBILE_NUMBER` AS STRING),
    `AM_RM_EMAIL`,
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
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_internal_external_branchemployee_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'AM_RM_CODE', 'AM_RM_NAME', 'TELESALES_CODE', 'TELESALES_NAME', 'BM_CODE', 'AM_RM_MOBILE_NUMBER', 'AM_RM_EMAIL'])
    df_row15 = talend_schema(df_row15, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('AM_RM_CODE', 'String'), ('AM_RM_NAME', 'String'), ('TELESALES_CODE', 'String'), ('TELESALES_NAME', 'String'), ('BM_CODE', 'String'), ('AM_RM_MOBILE_NUMBER', 'String'), ('AM_RM_EMAIL', 'String')])
    # --- tPostgresqlInput tDBInput_11 (MAIN_BANCADET)
    df_row16 = by_position(read_sql(f"""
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
    AND `BASE_TABLE_ID` IN (
      SELECT
        base_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_internal_external_branchemployee_incremental_id
    )
) AS `AB`
WHERE
  `RN` = 1
"""), ['BASE_TABLE_ID', 'AGENT_CODE', 'LG_CODE', 'LG_NAME', 'SP_CODE', 'SP_NAME', 'BRANCH_NAME', 'BRANCH_CODE', 'BANK_CUSTOMER_ID', 'AM_RM_CODE'])
    df_row16 = talend_schema(df_row16, [('BASE_TABLE_ID', 'BigDecimal'), ('AGENT_CODE', 'String'), ('LG_CODE', 'String'), ('LG_NAME', 'String'), ('SP_CODE', 'String'), ('SP_NAME', 'String'), ('BRANCH_NAME', 'String'), ('BRANCH_CODE', 'String'), ('BANK_CUSTOMER_ID', 'String'), ('AM_RM_CODE', 'String')])
    # --- tPostgresqlInput tDBInput_12 (agent_to_channel_temp)
    df_row17 = by_position(read_sql(f"""
SELECT DISTINCT
  UPPER(TRIM(agent_code)) AS agent_code,
  UPPER(TRIM(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
"""), ['agent_code', 'sub_channel_id'])
    df_row17 = talend_schema(df_row17, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_13 (employee_master)
    df_row18 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(employee_code)) AS employee_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'sub_channel_id'])
    df_row18 = talend_schema(df_row18, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_14 (channel_master)
    df_row19 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row19 = talend_schema(df_row19, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_15 (employee_master)
    df_row20 = by_position(read_sql(f"""
SELECT
  employee_code,
  emp_branch_code,
  i_branch_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master
"""), ['employee_code', 'emp_branch_code', 'i_branch_name'])
    df_row20 = talend_schema(df_row20, [('employee_code', 'String'), ('emp_branch_code', 'String'), ('i_branch_name', 'String')])
    # --- tPostgresqlInput tDBInput_16 (POL_POLICIES_DR_OTHERAGENTDETAILS_BV)
    df_row21 = by_position(read_sql(f"""
SELECT DISTINCT
  `P`.`ID`,
  OA.`LEAD_ID` AS lead_id
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS `P`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_OTHERAGENTDETAILS_BV AS OA
  ON OA.`BASE_TABLE_ID` = `P`.`ID` AND OA.is_deleted = 'N'
WHERE
  `P`.is_deleted = 'N'
  AND OA.`BASE_TABLE_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_internal_external_branchemployee_incremental_id
  )
"""), ['ID', 'lead_id'])
    df_row21 = talend_schema(df_row21, [('ID', 'BigDecimal'), ('lead_id', 'String')])
    # --- tPostgresqlInput tDBInput_9 (POL_POLICIES_BV)
    df_row14 = by_position(read_sql(f"""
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
)
SELECT
  `P`.`ID`,
  `P`.`CODE`,
  `P`.`DERIVED_APPLICATION_ID` AS application_id,
  `P`.`CREATION_DATE` AS application_logged_date,
  `P`.`LAST_UPDATED_DATE` AS upd_datetime_src,
  `P`.`CREATION_DATE` AS create_datetime_src,
  CAST(`P`.`POLICY_NUMBER` AS STRING) AS policy_number,
  `P`.`CHANNEL_DESCR`,
  CASE WHEN BCRD.`Referrer_Id` = '' THEN NULL ELSE BCRD.`Referrer_Id` END AS bancaotc_referrer_id,
  BCCP.`Channel` AS bancaotc_channel,
  CASE WHEN TRIM(HCCP.`CreatedBy`) = '' THEN NULL ELSE HCCP.`CreatedBy` END AS hdfclms_createdby,
  CASE WHEN TRIM(HCCL.`TSEBDRCode`) = '' THEN NULL ELSE HCCL.`TSEBDRCode` END AS hdfclms_tsebdrcode,
  CASE WHEN TRIM(HCCL.`SubChannel`) = '' THEN NULL ELSE HCCL.`SubChannel` END AS hdfclms_sub_channel,
  HCCL.`Channel` AS hdfclms_channel,
  CASE WHEN BCRD.`Referrer_IdLG` = '' THEN NULL ELSE BCRD.`Referrer_IdLG` END AS bancaotclive_referrer_idlg,
  BCRD.`Referrer_IdRM` AS bancaotclive_referrer_idrm,
  BCCP.`AssignedToUser` AS bancaotclive_assignedtouser,
  CASE
    WHEN TRIM(BCCP.`G_CreatedUserRole`) = ''
    THEN NULL
    ELSE BCCP.`G_CreatedUserRole`
  END AS bancaotclive_g_createduserrole,
  BCCP.`G_SourcingType` AS bancaotclive_g_sourcingtype,
  HCCL.`BankVerifierID` AS hdfclms_bankverifierid,
  `P`.`BRANCH_DESCR` AS wdms_branch_name,
  BCRD.reference_code,
  BCCP.`TPPI_CustomerId` AS cif_number,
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
  CASE
    WHEN COALESCE(NULLIF(TRIM(`P`.`RENEWAL_VERSION`), ''), '0') = '0'
    THEN 'NEW APPLICATION'
    WHEN CAST(COALESCE(NULLIF(TRIM(`P`.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) >= 1
    THEN 'RENEWAL'
  END AS business_type
FROM `POL_POLICIES_DERIVED` AS `P`
INNER JOIN `POL_POLICIES_BASE` AS BASE
  ON `P`.`DERIVED_APPLICATION_ID` = BASE.`DERIVED_APPLICATION_ID`
  AND `P`.`VERSION` = BASE.`MIN_VERSION`
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy AS BCCP
  ON CAST(`P`.`APPLICATION_ID` AS STRING) = BCCP.`ApplicationNumber`
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_SubChannel AS sb
  ON sb.`id` = BCCP.`SubChannelID`
LEFT JOIN (
  SELECT
    `Referrer_IdLG`,
    `Referrer_Id`,
    `Referrer_IdRM`,
    `ClientCode`,
    `CustomerId` AS reference_code,
    ROW_NUMBER() OVER (PARTITION BY `ClientCode` ORDER BY `Id` DESC NULLS FIRST) AS `RWN`
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Referrer_Detail
) AS BCRD
  ON BCCP.`ClientCode` = BCRD.`ClientCode` AND BCRD.`RWN` = 1
LEFT JOIN `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Policy AS HCCP
  ON CAST(`P`.`APPLICATION_ID` AS STRING) = HCCP.`ApplicationNumber`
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
WHERE
  `P`.`ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_internal_external_branchemployee_incremental_id
  )
"""), ['ID', 'CODE', 'application_id', 'application_logged_date', 'upd_datetime_src', 'create_datetime_src', 'policy_number', 'CHANNEL_DESCR', 'bancaotc_referrer_id', 'bancaotc_channel', 'hdfclms_createdby', 'hdfclms_tsebdrcode', 'hdfclms_sub_channel', 'hdfclms_channel', 'bancaotclive_referrer_idlg', 'bancaotclive_referrer_idrm', 'bancaotclive_assignedtouser', 'bancaotclive_g_createduserrole', 'bancaotclive_g_sourcingtype', 'hdfclms_bankverifierid', 'wdms_branch_name', 'reference_code', 'cif_number', 'sourcing_segment_name', 'sourcing_sub_segment_name', 'business_type'])
    df_row14 = talend_schema(df_row14, [('ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('application_id', 'String'), ('application_logged_date', 'Date'), ('upd_datetime_src', 'Date'), ('create_datetime_src', 'Date'), ('policy_number', 'String'), ('CHANNEL_DESCR', 'String'), ('bancaotc_referrer_id', 'String'), ('bancaotc_channel', 'String'), ('hdfclms_createdby', 'String'), ('hdfclms_tsebdrcode', 'String'), ('hdfclms_sub_channel', 'String'), ('hdfclms_channel', 'String'), ('bancaotclive_referrer_idlg', 'String'), ('bancaotclive_referrer_idrm', 'String'), ('bancaotclive_assignedtouser', 'String'), ('bancaotclive_g_createduserrole', 'String'), ('bancaotclive_g_sourcingtype', 'String'), ('hdfclms_bankverifierid', 'String'), ('wdms_branch_name', 'String'), ('reference_code', 'String'), ('cif_number', 'String'), ('sourcing_segment_name', 'String'), ('sourcing_sub_segment_name', 'String'), ('business_type', 'String')])
    # --- tMap tMap_4
    _m = df_row14.alias('row14')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.ID")).eqNullSafe(F.col("row15.BASE_TABLE_ID")), 'left')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['BASE_TABLE_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.ID")).eqNullSafe(F.col("row16.BASE_TABLE_ID")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row15.AGENT_CODE")), F.col("row16.AGENT_CODE")).otherwise(F.col("row15.AGENT_CODE"))).eqNullSafe(F.col("row17.agent_code")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row15.AM_RM_CODE")), F.col("row15.TELESALES_CODE")).otherwise(F.col("row15.AM_RM_CODE"))).eqNullSafe(F.col("row18.employee_code")), 'left')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row14.ID")).eqNullSafe(F.col("row21.ID")), 'left')
    _m = _m.withColumn("__var_agent_var", F.when(ISNULL(F.col("row15.AGENT_CODE")), F.col("row16.AGENT_CODE")).otherwise(F.col("row15.AGENT_CODE")))
    df_copyOfout1_0 = _m.select(
    F.col("row14.ID").alias('ID'),
    F.col("row14.CODE").alias('CODE'),
    F.col("row14.application_id").alias('application_id'),
    F.col("row14.application_id").alias('application_form_id'),
    F.col("row14.application_id").alias('application_no'),
    F.col("row14.application_logged_date").alias('application_logged_date'),
    F.col("row14.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row14.create_datetime_src").alias('create_datetime_src'),
    F.col("row14.policy_number").alias('policy_number'),
    F.col("__var_agent_var").alias('agent_code'),
    F.col("row15.TELESALES_CODE").alias('wdms_telesales_code'),
    F.when(ISNULL(F.col("row15.AM_RM_CODE")), F.col("row16.AM_RM_CODE")).otherwise(F.col("row15.AM_RM_CODE")).alias('wdms_am_rm_code'),
    F.col("row16.LG_CODE").alias('wdms_lg_code'),
    F.col("row16.LG_NAME").alias('wdms_lg_name'),
    F.col("row16.SP_CODE").alias('wdms_sp_code'),
    F.col("row16.SP_NAME").alias('wdms_sp_name'),
    F.col("row15.BM_CODE").alias('wdms_bm_code'),
    F.col("row15.AM_RM_MOBILE_NUMBER").alias('wdms_am_mobile_number'),
    F.col("row15.AM_RM_EMAIL").alias('wdms_am_email'),
    F.col("row15.AM_RM_NAME").alias('wdms_am_rm'),
    F.col("row16.BRANCH_NAME").alias('wdms_banca_branch'),
    F.col("row16.BRANCH_CODE").alias('wdms_banca_branch_code'),
    F.col("row16.BRANCH_CODE").alias('e_branch_code'),
    F.when(ISNULL(F.col("row17.sub_channel_id")), F.col("row18.sub_channel_id")).otherwise(F.col("row17.sub_channel_id")).alias('sub_channel_id'),
    F.col("row14.CHANNEL_DESCR").alias('CHANNEL_DESCR'),
    F.col("row16.LG_CODE").alias('partner_fls'),
    F.when(ISNULL(F.col("__var_agent_var")), F.col("row15.TELESALES_CODE")).otherwise(F.when(ISNULL(F.col("row15.AM_RM_CODE")), F.col("row16.AM_RM_CODE")).otherwise(F.col("row15.AM_RM_CODE"))).alias('emp_code'),
    F.col("row14.bancaotc_referrer_id").alias('bancaotc_referrer_id'),
    F.col("row14.bancaotc_channel").alias('bancaotc_channel'),
    F.col("row14.hdfclms_createdby").alias('hdfclms_createdby'),
    F.col("row14.hdfclms_tsebdrcode").alias('hdfclms_tsebdrcode'),
    F.col("row14.hdfclms_sub_channel").alias('hdfclms_sub_channel'),
    F.col("row14.hdfclms_channel").alias('hdfclms_channel'),
    F.col("row14.bancaotclive_referrer_idlg").alias('bancaotclive_referrer_idlg'),
    F.col("row14.bancaotclive_referrer_idrm").alias('bancaotclive_referrer_idrm'),
    F.col("row14.bancaotclive_assignedtouser").alias('bancaotclive_assignedtouser'),
    F.col("row14.bancaotclive_g_createduserrole").alias('bancaotclive_g_createduserrole'),
    F.col("row14.bancaotclive_g_sourcingtype").alias('bancaotclive_g_sourcingtype'),
    F.col("row14.hdfclms_bankverifierid").alias('hdfclms_bankverifierid'),
    F.col("row14.wdms_branch_name").alias('wdms_branch_name'),
    F.col("row14.reference_code").alias('reference_code'),
    F.col("row14.cif_number").alias('cif_number'),
    F.col("row21.lead_id").alias('bankleadid'),
    F.when(ISNULL(F.col("row15.AM_RM_CODE")), F.col("row16.AM_RM_CODE")).otherwise(F.col("row15.AM_RM_CODE")).alias('wdms_mb_rm_code'),
    F.col("row14.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("row14.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    F.col("row14.business_type").alias('business_type')
)
    # --- tMap tMap_5
    _m = df_copyOfout1_0.alias('copyOfout1_0')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("copyOfout1_0.sub_channel_id")).eqNullSafe(F.col("row19.sub_channel_id")), 'left')
    _lk = df_row20.alias('row20')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("copyOfout1_0.emp_code")).eqNullSafe(F.col("row20.employee_code")), 'left')
    _m = _m.withColumn("__var_var_channel", F.when(ISNULL(F.col("row19.channel_name")), F.when(ISNULL(F.col("copyOfout1_0.CHANNEL_DESCR")), F.lit('NA')).otherwise(F.col("copyOfout1_0.CHANNEL_DESCR"))).otherwise(F.col("row19.channel_name")))
    df_copyOfout2 = _m.select(
    F.col("copyOfout1_0.application_id").alias('application_id'),
    F.col("copyOfout1_0.application_form_id").alias('application_form_id'),
    F.col("copyOfout1_0.application_no").alias('application_no'),
    F.col("copyOfout1_0.application_logged_date").alias('application_logged_date'),
    F.col("copyOfout1_0.upd_datetime_src").alias('upd_datetime_src'),
    F.col("copyOfout1_0.create_datetime_src").alias('create_datetime_src'),
    F.col("copyOfout1_0.policy_number").alias('policy_number'),
    F.col("copyOfout1_0.agent_code").alias('agent_code'),
    F.col("copyOfout1_0.wdms_telesales_code").alias('wdms_telesales_code'),
    F.col("copyOfout1_0.wdms_am_rm_code").alias('wdms_am_rm_code'),
    F.col("copyOfout1_0.wdms_lg_code").alias('wdms_lg_code'),
    F.col("copyOfout1_0.wdms_lg_name").alias('wdms_lg_name'),
    F.col("copyOfout1_0.wdms_sp_code").alias('wdms_sp_code'),
    F.col("copyOfout1_0.wdms_sp_name").alias('wdms_sp_name'),
    F.col("copyOfout1_0.wdms_bm_code").alias('wdms_bm_code'),
    F.col("copyOfout1_0.wdms_am_mobile_number").alias('wdms_am_mobile_number'),
    F.col("copyOfout1_0.wdms_am_email").alias('wdms_am_email'),
    F.col("copyOfout1_0.wdms_am_rm").alias('wdms_am_rm'),
    F.col("copyOfout1_0.wdms_banca_branch").alias('wdms_banca_branch'),
    F.col("copyOfout1_0.wdms_banca_branch_code").alias('wdms_banca_branch_code'),
    F.when(ISNULL(F.col("copyOfout1_0.e_branch_code")), F.lit('NA')).otherwise(F.col("copyOfout1_0.e_branch_code")).alias('e_branch_code'),
    F.when(((~ISNULL(F.col("__var_var_channel"))) & ((F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('DST')), F.lit(False)) | F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('Telesales')), F.lit(False))) | F.coalesce(F.lower(TRIM(F.col("__var_var_channel"))) == F.lower(F.lit('Online')), F.lit(False)))), F.lit('SBU')).otherwise(F.col("__var_var_channel")).alias('channel_name'),
    F.when(ISNULL(F.col("row19.sub_channel_name")), F.when(ISNULL(F.col("copyOfout1_0.CHANNEL_DESCR")), F.lit('NA')).otherwise(F.col("copyOfout1_0.CHANNEL_DESCR"))).otherwise(F.col("row19.sub_channel_name")).alias('sub_channel_name'),
    F.when(ISNULL(F.col("row19.channel_name")), F.col("copyOfout1_0.CHANNEL_DESCR")).otherwise(F.col("row19.channel_name")).alias('source_channel'),
    F.when(ISNULL(F.col("row19.sub_channel_name")), F.col("copyOfout1_0.CHANNEL_DESCR")).otherwise(F.col("row19.sub_channel_name")).alias('source_sub_channel'),
    F.col("copyOfout1_0.partner_fls").alias('partner_fls'),
    F.when(ISNULL(F.col("copyOfout1_0.emp_code")), F.lit('NA')).otherwise(F.col("copyOfout1_0.emp_code")).alias('emp_code'),
    F.when(ISNULL(F.col("row20.emp_branch_code")), F.lit('NA')).otherwise(F.col("row20.emp_branch_code")).alias('i_branch_code'),
    F.when(ISNULL(F.col("row20.i_branch_name")), F.lit('NA')).otherwise(F.col("row20.i_branch_name")).alias('i_branch_name'),
    F.col("copyOfout1_0.bancaotc_referrer_id").alias('bancaotc_referrer_id'),
    F.col("copyOfout1_0.bancaotc_channel").alias('bancaotc_channel'),
    F.col("copyOfout1_0.hdfclms_createdby").alias('hdfclms_createdby'),
    F.col("copyOfout1_0.hdfclms_tsebdrcode").alias('hdfclms_tsebdrcode'),
    F.col("copyOfout1_0.hdfclms_sub_channel").alias('hdfclms_sub_channel'),
    F.col("copyOfout1_0.hdfclms_channel").alias('hdfclms_channel'),
    F.col("copyOfout1_0.bancaotclive_referrer_idlg").alias('bancaotclive_referrer_idlg'),
    F.col("copyOfout1_0.bancaotclive_referrer_idrm").alias('bancaotclive_referrer_idrm'),
    F.col("copyOfout1_0.bancaotclive_assignedtouser").alias('bancaotclive_assignedtouser'),
    F.col("copyOfout1_0.bancaotclive_g_createduserrole").alias('bancaotclive_g_createduserrole'),
    F.col("copyOfout1_0.bancaotclive_g_sourcingtype").alias('bancaotclive_g_sourcingtype'),
    F.col("copyOfout1_0.hdfclms_bankverifierid").alias('hdfclms_bankverifierid'),
    F.lit('OHI').alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("copyOfout1_0.business_type").alias('business_type'),
    F.lit('NA').alias('certificate_number'),
    F.col("copyOfout1_0.wdms_sp_code").alias('sp_code'),
    F.col("copyOfout1_0.wdms_branch_name").alias('wdms_branch_name'),
    F.col("copyOfout1_0.reference_code").alias('reference_code'),
    F.col("copyOfout1_0.cif_number").alias('cif_number'),
    F.col("copyOfout1_0.bankleadid").alias('bankleadid'),
    F.col("copyOfout1_0.wdms_mb_rm_code").alias('wdms_mb_rm_code'),
    F.col("copyOfout1_0.sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("copyOfout1_0.sourcing_sub_segment_name").alias('sourcing_sub_segment_name')
)
    # --- tPostgresqlOutput tDBOutput_8 (internal_external_branchemployee)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout2.select(F.col("application_id").alias("application_id"), F.col("application_form_id").alias("application_form_id"), F.col("application_no").alias("application_no"), F.col("application_logged_date").alias("application_logged_date"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("policy_number").alias("policy_number"), F.col("agent_code").alias("agent_code"), F.col("wdms_telesales_code").alias("wdms_telesales_code"), F.col("wdms_am_rm_code").alias("wdms_am_rm_code"), F.col("wdms_lg_code").alias("wdms_lg_code"), F.col("wdms_lg_name").alias("wdms_lg_name"), F.col("wdms_sp_code").alias("wdms_sp_code"), F.col("wdms_sp_name").alias("wdms_sp_name"), F.col("wdms_bm_code").alias("wdms_bm_code"), F.col("wdms_am_mobile_number").alias("wdms_am_mobile_number"), F.col("wdms_am_email").alias("wdms_am_email"), F.col("wdms_am_rm").alias("wdms_am_rm"), F.col("wdms_banca_branch").alias("wdms_banca_branch"), F.col("wdms_banca_branch_code").alias("wdms_banca_branch_code"), F.col("e_branch_code").alias("e_branch_code"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("source_channel").alias("source_channel"), F.col("source_sub_channel").alias("source_sub_channel"), F.col("partner_fls").alias("partner_fls"), F.col("emp_code").alias("emp_code"), F.col("i_branch_code").alias("i_branch_code"), F.col("i_branch_name").alias("i_branch_name"), F.col("bancaotc_referrer_id").alias("bancaotc_referrer_id"), F.col("bancaotc_channel").alias("bancaotc_channel"), F.col("hdfclms_createdby").alias("hdfclms_createdby"), F.col("hdfclms_tsebdrcode").alias("hdfclms_tsebdrcode"), F.col("hdfclms_sub_channel").alias("hdfclms_sub_channel"), F.col("hdfclms_channel").alias("hdfclms_channel"), F.col("bancaotclive_referrer_idlg").alias("bancaotclive_referrer_idlg"), F.col("bancaotclive_referrer_idrm").alias("bancaotclive_referrer_idrm"), F.col("bancaotclive_assignedtouser").alias("bancaotclive_assignedtouser"), F.col("bancaotclive_g_createduserrole").alias("bancaotclive_g_createduserrole"), F.col("bancaotclive_g_sourcingtype").alias("bancaotclive_g_sourcingtype"), F.col("hdfclms_bankverifierid").alias("hdfclms_bankverifierid"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("business_type").alias("business_type"), F.col("certificate_number").alias("certificate_number"), F.col("sp_code").alias("sp_code"), F.col("wdms_branch_name").alias("wdms_branch_name"), F.col("reference_code").alias("reference_code"), F.col("cif_number").alias("cif_number"), F.col("bankleadid").alias("bankleadid"), F.col("wdms_mb_rm_code").alias("wdms_mb_rm_code"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name")), _t, 'UPDATE_OR_INSERT', keys=['application_id'])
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
