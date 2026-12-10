# Databricks notebook source
# Translated from Talend job ohi_claim_data 0.3 (ohi_claim_data/process/ohi_claim_data_0.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'ohi_claim_data'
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
 'sourcedbmainschema': 'OHI_CLAIM',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'table_name': None,
 'target_table_name': 'ohi_claim_data',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_ohi_claim_data.csv"',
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
    df_row1 = by_position(read_sql(f"""
WITH `REL_ADDRESSES_BV` AS (
  SELECT
    `REL_ADDRESSES_BV`.`RELA_ID`,
    `REL_ADDRESSES_BV`.`CITY`,
    ROW_NUMBER() OVER (
      PARTITION BY `REL_ADDRESSES_BV`.`RELA_ID`
      ORDER BY `REL_ADDRESSES_BV`.`LAST_UPDATED_DATE` DESC NULLS FIRST
    ) AS `RN`
  FROM `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.REL_ADDRESSES_BV
  WHERE
    `REL_ADDRESSES_BV`.is_deleted = 'N'
), `CLA_CLAIM_LINES_BV` AS (
  SELECT
    `CLA_CLAIM_LINES_BV`.`CLAI_ID`,
    `CLA_CLAIM_LINES_BV`.`PROC_ID`,
    `CLA_CLAIM_LINES_BV`.`PROCEDURE_CODE`,
    `CLA_CLAIM_LINES_BV`.`PROCEDURE2_CODE`,
    `CLA_CLAIM_LINES_BV`.`PROCEDURE3_CODE`,
    ROW_NUMBER() OVER (
      PARTITION BY `CLA_CLAIM_LINES_BV`.`CLAI_ID`
      ORDER BY `CLA_CLAIM_LINES_BV`.`LAST_UPDATED_DATE` DESC NULLS FIRST
    ) AS `RN`
  FROM `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_CLAIM_LINES_BV
  WHERE
    `CLA_CLAIM_LINES_BV`.is_deleted = 'N'
), `CTR_CLAIMS_BV` AS (
  SELECT
    `CTR_CLAIMS_BV`.`CODE`,
    `CTR_CLAIMS_BV`.`VERSION`,
    `CTR_CLAIMS_BV`.`FORM_CODE`,
    ROW_NUMBER() OVER (
      PARTITION BY `CTR_CLAIMS_BV`.`CODE`
      ORDER BY `CTR_CLAIMS_BV`.`VERSION` DESC NULLS FIRST, `CTR_CLAIMS_BV`.`LAST_UPDATED_DATE` DESC NULLS FIRST
    ) AS `RN`
  FROM `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CTR_CLAIMS_BV
  WHERE
    `CTR_CLAIMS_BV`.is_deleted = 'N'
), `CLA_CLAIM_DIAGNOSES_BV` AS (
  SELECT
    `CLA_CLAIM_DIAGNOSES_BV`.`CLAI_ID`,
    `CLA_CLAIM_DIAGNOSES_BV`.`DIAG_ID`,
    ROW_NUMBER() OVER (
      PARTITION BY `CLA_CLAIM_DIAGNOSES_BV`.`CLAI_ID`
      ORDER BY `CLA_CLAIM_DIAGNOSES_BV`.`LAST_UPDATED_DATE` DESC NULLS FIRST
    ) AS `RN`
  FROM `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_CLAIM_DIAGNOSES_BV
  WHERE
    `CLA_CLAIM_DIAGNOSES_BV`.is_deleted = 'N'
)
SELECT
  `CC`.`CODE` AS `CLAIM`,
  COALESCE(`CT`.`VERSION`, CAST(1 AS DECIMAL)) AS `VERSION`,
  CASE
    WHEN UPPER(TRIM(`CC`.`PROCESS_TYPE`)) = 'C'
    THEN 'CLAIM'
    WHEN UPPER(TRIM(`CC`.`PROCESS_TYPE`)) = 'R'
    THEN 'RESERVATION'
    ELSE NULL
  END AS `PROCESS_TYPE`,
  CASE WHEN UPPER(TRIM(`CC`.`TYPE`)) = 'P' THEN 'Cashless' ELSE 'Reimbursement' END AS `TYPE`,
  `CT`.`FORM_CODE` AS `CLAIMFORMCODE`,
  `CC`.`WORKTYPE`,
  `CC`.`WORKTYPE_DESCR` AS `WORKTYPE_DESCRIPTION`,
  `RP`.`CODE` AS `PROVIDER_CODE`,
  `RP`.`NAME` AS `PROVIDER_NAME`,
  `OIE`.`CODE` AS `MEMBERCODE`,
  `RR`.`INITIALS`,
  `RR`.`FIRST_NAME`,
  `RR`.`MIDDLE_NAME`,
  `RR`.`NAME`,
  `RR`.`SUFFIX`,
  `RR`.`GENDER`,
  `CC`.`AGE` AS `CLAIMANTAGE`,
  `RA`.`CITY`,
  `CC`.`PLAN_NAME`,
  `CPP`.`ENROLLMENT_PRODUCT_CODE` AS `POLICY_PRODUCT`,
  `CPP`.`POLICY_CODE`,
  `CPP`.`POL_START_DATE`,
  `CPP`.`POL_END_DATE`,
  `CC`.`RECEIPT_DATE`,
  `CC`.`ADMISSION_DATE`,
  `CC`.`DISCHARGE_DATE`,
  `CC`.`STATUS` AS `CLAIM_STATUS`,
  `CC`.`CLAIM_FUNCTIONAL_STATUS`,
  `CC`.`CLAIM_FUNCTIONAL_STATUS_DESCR`,
  `CC`.`DIRECT_SETTLEMENT_STATUS`,
  `CC`.`DIRECT_SETTLEMENT_STATUS_DESCR`,
  `CC`.`VAS_INDICATOR`,
  `CC`.`TOTAL_CLAIMED_AMOUNT`,
  `CC`.`TOTAL_ALLOWED_AMOUNT`,
  CAST(`CC`.`TOTAL_COVERED_AMOUNT` AS DECIMAL) AS `TOTAL_COVERED_AMOUNT`,
  `CC`.`TOTAL_PRE_AUTH_APPROVED_AMOUNT`,
  `SUMINSURED`.`SUMINSURED`,
  COALESCE(`P`.`CODE`, `CL`.`PROCEDURE_CODE`, `CL`.`PROCEDURE2_CODE`, `CL`.`PROCEDURE3_CODE`) AS `PROCEDURE_CODE`,
  COALESCE(`P`.`LONG_DESC`, `P`.`DESCR`) AS `PROCEDURE_DESCRIPTION`,
  `OD`.`CATEGORY_DESCR`,
  `OD`.`SUB_CATEGORY`,
  `OD`.`SUB_CATEGORY_DESCR`,
  `OD`.`META_CATEGORY`,
  `OD`.`META_CATEGORY_DESCR`,
  `CC`.`POLICY_NUMBER`,
  `CC`.`LINE_OF_BUSINESS`,
  `CC`.`PREAUTH_STATUS`,
  `CC`.`PREAUTH_STATUS_DESCR`,
  4 AS `RI_RATE`,
  CAST(`CC`.`TOTAL_COVERED_AMOUNT` AS DECIMAL) AS `Reserve_Amount`,
  0.04 * CAST(`CC`.`TOTAL_COVERED_AMOUNT` AS DECIMAL) AS `RIValue`,
  CASE
    WHEN `CC`.`PREAUTH_STATUS` = 'PA02' AND `CC`.`PROCESS_TYPE` = 'R'
    THEN 'Reserve created for approved amount'
    WHEN `CC`.`PREAUTH_STATUS` <> 'PA02' AND `CC`.`PROCESS_TYPE` = 'R'
    THEN 'Reserve created as Minimum of Requested amount, Balance SA'
    ELSE NULL
  END AS `Reserve_Remarks`,
  CURRENT_TIMESTAMP() AS `LAST_REFRESH`,
  CURRENT_TIMESTAMP() AS `LAST_UPDATED_DATE_AND_TIME`
FROM `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_CLAIMS_BV AS `CC`
LEFT JOIN `CTR_CLAIMS_BV` AS `CT`
  ON `CC`.`CODE` = `CT`.`CODE` AND `CT`.`RN` = 1
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.REL_PROVIDERS_BV AS `RP`
  ON `CC`.`PROV_ID_SERVICE` = `RP`.`ID` AND `RP`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.OHI_INSURABLE_ENTITIES_BV AS `OIE`
  ON `CC`.`INSE_ID` = `OIE`.`ID` AND `OIE`.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.REL_RELATIONS_BV AS `RR`
  ON `OIE`.`CODE` = `RR`.`CODE` AND `RR`.is_deleted = 'N'
LEFT JOIN `REL_ADDRESSES_BV` AS `RA`
  ON `RR`.`ID` = `RA`.`RELA_ID` AND `RA`.`RN` = 1
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_POLICY_PRODUCTS_BV AS `CPP`
  ON `CC`.`ID` = `CPP`.`CLAI_ID` AND `CPP`.is_deleted = 'N'
LEFT JOIN (
  SELECT
    `CLA_POLICY_PROD_PARAMETERS_BV`.`POLP_ID`,
    MAX(CAST(`CLA_POLICY_PROD_PARAMETERS_BV`.`AMOUNT` AS DECIMAL)) AS `SUMINSURED`
  FROM `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_POLICY_PROD_PARAMETERS_BV
  WHERE
    `CLA_POLICY_PROD_PARAMETERS_BV`.`ALIAS_CODE` = 'BASE_SUM_INSURED'
    AND `CLA_POLICY_PROD_PARAMETERS_BV`.is_deleted = 'N'
  GROUP BY
    `CLA_POLICY_PROD_PARAMETERS_BV`.`POLP_ID`
) AS `SUMINSURED`
  ON `CPP`.`ID` = `SUMINSURED`.`POLP_ID`
LEFT JOIN `CLA_CLAIM_DIAGNOSES_BV` AS `CCD`
  ON `CC`.`ID` = `CCD`.`CLAI_ID` AND `CCD`.`RN` = 1
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.OHI_DIAGNOSES_BV AS `OD`
  ON `CCD`.`DIAG_ID` = `OD`.`ID` AND `OD`.is_deleted = 'N'
LEFT JOIN `CLA_CLAIM_LINES_BV` AS `CL`
  ON `CC`.`ID` = `CL`.`CLAI_ID` AND `CL`.`RN` = 1
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.OHI_PROCEDURES_BV AS `P`
  ON `P`.`ID` = `CL`.`PROC_ID` AND `P`.is_deleted = 'N'
WHERE
  `CC`.is_deleted = 'N' /* LIMIT 5 */
"""), ['CLAIM', 'VERSION', 'PROCESS_TYPE', 'TYPE', 'CLAIMFORMCODE', 'WORKTYPE', 'WORKTYPE_DESCRIPTION', 'PROVIDER_CODE', 'PROVIDER_NAME', 'MEMBERCODE', 'INITIALS', 'FIRST_NAME', 'MIDDLE_NAME', 'NAME', 'SUFFIX', 'GENDER', 'CLAIMANTAGE', 'CITY', 'PLAN_NAME', 'POLICY_PRODUCT', 'POLICY_CODE', 'POL_START_DATE', 'POL_END_DATE', 'RECEIPT_DATE', 'ADMISSION_DATE', 'DISCHARGE_DATE', 'CLAIM_STATUS', 'CLAIM_FUNCTIONAL_STATUS', 'CLAIM_FUNCTIONAL_STATUS_DESCR', 'DIRECT_SETTLEMENT_STATUS', 'DIRECT_SETTLEMENT_STATUS_DESCR', 'VAS_INDICATOR', 'TOTAL_CLAIMED_AMOUNT', 'TOTAL_ALLOWED_AMOUNT', 'TOTAL_COVERED_AMOUNT', 'TOTAL_PRE_AUTH_APPROVED_AMOUNT', 'SUMINSURED', 'PROCEDURE_CODE', 'PROCEDURE_DESCRIPTION', 'CATEGORY_DESCR', 'SUB_CATEGORY', 'SUB_CATEGORY_DESCR', 'META_CATEGORY', 'META_CATEGORY_DESCR', 'POLICY_NUMBER', 'LINE_OF_BUSINESS', 'PREAUTH_STATUS', 'PREAUTH_STATUS_DESCR', 'RI_RATE', 'Reserve_Amount', 'RIValue', 'Reserve_Remarks', 'LAST_REFRESH', 'LAST_UPDATED_DATE_AND_TIME'])
    df_row1 = talend_schema(df_row1, [('CLAIM', 'String'), ('VERSION', 'BigDecimal'), ('PROCESS_TYPE', 'String'), ('TYPE', 'String'), ('CLAIMFORMCODE', 'String'), ('WORKTYPE', 'String'), ('WORKTYPE_DESCRIPTION', 'String'), ('PROVIDER_CODE', 'BigDecimal'), ('PROVIDER_NAME', 'String'), ('MEMBERCODE', 'String'), ('INITIALS', 'String'), ('FIRST_NAME', 'String'), ('MIDDLE_NAME', 'String'), ('NAME', 'String'), ('SUFFIX', 'String'), ('GENDER', 'String'), ('CLAIMANTAGE', 'BigDecimal'), ('CITY', 'String'), ('PLAN_NAME', 'String'), ('POLICY_PRODUCT', 'String'), ('POLICY_CODE', 'BigDecimal'), ('POL_START_DATE', 'Date'), ('POL_END_DATE', 'Date'), ('RECEIPT_DATE', 'Date'), ('ADMISSION_DATE', 'Date'), ('DISCHARGE_DATE', 'Date'), ('CLAIM_STATUS', 'String'), ('CLAIM_FUNCTIONAL_STATUS', 'String'), ('CLAIM_FUNCTIONAL_STATUS_DESCR', 'String'), ('DIRECT_SETTLEMENT_STATUS', 'String'), ('DIRECT_SETTLEMENT_STATUS_DESCR', 'String'), ('VAS_INDICATOR', 'String'), ('TOTAL_CLAIMED_AMOUNT', 'BigDecimal'), ('TOTAL_ALLOWED_AMOUNT', 'BigDecimal'), ('TOTAL_COVERED_AMOUNT', 'BigDecimal'), ('TOTAL_PRE_AUTH_APPROVED_AMOUNT', 'BigDecimal'), ('SUMINSURED', 'BigDecimal'), ('PROCEDURE_CODE', 'String'), ('PROCEDURE_DESCRIPTION', 'String'), ('CATEGORY_DESCR', 'String'), ('SUB_CATEGORY', 'String'), ('SUB_CATEGORY_DESCR', 'String'), ('META_CATEGORY', 'String'), ('META_CATEGORY_DESCR', 'String'), ('POLICY_NUMBER', 'BigDecimal'), ('LINE_OF_BUSINESS', 'String'), ('PREAUTH_STATUS', 'String'), ('PREAUTH_STATUS_DESCR', 'String'), ('RI_RATE', 'Integer'), ('Reserve_Amount', 'BigDecimal'), ('RIValue', 'BigDecimal'), ('Reserve_Remarks', 'String'), ('LAST_REFRESH', 'Date'), ('LAST_UPDATED_DATE_AND_TIME', 'Date')])
    # --- tPostgresqlOutput tDBOutput_2 (ohi_login_data)
    _t = f"nivabupa_{env}_ohi_catalog.nivabupa_ohi_curated.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row1.select(F.col("CLAIM").alias("CLAIM"), F.col("VERSION").alias("VERSION"), F.col("PROCESS_TYPE").alias("PROCESS_TYPE"), F.col("TYPE").alias("TYPE"), F.col("CLAIMFORMCODE").alias("CLAIMFORMCODE"), F.col("WORKTYPE").alias("WORKTYPE"), F.col("WORKTYPE_DESCRIPTION").alias("WORKTYPE_DESCRIPTION"), F.col("PROVIDER_CODE").alias("PROVIDER_CODE"), F.col("PROVIDER_NAME").alias("PROVIDER_NAME"), F.col("MEMBERCODE").alias("MEMBERCODE"), F.col("INITIALS").alias("INITIALS"), F.col("FIRST_NAME").alias("FIRST_NAME"), F.col("MIDDLE_NAME").alias("MIDDLE_NAME"), F.col("NAME").alias("NAME"), F.col("SUFFIX").alias("SUFFIX"), F.col("GENDER").alias("GENDER"), F.col("CLAIMANTAGE").alias("CLAIMANTAGE"), F.col("CITY").alias("CITY"), F.col("PLAN_NAME").alias("PLAN_NAME"), F.col("POLICY_PRODUCT").alias("POLICY_PRODUCT"), F.col("POLICY_CODE").alias("POLICY_CODE"), F.col("POL_START_DATE").alias("POL_START_DATE"), F.col("POL_END_DATE").alias("POL_END_DATE"), F.col("RECEIPT_DATE").alias("RECEIPT_DATE"), F.col("ADMISSION_DATE").alias("ADMISSION_DATE"), F.col("DISCHARGE_DATE").alias("DISCHARGE_DATE"), F.col("CLAIM_STATUS").alias("CLAIM_STATUS"), F.col("CLAIM_FUNCTIONAL_STATUS").alias("CLAIM_FUNCTIONAL_STATUS"), F.col("CLAIM_FUNCTIONAL_STATUS_DESCR").alias("CLAIM_FUNCTIONAL_STATUS_DESCR"), F.col("DIRECT_SETTLEMENT_STATUS").alias("DIRECT_SETTLEMENT_STATUS"), F.col("DIRECT_SETTLEMENT_STATUS_DESCR").alias("DIRECT_SETTLEMENT_STATUS_DESCR"), F.col("VAS_INDICATOR").alias("VAS_INDICATOR"), F.col("TOTAL_CLAIMED_AMOUNT").alias("TOTAL_CLAIMED_AMOUNT"), F.col("TOTAL_ALLOWED_AMOUNT").alias("TOTAL_ALLOWED_AMOUNT"), F.col("TOTAL_COVERED_AMOUNT").alias("TOTAL_COVERED_AMOUNT"), F.col("TOTAL_PRE_AUTH_APPROVED_AMOUNT").alias("TOTAL_PRE_AUTH_APPROVED_AMOUNT"), F.col("SUMINSURED").alias("SUMINSURED"), F.col("PROCEDURE_CODE").alias("PROCEDURE_CODE"), F.col("PROCEDURE_DESCRIPTION").alias("PROCEDURE_DESCRIPTION"), F.col("CATEGORY_DESCR").alias("CATEGORY_DESCR"), F.col("SUB_CATEGORY").alias("SUB_CATEGORY"), F.col("SUB_CATEGORY_DESCR").alias("SUB_CATEGORY_DESCR"), F.col("META_CATEGORY").alias("META_CATEGORY"), F.col("META_CATEGORY_DESCR").alias("META_CATEGORY_DESCR"), F.col("POLICY_NUMBER").alias("POLICY_NUMBER"), F.col("LINE_OF_BUSINESS").alias("LINE_OF_BUSINESS"), F.col("PREAUTH_STATUS").alias("PREAUTH_STATUS"), F.col("PREAUTH_STATUS_DESCR").alias("PREAUTH_STATUS_DESCR"), F.col("RI_RATE").alias("RI_RATE"), F.col("Reserve_Amount").alias("Reserve_Amount"), F.col("RIValue").alias("RIValue"), F.col("Reserve_Remarks").alias("Reserve_Remarks"), F.col("LAST_REFRESH").alias("LAST_REFRESH"), F.col("LAST_UPDATED_DATE_AND_TIME").alias("LAST_UPDATED_DATE_AND_TIME")), _t, 'INSERT')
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
