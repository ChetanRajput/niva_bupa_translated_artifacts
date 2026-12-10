# Databricks notebook source
# Translated from Talend job ohi_claim_preauth 0.3 (ohi_claim_preauth/process/ohi_claim_preauth_0.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'ohi_claim_preauth'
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
 'target_table_name': 'ohi_claim_preauth',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_ohi_claim_preauth.csv"',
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
WITH latest_claim_version AS (
  SELECT
    `CODE`,
    MAX(`VERSION`) AS `VERSION`
  FROM `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CTR_CLAIMS_BV
  WHERE
    is_deleted = 'N'
  GROUP BY
    `CODE`
)
SELECT
  c.`CODE` AS `CLAIM`,
  COALESCE(cv.`VERSION`, 1) AS `VERSION`,
  CASE
    WHEN UPPER(COALESCE(c.`TYPE`, '~')) = 'P'
    THEN 'Cashless'
    ELSE 'Reimbursement'
  END AS `TYPE`,
  cf.`DESCR` AS `CLAIMTYPE`,
  c.`WORKTYPE` AS `WORKTYPE`,
  c.`WORKTYPE_DESCR` AS `WORKTYPE_DESCRIPTION`,
  rp.`CODE` AS `PROVIDER_CODE`,
  rp.`NAME` AS `PROVIDER_NAME`,
  CASE WHEN UPPER(COALESCE(c.`TYPE`, '~')) = 'P' THEN c.`MAIN_CLAIM_ID` ELSE NULL END AS `PREAUTHID`,
  ie.`CODE` AS `MEMBERCODE`,
  TRIM(
    REGEXP_REPLACE(
      COALESCE(rr.`FIRST_NAME`, '') || ' ' || COALESCE(rr.`MIDDLE_NAME`, '') || ' ' || COALESCE(rr.`NAME`, ''),
      '( )+',
      ' '
    )
  ) AS `PATIENTNAME`,
  rr.`GENDER` AS `GENDER`,
  c.`PROPOSER` AS `PROPOSER`,
  DATE_FORMAT(CAST(rr.`DATE_OF_BIRTH` AS DATE), 'MM-dd-yyyy') AS `DATEOFBIRTH`,
  c.`PLAN_NAME` AS `PLAN_NAME`,
  cpp.`ENROLLMENT_PRODUCT_CODE` AS `POLICY_PRODUCT`,
  cpp.`POLICY_CODE` AS `POLICY_CODE`,
  DATE_FORMAT(CAST(c.`POLICY_INCEPTION_DATE` AS DATE), 'MM-dd-yyyy') AS `POL_START_DATE`,
  DATE_FORMAT(CAST(c.`POLICY_END_DATE` AS DATE), 'MM-dd-yyyy') AS `POL_END_DATE`,
  DATE_FORMAT(CAST(c.`RECEIPT_DATE` AS DATE), 'MM-dd-yyyy') AS `CLAIM_RECEIVE_DATE`,
  DATE_FORMAT(CAST(c.`ADMISSION_DATE` AS DATE), 'MM-dd-yyyy') AS `ADMISSION_DATE`,
  DATE_FORMAT(CAST(c.`DISCHARGE_DATE` AS DATE), 'MM-dd-yyyy') AS `DISCHARGE_DATE`,
  TRIM(c.`PREAUTH_STATUS_DESCR`) AS `CLAIMSTATUS`,
  c.`TOTAL_CLAIMED_AMOUNT` AS `TOTAL_BILLED_AMOUNT`,
  c.`TOTAL_COVERED_AMOUNT` AS `TOTAL_COVERED_AMOUNT`,
  c.`TOTAL_REJECTED_AMOUNT` AS `TOTAL_REJECTED_AMOUNT`,
  pp_max.`AMOUNT` AS `SUMINSURED`,
  COALESCE(p.`CODE`, l.`PROCEDURE_CODE`, l.`PROCEDURE2_CODE`, l.`PROCEDURE3_CODE`) AS `PROCEDURE CODE`,
  COALESCE(p.`LONG_DESC`, p.`DESCR`) AS `PROCEDURE DESCRIPTION`,
  d.`CATEGORY_DESCR` AS `CATEGORY_DESCR`,
  d.`SUB_CATEGORY` AS `SUB_CATEGORY`,
  d.`SUB_CATEGORY_DESCR` AS `SUB_CATEGORY_DESCR`,
  d.`META_CATEGORY` AS `META_CATEGORY`,
  d.`META_CATEGORY_DESCR` AS `META_CATEGORY_DESCR`,
  c.`POLICY_NUMBER` AS `POLICY_NUMBER`,
  c.`LINE_OF_BUSINESS` AS `LINE_OF_BUSINESS`,
  c.`TOTAL_COVERED_AMOUNT` AS `Reserve Amount`,
  4 AS `RI_RATE`,
  (
    0.04 * CAST(c.`TOTAL_COVERED_AMOUNT` AS DECIMAL)
  ) AS `RIValue`,
  CURRENT_TIMESTAMP() AS `LAST_UPDATED_DATE_AND_TIME`
FROM `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_CLAIMS_BV AS c
LEFT JOIN latest_claim_version AS cv
  ON UPPER(cv.`CODE`) = UPPER(c.`CODE`)
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_CLAIM_FORMS_BV AS cf
  ON cf.`ID` = c.`CLFO_ID` AND cf.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.OHI_INSURABLE_ENTITIES_BV AS ie
  ON ie.`ID` = c.`INSE_ID` AND ie.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.REL_RELATIONS_BV AS rr
  ON UPPER(rr.`CODE`) = UPPER(ie.`CODE`) AND rr.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.REL_PROVIDERS_BV AS rp
  ON rp.`ID` = c.`PROV_ID_SERVICE` AND rp.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_POLICY_PRODUCTS_BV AS cpp
  ON cpp.`CLAI_ID` = c.`ID` AND cpp.is_deleted = 'N'
LEFT JOIN LATERAL (
  SELECT
    MAX(pp.`AMOUNT`) AS `AMOUNT`
  FROM `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_POLICY_PROD_PARAMETERS_BV AS pp
  WHERE
    pp.`POLP_ID` = cpp.`ID`
    AND UPPER(COALESCE(pp.`ALIAS_CODE`, '~')) = 'BASE_SUM_INSURED'
    AND pp.is_deleted = 'N'
) AS pp_max
  ON TRUE
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_CLAIM_LINES_BV AS l
  ON l.`CLAI_ID` = c.`ID` AND l.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.OHI_PROCEDURES_BV AS p
  ON p.`ID` = l.`PROC_ID` AND p.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.CLA_CLAIM_DIAGNOSES_BV AS cd
  ON cd.`CLAI_ID` = c.`ID` AND cd.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_claim_catalog`.nivabupa_ohi_claim_raw.OHI_DIAGNOSES_BV AS d
  ON d.`ID` = cd.`DIAG_ID` AND d.is_deleted = 'N'
WHERE
  c.is_deleted = 'N'
  AND UPPER(COALESCE(c.`PROCESS_TYPE`, '~')) = 'R'
  AND UPPER(COALESCE(c.`VAS_INDICATOR`, 'N')) <> 'Y'
  AND c.`PREAUTH_STATUS` IS NOT NULL /* LIMIT 5 */
"""), ['CLAIM', 'VERSION', 'TYPE', 'CLAIMTYPE', 'WORKTYPE', 'WORKTYPE_DESCRIPTION', 'PROVIDER_CODE', 'PROVIDER_NAME', 'PREAUTHID', 'MEMBERCODE', 'PATIENTNAME', 'GENDER', 'PROPOSER', 'DATEOFBIRTH', 'PLAN_NAME', 'POLICY_PRODUCT', 'POLICY_CODE', 'POL_START_DATE', 'POL_END_DATE', 'CLAIM_RECEIVE_DATE', 'ADMISSION_DATE', 'DISCHARGE_DATE', 'CLAIMSTATUS', 'TOTAL_BILLED_AMOUNT', 'TOTAL_COVERED_AMOUNT', 'TOTAL_REJECTED_AMOUNT', 'SUMINSURED', 'PROCEDURE_CODE', 'PROCEDURE_DESCRIPTION', 'CATEGORY_DESCR', 'SUB_CATEGORY', 'SUB_CATEGORY_DESCR', 'META_CATEGORY', 'META_CATEGORY_DESCR', 'POLICY_NUMBER', 'LINE_OF_BUSINESS', 'Reserve_Amount', 'RI_RATE', 'RIValue', 'LAST_UPDATED_DATE_AND_TIME'])
    df_row1 = talend_schema(df_row1, [('CLAIM', 'String'), ('VERSION', 'BigDecimal'), ('TYPE', 'String'), ('CLAIMTYPE', 'String'), ('WORKTYPE', 'String'), ('WORKTYPE_DESCRIPTION', 'String'), ('PROVIDER_CODE', 'BigDecimal'), ('PROVIDER_NAME', 'String'), ('PREAUTHID', 'String'), ('MEMBERCODE', 'String'), ('PATIENTNAME', 'String'), ('GENDER', 'String'), ('PROPOSER', 'String'), ('DATEOFBIRTH', 'String'), ('PLAN_NAME', 'String'), ('POLICY_PRODUCT', 'String'), ('POLICY_CODE', 'BigDecimal'), ('POL_START_DATE', 'String'), ('POL_END_DATE', 'String'), ('CLAIM_RECEIVE_DATE', 'String'), ('ADMISSION_DATE', 'String'), ('DISCHARGE_DATE', 'String'), ('CLAIMSTATUS', 'String'), ('TOTAL_BILLED_AMOUNT', 'BigDecimal'), ('TOTAL_COVERED_AMOUNT', 'String'), ('TOTAL_REJECTED_AMOUNT', 'String'), ('SUMINSURED', 'String'), ('PROCEDURE_CODE', 'String'), ('PROCEDURE_DESCRIPTION', 'String'), ('CATEGORY_DESCR', 'String'), ('SUB_CATEGORY', 'String'), ('SUB_CATEGORY_DESCR', 'String'), ('META_CATEGORY', 'String'), ('META_CATEGORY_DESCR', 'String'), ('POLICY_NUMBER', 'BigDecimal'), ('LINE_OF_BUSINESS', 'String'), ('Reserve_Amount', 'String'), ('RI_RATE', 'Integer'), ('RIValue', 'BigDecimal'), ('LAST_UPDATED_DATE_AND_TIME', 'Date')])
    # --- tPostgresqlOutput tDBOutput_2 (ohi_claim_preauth)
    _t = f"nivabupa_{env}_ohi_catalog.nivabupa_ohi_curated.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row1.select(F.col("CLAIM").alias("CLAIM"), F.col("VERSION").alias("VERSION"), F.col("TYPE").alias("TYPE"), F.col("CLAIMTYPE").alias("CLAIMTYPE"), F.col("WORKTYPE").alias("WORKTYPE"), F.col("WORKTYPE_DESCRIPTION").alias("WORKTYPE_DESCRIPTION"), F.col("PROVIDER_CODE").alias("PROVIDER_CODE"), F.col("PROVIDER_NAME").alias("PROVIDER_NAME"), F.col("PREAUTHID").alias("PREAUTHID"), F.col("MEMBERCODE").alias("MEMBERCODE"), F.col("PATIENTNAME").alias("PATIENTNAME"), F.col("GENDER").alias("GENDER"), F.col("PROPOSER").alias("PROPOSER"), F.col("DATEOFBIRTH").alias("DATEOFBIRTH"), F.col("PLAN_NAME").alias("PLAN_NAME"), F.col("POLICY_PRODUCT").alias("POLICY_PRODUCT"), F.col("POLICY_CODE").alias("POLICY_CODE"), F.col("POL_START_DATE").alias("POL_START_DATE"), F.col("POL_END_DATE").alias("POL_END_DATE"), F.col("CLAIM_RECEIVE_DATE").alias("CLAIM_RECEIVE_DATE"), F.col("ADMISSION_DATE").alias("ADMISSION_DATE"), F.col("DISCHARGE_DATE").alias("DISCHARGE_DATE"), F.col("CLAIMSTATUS").alias("CLAIMSTATUS"), F.col("TOTAL_BILLED_AMOUNT").alias("TOTAL_BILLED_AMOUNT"), F.col("TOTAL_COVERED_AMOUNT").alias("TOTAL_COVERED_AMOUNT"), F.col("TOTAL_REJECTED_AMOUNT").alias("TOTAL_REJECTED_AMOUNT"), F.col("SUMINSURED").alias("SUMINSURED"), F.col("PROCEDURE_CODE").alias("PROCEDURE_CODE"), F.col("PROCEDURE_DESCRIPTION").alias("PROCEDURE_DESCRIPTION"), F.col("CATEGORY_DESCR").alias("CATEGORY_DESCR"), F.col("SUB_CATEGORY").alias("SUB_CATEGORY"), F.col("SUB_CATEGORY_DESCR").alias("SUB_CATEGORY_DESCR"), F.col("META_CATEGORY").alias("META_CATEGORY"), F.col("META_CATEGORY_DESCR").alias("META_CATEGORY_DESCR"), F.col("POLICY_NUMBER").alias("POLICY_NUMBER"), F.col("LINE_OF_BUSINESS").alias("LINE_OF_BUSINESS"), F.col("Reserve_Amount").alias("Reserve_Amount"), F.col("RI_RATE").alias("RI_RATE"), F.col("RIValue").alias("RIValue"), F.col("LAST_UPDATED_DATE_AND_TIME").alias("LAST_UPDATED_DATE_AND_TIME")), _t, 'INSERT')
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
