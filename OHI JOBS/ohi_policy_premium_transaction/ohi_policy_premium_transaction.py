# Databricks notebook source
# Translated from Talend job ohi_policy_premium_transaction 0.4 (OHI JOBS/ohi_policy_premium_transaction/process/ohi_policy_premium_transaction_0.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'ohi_policy_premium_transaction'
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
 'sourcedbmainschema': 'OHI_POLICY',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'table_name': None,
 'target_table_name': 'ohi_policy_premium_transaction',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_ohi_policy_premium_transaction.csv"',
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
WITH `BASE_POLICIES` AS (
  SELECT
    *
  FROM (
    SELECT
      `POL_POLICIES_BV`.`PLAN_NAME`,
      `POL_POLICIES_BV`.`CHANNEL_DESCR`,
      `POL_POLICIES_BV`.`POLICY_TERM`,
      `POL_POLICIES_BV`.`ADULTS_COVERED`,
      `POL_POLICIES_BV`.`CHILD_COVERED`,
      `POL_POLICIES_BV`.`APPLICATION_ID`,
      `POL_POLICIES_BV`.`IND_LAST_APPROVED_VERSION`,
      `POL_POLICIES_BV`.`POLICY_SUB_STATUS`,
      `POL_POLICIES_BV`.`VERSION`,
      `POL_POLICIES_BV`.`GID`,
      `POL_POLICIES_BV`.`ID`,
      `POL_POLICIES_BV`.`POLICY_NUMBER`,
      ROW_NUMBER() OVER (
        PARTITION BY `POL_POLICIES_BV`.`POLICY_NUMBER`
        ORDER BY `POL_POLICIES_BV`.`VERSION` DESC NULLS FIRST
      ) AS `ANCHOR_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
    WHERE
      `STATUS` = 'APPROVED' AND is_deleted = 'N' AND `POLICY_NUMBER` IS NOT NULL
  ) AS `ranked`
  WHERE
    `ANCHOR_RN` = 1
)
SELECT
  `P`.`PLAN_NAME`,
  `P`.`CHANNEL_DESCR`,
  `P`.`POLICY_TERM`,
  `P`.`ADULTS_COVERED`,
  `P`.`CHILD_COVERED`,
  `P`.`IND_LAST_APPROVED_VERSION`,
  `P`.`POLICY_SUB_STATUS`,
  `FIN_TDPD`.`REVENUE_RECOGNITION_DATE`,
  `FIN_TD`.`INSURABLE_ENTITY_CODE`,
  `FIN_TD`.`INSURABLE_ENTITY_TYPE`,
  `FIN_BASE`.`POLICY_GID`,
  `FIN_BASE`.`CALC_PERIOD_START_DATE`,
  `FIN_BASE`.`POLICY_CONTRACT_START_DATE`,
  `FIN_FT`.`IND_REVERSAL`,
  `FIN_FT`.`CREATION_DATE`,
  `FIN_FT`.`TOTAL_AMOUNT`,
  CAST(`FIN_FT`.`PROCESS_ID` AS STRING) AS `PROCESS_ID`,
  `FIN_FT`.`VERSION`,
  `FIN_FT`.`CALC_INPUT_DATE`,
  `FIN_FT`.`ID` AS `FTRN_ID`,
  `FIN_TPD`.`SETTLED_DATE`,
  `FIN_TD`.`COMPONENT_CODE`,
  `FIN_TD`.`AMOUNT`,
  `FIN_TDPD`.`COUNTERPARTY_QUALIFIER`,
  `FIN_TDPD`.`START_DATE`,
  `FIN_TDPD`.`IND_INVOICE`,
  `FIN_TDPD`.`ACCOUNTING_BULKING_CRITERIA`,
  `FIN_TDPD`.`GENERAL_LEDGER_ACCOUNT_OFFSET`,
  `FIN_TDPD`.`END_DATE`,
  `FIN_TDPD`.`GENERAL_LEDGER_ACCOUNT`,
  `FIN_TDPD`.`INVOICE_LINE_BULKING_CRITERIA`,
  `FIN_TDPD`.`INVOICE_BULKING_CRITERIA`,
  `FIN_TPD`.`FIN_MESSAGE_RESULT`,
  `FIN_TPD`.`POLICY_CONTRACT_END_DATE`,
  `FIN_TPD`.`FIN_TRANSACTION_SET_GROUPING`,
  `FIN_TPD`.`CANCELLATION_REASON`,
  `FIN_TPD`.`INVOICE_DATE`,
  `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME`,
  CAST(`FIN_TPD`.`APPLICATION_ID` AS STRING) AS `APPLICATION_ID`,
  `FIN_TPD`.`POLICY_CODE`,
  `FIN_TPD`.`FIN_MESSAGE_ID`,
  `FIN_TPD`.`TRANSACTION_CATEGORY`,
  `FIN_TPD`.`POLICY_NUMBER`,
  `FIN_TPD`.`FIN_MESSAGE_BULKING_GROUP`,
  `FIN_TPD`.`REGISTRATION_REFERENCE`,
  `FIN_TPD`.`IND_SUPERSEDED`,
  `FIN_BASE`.`ID` AS `BFOB_ID`,
  `FIN_TD`.`PRODUCT_CODE`,
  CURRENT_TIMESTAMP() AS `LAST_REFRESH`,
  CURRENT_TIMESTAMP() AS `LAST_UPDATED_DATE_AND_TIME`
FROM `BASE_POLICIES` AS `P`
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_BASE_FINANCIAL_OBJECTS_BV AS `FIN_BASE`
  ON CAST(`FIN_BASE`.`POLICY_GID` AS STRING) = CAST(`P`.`GID` AS STRING)
  AND `FIN_BASE`.is_deleted = 'N'
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_FINANCIAL_TRANSACTIONS_BV AS `FIN_FT`
  ON `FIN_FT`.`BFOB_ID` = `FIN_BASE`.`ID` AND `FIN_FT`.is_deleted = 'N'
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAILS_BV AS `FIN_TD`
  ON `FIN_TD`.`FTRN_ID` = `FIN_FT`.`ID` AND `FIN_TD`.is_deleted = 'N'
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_PROCESS_DATA_BV AS `FIN_TPD`
  ON `FIN_TPD`.`FTRN_ID` = `FIN_FT`.`ID`
  AND `FIN_TPD`.`FIN_MESSAGE_HANDLED_DATETIME` IS NOT NULL
  AND `FIN_TPD`.is_deleted = 'N'
  AND `FIN_TPD`.`POLICY_NUMBER` = `P`.`POLICY_NUMBER`
JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.FIN_TRANS_DETAIL_PROC_DATA_BV AS `FIN_TDPD`
  ON `FIN_TDPD`.`FTDL_ID` = `FIN_TD`.`ID`
  AND `FIN_TDPD`.is_deleted = 'N'
  AND `FIN_TDPD`.`IND_INVOICE` <> 'N'
"""), ['PLAN_NAME', 'CHANNEL_DESCR', 'POLICY_TERM', 'ADULTS_COVERED', 'CHILD_COVERED', 'IND_LAST_APPROVED_VERSION', 'POLICY_SUB_STATUS', 'REVENUE_RECOGNITION_DATE', 'INSURABLE_ENTITY_CODE', 'INSURABLE_ENTITY_TYPE', 'POLICY_GID', 'CALC_PERIOD_START_DATE', 'POLICY_CONTRACT_START_DATE', 'IND_REVERSAL', 'CREATION_DATE', 'TOTAL_AMOUNT', 'PROCESS_ID', 'VERSION', 'CALC_INPUT_DATE', 'FTRN_ID', 'SETTLED_DATE', 'COMPONENT_CODE', 'AMOUNT', 'COUNTERPARTY_QUALIFIER', 'START_DATE', 'IND_INVOICE', 'ACCOUNTING_BULKING_CRITERIA', 'GENERAL_LEDGER_ACCOUNT_OFFSET', 'END_DATE', 'GENERAL_LEDGER_ACCOUNT', 'INVOICE_LINE_BULKING_CRITERIA', 'INVOICE_BULKING_CRITERIA', 'FIN_MESSAGE_RESULT', 'POLICY_CONTRACT_END_DATE', 'FIN_TRANSACTION_SET_GROUPING', 'CANCELLATION_REASON', 'INVOICE_DATE', 'FIN_MESSAGE_HANDLED_DATETIME', 'APPLICATION_ID', 'POLICY_CODE', 'FIN_MESSAGE_ID', 'TRANSACTION_CATEGORY', 'POLICY_NUMBER', 'FIN_MESSAGE_BULKING_GROUP', 'REGISTRATION_REFERENCE', 'IND_SUPERSEDED', 'BFOB_ID', 'PRODUCT_CODE', 'LAST_REFRESH', 'LAST_UPDATED_DATE_AND_TIME'])
    df_row1 = talend_schema(df_row1, [('PLAN_NAME', 'String'), ('CHANNEL_DESCR', 'String'), ('POLICY_TERM', 'String'), ('ADULTS_COVERED', 'BigDecimal'), ('CHILD_COVERED', 'BigDecimal'), ('IND_LAST_APPROVED_VERSION', 'String'), ('POLICY_SUB_STATUS', 'String'), ('REVENUE_RECOGNITION_DATE', 'Date'), ('INSURABLE_ENTITY_CODE', 'BigDecimal'), ('INSURABLE_ENTITY_TYPE', 'String'), ('POLICY_GID', 'String'), ('CALC_PERIOD_START_DATE', 'Date'), ('POLICY_CONTRACT_START_DATE', 'Date'), ('IND_REVERSAL', 'String'), ('CREATION_DATE', 'Date'), ('TOTAL_AMOUNT', 'BigDecimal'), ('PROCESS_ID', 'String'), ('VERSION', 'BigDecimal'), ('CALC_INPUT_DATE', 'Date'), ('FTRN_ID', 'BigDecimal'), ('SETTLED_DATE', 'String'), ('COMPONENT_CODE', 'String'), ('AMOUNT', 'BigDecimal'), ('COUNTERPARTY_QUALIFIER', 'String'), ('START_DATE', 'Date'), ('IND_INVOICE', 'String'), ('ACCOUNTING_BULKING_CRITERIA', 'String'), ('GENERAL_LEDGER_ACCOUNT_OFFSET', 'BigDecimal'), ('END_DATE', 'Date'), ('GENERAL_LEDGER_ACCOUNT', 'BigDecimal'), ('INVOICE_LINE_BULKING_CRITERIA', 'String'), ('INVOICE_BULKING_CRITERIA', 'String'), ('FIN_MESSAGE_RESULT', 'String'), ('POLICY_CONTRACT_END_DATE', 'Date'), ('FIN_TRANSACTION_SET_GROUPING', 'String'), ('CANCELLATION_REASON', 'String'), ('INVOICE_DATE', 'String'), ('FIN_MESSAGE_HANDLED_DATETIME', 'Date'), ('APPLICATION_ID', 'String'), ('POLICY_CODE', 'BigDecimal'), ('FIN_MESSAGE_ID', 'BigDecimal'), ('TRANSACTION_CATEGORY', 'String'), ('POLICY_NUMBER', 'BigDecimal'), ('FIN_MESSAGE_BULKING_GROUP', 'String'), ('REGISTRATION_REFERENCE', 'String'), ('IND_SUPERSEDED', 'String'), ('BFOB_ID', 'BigDecimal'), ('PRODUCT_CODE', 'String'), ('LAST_REFRESH', 'Date'), ('LAST_UPDATED_DATE_AND_TIME', 'Date')])
    # --- tPostgresqlOutput tDBOutput_2 (ohi_policy_premium_transaction)
    _t = f"nivabupa_{env}_ohi_catalog.nivabupa_ohi_curated.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row1.select(F.col("PLAN_NAME").alias("PLAN_NAME"), F.col("CHANNEL_DESCR").alias("CHANNEL_DESCR"), F.col("POLICY_TERM").alias("POLICY_TERM"), F.col("ADULTS_COVERED").alias("ADULTS_COVERED"), F.col("CHILD_COVERED").alias("CHILD_COVERED"), F.col("IND_LAST_APPROVED_VERSION").alias("IND_LAST_APPROVED_VERSION"), F.col("POLICY_SUB_STATUS").alias("POLICY_SUB_STATUS"), F.col("REVENUE_RECOGNITION_DATE").alias("REVENUE_RECOGNITION_DATE"), F.col("INSURABLE_ENTITY_CODE").alias("INSURABLE_ENTITY_CODE"), F.col("INSURABLE_ENTITY_TYPE").alias("INSURABLE_ENTITY_TYPE"), F.col("POLICY_GID").alias("POLICY_GID"), F.col("CALC_PERIOD_START_DATE").alias("CALC_PERIOD_START_DATE"), F.col("POLICY_CONTRACT_START_DATE").alias("POLICY_CONTRACT_START_DATE"), F.col("IND_REVERSAL").alias("IND_REVERSAL"), F.col("CREATION_DATE").alias("CREATION_DATE"), F.col("TOTAL_AMOUNT").alias("TOTAL_AMOUNT"), F.col("PROCESS_ID").alias("PROCESS_ID"), F.col("VERSION").alias("VERSION"), F.col("CALC_INPUT_DATE").alias("CALC_INPUT_DATE"), F.col("FTRN_ID").alias("FTRN_ID"), F.col("SETTLED_DATE").alias("SETTLED_DATE"), F.col("COMPONENT_CODE").alias("COMPONENT_CODE"), F.col("AMOUNT").alias("AMOUNT"), F.col("COUNTERPARTY_QUALIFIER").alias("COUNTERPARTY_QUALIFIER"), F.col("START_DATE").alias("START_DATE"), F.col("IND_INVOICE").alias("IND_INVOICE"), F.col("ACCOUNTING_BULKING_CRITERIA").alias("ACCOUNTING_BULKING_CRITERIA"), F.col("GENERAL_LEDGER_ACCOUNT_OFFSET").alias("GENERAL_LEDGER_ACCOUNT_OFFSET"), F.col("END_DATE").alias("END_DATE"), F.col("GENERAL_LEDGER_ACCOUNT").alias("GENERAL_LEDGER_ACCOUNT"), F.col("INVOICE_LINE_BULKING_CRITERIA").alias("INVOICE_LINE_BULKING_CRITERIA"), F.col("INVOICE_BULKING_CRITERIA").alias("INVOICE_BULKING_CRITERIA"), F.col("FIN_MESSAGE_RESULT").alias("FIN_MESSAGE_RESULT"), F.col("POLICY_CONTRACT_END_DATE").alias("POLICY_CONTRACT_END_DATE"), F.col("FIN_TRANSACTION_SET_GROUPING").alias("FIN_TRANSACTION_SET_GROUPING"), F.col("CANCELLATION_REASON").alias("CANCELLATION_REASON"), F.col("INVOICE_DATE").alias("INVOICE_DATE"), F.col("FIN_MESSAGE_HANDLED_DATETIME").alias("FIN_MESSAGE_HANDLED_DATETIME"), F.col("APPLICATION_ID").alias("APPLICATION_ID"), F.col("POLICY_CODE").alias("POLICY_CODE"), F.col("FIN_MESSAGE_ID").alias("FIN_MESSAGE_ID"), F.col("TRANSACTION_CATEGORY").alias("TRANSACTION_CATEGORY"), F.col("POLICY_NUMBER").alias("POLICY_NUMBER"), F.col("FIN_MESSAGE_BULKING_GROUP").alias("FIN_MESSAGE_BULKING_GROUP"), F.col("REGISTRATION_REFERENCE").alias("REGISTRATION_REFERENCE"), F.col("IND_SUPERSEDED").alias("IND_SUPERSEDED"), F.col("BFOB_ID").alias("BFOB_ID"), F.col("PRODUCT_CODE").alias("PRODUCT_CODE"), F.col("LAST_REFRESH").alias("LAST_REFRESH"), F.col("LAST_UPDATED_DATE_AND_TIME").alias("LAST_UPDATED_DATE_AND_TIME")), _t, 'INSERT')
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
