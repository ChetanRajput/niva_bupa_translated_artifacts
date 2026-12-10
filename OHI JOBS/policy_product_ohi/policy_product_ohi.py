# Databricks notebook source
# Translated from Talend job policy_product_ohi 1.7 (OHI JOBS/policy_product_ohi/process/policy_product_ohi_1.7.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_product_ohi'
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
 'target_table_name': 'policy_product',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/etl_prod/context_policy_product_ohi.csv"',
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
    # --- tPostgresqlInput tDBInput_12 (PAS_PRODUCTS_BV)
    df_row15 = by_position(read_sql(f"""
WITH `ENP_LATEST` AS (
  SELECT
    `POEN_ID`,
    `ENPR_ID`
  FROM (
    SELECT
      `POEN_ID` AS `POEN_ID`,
      `ENPR_ID` AS `ENPR_ID`,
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
)
SELECT DISTINCT
  a.`POLI_ID`,
  pp.`DESCR` AS product_name
/*    ,ep.\"CODE\" */
/*    ,ep.\"UIN\"        AS uin */
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
LEFT JOIN `ENP_LATEST` AS b
  ON b.`POEN_ID` = a.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS ep
  ON ep.`ID` = b.`ENPR_ID` AND ep.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLL_PRODUCT_DETAILS_BV AS epd
  ON epd.`ENPR_ID` = ep.`ID` AND epd.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.PAS_PRODUCTS_BV AS pp
  ON pp.`ID` = epd.`PROD_ID` AND pp.is_deleted = 'N'
WHERE
  a.is_deleted = 'N'
"""), ['POLI_ID', 'product_name'])
    df_row15 = talend_schema(df_row15, [('POLI_ID', 'BigDecimal'), ('product_name', 'String')])
    # --- tPostgresqlInput tDBInput_2 (POL_POLICY_ENROLLMENTS_BV)
    df_row1 = by_position(read_sql(f"""
SELECT DISTINCT
  ENR.`POLI_ID`,
  EP.`WAITING_PERIOD_APPLICABLE` AS waitingperiod
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS ENR
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV AS EP
  ON ENR.`ID` = EP.`BASE_TABLE_ID` AND EP.is_deleted = 'N'
WHERE
  ENR.is_deleted = 'N'
  AND EXISTS(
    SELECT
      1
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P1
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS IE1
      ON P1.`OLDEST_MEMBER_ON_POLICY` = IE1.`CODE` AND IE1.is_deleted = 'N'
    WHERE
      ENR.`POLI_ID` = P1.`ID` AND ENR.`INSE_ID` = IE1.`ID` AND P1.is_deleted = 'N'
  ) /* AND ENR.\"POLI_ID\" IN (SELECT base_id FROM log_db.ohi_policy_product_incremental_id) */
"""), ['POLI_ID', 'waitingperiod'])
    df_row1 = talend_schema(df_row1, [('POLI_ID', 'BigDecimal'), ('waitingperiod', 'String')])
    # --- tPostgresqlInput tDBInput_3 (POL_POLICIES_DR_AGENTDETAILS_BV)
    df_row2 = by_position(read_sql(f"""
SELECT DISTINCT
  P.`ID`,
  AD.`SALES_BRANCH` AS sales_zone
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV AS AD
  ON AD.`BASE_TABLE_ID` = P.`ID` AND AD.is_deleted = 'N'
WHERE
  P.is_deleted = 'N' /*  AND P.\"ID\" IN (SELECT base_id FROM log_db.ohi_policy_product_incremental_id) */
"""), ['ID', 'SALES_BRANCH'])
    df_row2 = talend_schema(df_row2, [('ID', 'BigDecimal'), ('SALES_BRANCH', 'String')])
    # --- tPostgresqlInput tDBInput_4 (POL_POLICIES_BV)
    df_PV = by_position(read_sql(f"""
WITH `POL_APPROVED` AS (
  SELECT
    *
  FROM (
    SELECT
      `ID`,
      `VERSION`,
      `POLICY_NUMBER`,
      `ADULTS_COVERED`,
      `CHILD_COVERED`,
      `PLAN_NAME`,
      `ROOM_RENT_MODIFICATION`,
      `IS_ACH_SIOPTED_DESCR`,
      `CREATION_DATE`,
      `LAST_UPDATED_DATE`,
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
), `POL_ANCHOR` AS (
  SELECT
    *
  FROM (
    SELECT
      d.*,
      MAX(d.`VERSION`) OVER (PARTITION BY d.`DERIVED_APPLICATION_ID`) AS `MAX_VERSION`
    FROM `POL_APPROVED` AS d
  ) AS x
  WHERE
    x.`VERSION` = x.`MAX_VERSION`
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
        PARTITION BY `POEN_ID`
        ORDER BY `POEN_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV
    WHERE
      is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
), `PARAM_CODES` AS (
  SELECT
    `ID`,
    `CODE`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_ALIASES_BV
  WHERE
    is_deleted = 'N'
    AND `CODE` IN (
      'BASE_SUM_INSURED',
      'PERSONAL_ACCIDENT_SI',
      'ANNUAL_AGGREGATE_DEDUCTIBLE',
      'MATERNITY_WAIT_PERIOD'
    )
), `PV_LATEST` AS (
  SELECT
    `POEP_ID`,
    `CODE`,
    `AMOUNT`
  FROM (
    SELECT
      pv.`POEP_ID` AS `POEP_ID`,
      pc.`CODE` AS `CODE`,
      pv.`AMOUNT` AS `AMOUNT`,
      ROW_NUMBER() OVER (
        PARTITION BY pv.`POEP_ID`, pv.`PARA_ID`
        ORDER BY pv.`POEP_ID` NULLS LAST, pv.`PARA_ID` NULLS LAST, pv.`START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS pv
    JOIN `PARAM_CODES` AS pc
      ON pc.`ID` = pv.`PARA_ID`
    WHERE
      pv.is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
), `CT_LATEST` AS (
  SELECT
    `BASE_TABLE_ID`,
    `COVERAGE_TYPE`,
    `COVERAGE_TYPE_DESCR`
  FROM (
    SELECT
      `BASE_TABLE_ID` AS `BASE_TABLE_ID`,
      `COVERAGE_TYPE` AS `COVERAGE_TYPE`,
      `COVERAGE_TYPE_DESCR` AS `COVERAGE_TYPE_DESCR`,
      ROW_NUMBER() OVER (
        PARTITION BY `BASE_TABLE_ID`
        ORDER BY `BASE_TABLE_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_COVERAGETYPE_BV
    WHERE
      is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
), `GL_LATEST` AS (
  SELECT
    `BASE_TABLE_ID`,
    `PRODUCT`,
    `LOB`
  FROM (
    SELECT
      `BASE_TABLE_ID` AS `BASE_TABLE_ID`,
      `PRODUCT` AS `PRODUCT`,
      `LOB` AS `LOB`,
      ROW_NUMBER() OVER (
        PARTITION BY `BASE_TABLE_ID`
        ORDER BY `BASE_TABLE_ID` NULLS LAST, `START_DATE` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_GL_BV
    WHERE
      is_deleted = 'N'
  ) AS _t
  WHERE
    _row_number = 1
)
SELECT DISTINCT
  CAST(P.`POLICY_NUMBER` AS STRING) AS policy_number,
  P.`DERIVED_APPLICATION_ID` AS application_id,
  P.`ADULTS_COVERED` AS adultcovered,
  P.`CHILD_COVERED` AS childcovered,
  CAST(EP.`CODE` AS STRING) AS name_of_the_product,
  EP.`DESCR` AS card_type_variant,
  P.`PLAN_NAME` AS product_name_desc,
  CAST(NULL AS STRING) AS plan_id,
  MAX(CASE WHEN PV.`CODE` = 'BASE_SUM_INSURED' THEN PV.`AMOUNT` END) AS plan_limit,
  MAX(CASE WHEN PV.`CODE` = 'BASE_SUM_INSURED' THEN PV.`AMOUNT` END) AS floater_limit,
  MAX(CASE WHEN PV.`CODE` = 'PERSONAL_ACCIDENT_SI' THEN PV.`AMOUNT` END) AS pa_limit,
  CAST(NULL AS DECIMAL) AS corp_floater_limit,
  CT.`COVERAGE_TYPE` AS plan_type,
  CT.`COVERAGE_TYPE_DESCR` AS si_type,
  CT.`COVERAGE_TYPE_DESCR` AS si_type_new_temp,
  MAX(PE.`PED_TENURE`) AS preexist_wait_period,
  CAST(EP.`PRODUCT_ID` AS STRING) AS product_code,
  CAST(NULL AS STRING) AS product_version,
  CAST(NULL AS STRING) AS waitingperiod,
  CASE
    WHEN MAX(CASE WHEN PV.`CODE` = 'MATERNITY_WAIT_PERIOD' THEN PV.`AMOUNT` END) IS NOT NULL
    THEN 'Y'
    ELSE 'N'
  END AS maternity,
  P.`IS_ACH_SIOPTED_DESCR` AS si_mandate,
  P.`ROOM_RENT_MODIFICATION` AS roomcategory,
  MAX(CASE WHEN PV.`CODE` = 'ANNUAL_AGGREGATE_DEDUCTIBLE' THEN PV.`AMOUNT` END) AS deduct_amount,
  MAX(CASE WHEN PV.`CODE` = 'ANNUAL_AGGREGATE_DEDUCTIBLE' THEN PV.`AMOUNT` END) AS deduct_amount_d,
  CAST(NULL AS STRING) AS network_category,
  EP.`DESCR` AS cover_type_desc,
  P.`CREATION_DATE` AS create_datetime_src,
  P.`LAST_UPDATED_DATE` AS upd_datetime_src,
  P.`ID`,
  GL.`PRODUCT` AS product_gl,
  GL.`LOB` AS line_of_business
/* ,EP.\"CODE\"::character varying           AS product_name */
FROM `POL_ANCHOR` AS P
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
  ON PE.`POLI_ID` = P.`ID` AND PE.is_deleted = 'N'
JOIN `ENP_LATEST` AS ENP
  ON ENP.`POEN_ID` = PE.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS EP
  ON EP.`ID` = ENP.`ENPR_ID` AND EP.is_deleted = 'N'
LEFT JOIN `PV_LATEST` AS PV
  ON PV.`POEP_ID` = ENP.`ID`
LEFT JOIN `CT_LATEST` AS CT
  ON CT.`BASE_TABLE_ID` = P.`ID`
LEFT JOIN `GL_LATEST` AS GL
  ON GL.`BASE_TABLE_ID` = P.`ID`
WHERE
  P.`POLICY_NUMBER` IS NOT NULL
GROUP BY
  P.`POLICY_NUMBER`,
  P.`DERIVED_APPLICATION_ID`,
  P.`ADULTS_COVERED`,
  P.`CHILD_COVERED`,
  P.`PLAN_NAME`,
  P.`ROOM_RENT_MODIFICATION`,
  P.`IS_ACH_SIOPTED_DESCR`,
  P.`CREATION_DATE`,
  P.`LAST_UPDATED_DATE`,
  P.`ID`,
  EP.`PRODUCT_ID`,
  EP.`CODE`,
  EP.`DESCR`,
  CT.`COVERAGE_TYPE`,
  CT.`COVERAGE_TYPE_DESCR`,
  GL.`PRODUCT`,
  GL.`LOB`
"""), ['policy_number', 'application_id', 'adultcovered', 'childcovered', 'name_of_the_product', 'card_type_variant', 'product_name_desc', 'plan_id', 'plan_limit', 'floater_limit', 'pa_limit', 'corp_floater_limit', 'plan_type', 'si_type', 'si_type_new_temp', 'preexist_wait_period', 'product_code', 'product_version', 'waitingperiod', 'maternity', 'si_mandate', 'roomcategory', 'deduct_amount', 'deduct_amount_d', 'network_category', 'cover_type_desc', 'create_datetime_src', 'upd_datetime_src', 'ID', 'product_gl', 'line_of_business'])
    df_PV = talend_schema(df_PV, [('policy_number', 'String'), ('application_id', 'String'), ('adultcovered', 'BigDecimal'), ('childcovered', 'BigDecimal'), ('name_of_the_product', 'String'), ('card_type_variant', 'String'), ('product_name_desc', 'String'), ('plan_id', 'String'), ('plan_limit', 'BigDecimal'), ('floater_limit', 'BigDecimal'), ('pa_limit', 'BigDecimal'), ('corp_floater_limit', 'BigDecimal'), ('plan_type', 'String'), ('si_type', 'String'), ('si_type_new_temp', 'String'), ('preexist_wait_period', 'BigDecimal'), ('product_code', 'String'), ('product_version', 'String'), ('waitingperiod', 'String'), ('maternity', 'String'), ('si_mandate', 'String'), ('roomcategory', 'String'), ('deduct_amount', 'BigDecimal'), ('deduct_amount_d', 'BigDecimal'), ('network_category', 'String'), ('cover_type_desc', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('ID', 'BigDecimal'), ('product_gl', 'String'), ('line_of_business', 'String')])
    # --- tMap tMap_1
    _m = df_PV.alias('PV')
    _lk = df_row1.alias('row1')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.ID")).eqNullSafe(F.col("row1.POLI_ID")), 'left')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.ID")).eqNullSafe(F.col("row2.ID")), 'left')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("PV.ID")).eqNullSafe(F.col("row15.POLI_ID")), 'left')
    df_out1 = _m.select(
    F.col("PV.policy_number").alias('policy_number'),
    F.col("PV.application_id").alias('application_id'),
    F.col("PV.adultcovered").alias('adultcovered'),
    F.col("PV.childcovered").alias('childcovered'),
    F.col("PV.name_of_the_product").alias('name_of_the_product'),
    F.col("PV.card_type_variant").alias('card_type_variant'),
    F.col("PV.product_name_desc").alias('product_name_desc'),
    F.col("PV.plan_id").alias('plan_id'),
    F.col("PV.plan_limit").alias('plan_limit'),
    F.col("PV.floater_limit").alias('floater_limit'),
    F.col("PV.pa_limit").alias('pa_limit'),
    F.col("PV.corp_floater_limit").alias('corp_floater_limit'),
    F.col("PV.plan_type").alias('plan_type'),
    F.col("PV.si_type").alias('si_type'),
    F.col("PV.si_type_new_temp").alias('si_type_new_temp'),
    F.col("PV.preexist_wait_period").alias('preexist_wait_period'),
    F.col("PV.product_code").alias('product_code'),
    F.col("PV.product_version").alias('product_version'),
    F.col("row1.waitingperiod").alias('waitingperiod'),
    F.col("PV.maternity").alias('maternity'),
    F.col("PV.si_mandate").alias('si_mandate'),
    F.col("PV.roomcategory").alias('roomcategory'),
    F.col("PV.deduct_amount").alias('deduct_amount'),
    F.col("PV.deduct_amount_d").alias('deduct_amount_d'),
    F.col("PV.network_category").alias('network_category'),
    F.col("PV.cover_type_desc").alias('cover_type_desc'),
    F.lit(None).alias('policy_score'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('updated_date_policy_master'),
    getCurrentDate().alias('replicationdatetime'),
    F.col("PV.create_datetime_src").alias('create_datetime_src'),
    F.col("PV.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row2.SALES_BRANCH").alias('sales_zone'),
    F.col("row15.product_name").alias('product_name'),
    F.col("PV.product_gl").alias('product_gl'),
    F.col("PV.line_of_business").alias('line_of_business')
)
    # --- tPostgresqlOutput tDBOutput_2 (policy_product_OHI)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("adultcovered").alias("adultcovered"), F.col("childcovered").alias("childcovered"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("card_type_variant").alias("card_type_variant"), F.col("product_name_desc").alias("product_name_desc"), F.col("plan_id").alias("plan_id"), F.col("plan_limit").alias("plan_limit"), F.col("floater_limit").alias("floater_limit"), F.col("pa_limit").alias("pa_limit"), F.col("corp_floater_limit").alias("corp_floater_limit"), F.col("plan_type").alias("plan_type"), F.col("si_type").alias("si_type"), F.col("si_type_new_temp").alias("si_type_new_temp"), F.col("preexist_wait_period").alias("preexist_wait_period"), F.col("product_code").alias("product_code"), F.col("product_version").alias("product_version"), F.col("waitingperiod").alias("waitingperiod"), F.col("maternity").alias("maternity"), F.col("si_mandate").alias("si_mandate"), F.col("roomcategory").alias("roomcategory"), F.col("deduct_amount").alias("deduct_amount"), F.col("deduct_amount_d").alias("deduct_amount_d"), F.col("network_category").alias("network_category"), F.col("cover_type_desc").alias("cover_type_desc"), F.col("policy_score").alias("policy_score"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("updated_date_policy_master").alias("updated_date_policy_master"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("sales_zone").alias("sales_zone"), F.col("product_name").alias("product_name"), F.col("product_gl").alias("product_gl"), F.col("line_of_business").alias("line_of_business")), _t, 'INSERT')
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
  /*
     * RULE: _DR_ and _DF_ tables have no LAST_UPDATED_DATE.
     * For those, we check the parent table's LAST_UPDATED_DATE
     * and join back to get the affected base POL_POLICIES_BV.ID
     *
     * Tables with own LAST_UPDATED_DATE are queried directly.
     *
     * Option A: Both base_id (ID) and base_code (CODE) are selected
     * in every branch so Left3 (which joins on CODE) can filter using
     * base_code while all other lookups continue to use base_id.
     */
  /* ---------------------------------------------------------------- */
  /* 1. POL_POLICIES_BV changed directly */
  /*    ID and CODE available directly — no join needed */
  /* ---------------------------------------------------------------- */
  SELECT
    `ID` AS base_id,
    `CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV
  WHERE
    is_deleted = 'N' AND etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 2. POL_POLICIES_DR_AGENTDETAILS_BV (_DR_ child of POL_POLICIES) */
  /*    No own LAST_UPDATED_DATE → use START_DATE as proxy */
  /*    Join to parent POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV AS dr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON dr.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    dr.is_deleted = 'N' AND dr.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 3. POL_POLICIES_DR_BANCADETAIL_BV (_DR_ child of POL_POLICIES) */
  /*    Same pattern — use START_DATE as proxy */
  /*    Join to parent POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV AS dr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON dr.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    dr.is_deleted = 'N' AND dr.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 4. POL_POLICIES_DF_COVERAGETYPE_BV (_DF_ child of POL_POLICIES) */
  /*    Same pattern — use START_DATE as proxy */
  /*    Join to parent POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_COVERAGETYPE_BV AS df
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON df.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    df.is_deleted = 'N' AND df.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 5. POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV (_DF_ child of POL_POLICIES) */
  /*    Same pattern — use START_DATE as proxy */
  /*    Join to parent POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV AS df
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON df.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    df.is_deleted = 'N' AND df.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 6. POL_POLICY_ENROLLMENTS_BV (has own LAST_UPDATED_DATE) */
  /*    Chain: ENROLLMENTS.POLI_ID = POL_POLICIES_BV.ID */
  /*    Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N' AND enr.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 7. POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV */
  /*    (_DR_ child of POL_POLICY_ENROLLMENTS — no LAST_UPDATED_DATE) */
  /*    Use parent ENROLLMENTS LAST_UPDATED_DATE as proxy */
  /*    Chain: PORTABILITY.BASE_TABLE_ID = ENROLLMENTS.ID */
  /*           ENROLLMENTS.POLI_ID = POL_POLICIES_BV.ID */
  /*    Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    enr.is_deleted = 'N'
    AND enr.etl_update_date >= '{context.last_load_date}'
    AND EXISTS(
      SELECT
        1
      FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV AS ep
      WHERE
        ep.`BASE_TABLE_ID` = enr.`ID` AND ep.is_deleted = 'N'
    )
  UNION
  /* ---------------------------------------------------------------- */
  /* 8. POL_POLICY_ENROLL_PRODUCTS_BV (has own LAST_UPDATED_DATE) */
  /*    Chain: ENROLL_PRODUCTS.POEN_ID = ENROLLMENTS.ID */
  /*           ENROLLMENTS.POLI_ID = POL_POLICIES_BV.ID */
  /*    Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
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
  /* ---------------------------------------------------------------- */
  /* 9. POL_PARAMETER_VALUES_BV (has own LAST_UPDATED_DATE) */
  /*    Chain: PARAM_VALUES.POEP_ID = ENROLL_PRODUCTS.ID */
  /*           ENROLL_PRODUCTS.POEN_ID = ENROLLMENTS.ID */
  /*           ENROLLMENTS.POLI_ID = POL_POLICIES_BV.ID */
  /*    Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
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
  /* ---------------------------------------------------------------- */
  /* 10. POL_POLICYHOLDERS_BV (has own LAST_UPDATED_DATE) */
  /*     Chain: POLICYHOLDERS.POLI_ID = POL_POLICIES_BV.ID */
  /*     Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS ph
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON ph.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ph.is_deleted = 'N' AND ph.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 11. REL_RELATIONS_BV (has own LAST_UPDATED_DATE) */
  /*     Chain: RELATIONS.ID = POLICYHOLDERS.RELA_ID_PERS */
  /*            POLICYHOLDERS.POLI_ID = POL_POLICIES_BV.ID */
  /*     Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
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
  /* ---------------------------------------------------------------- */
  /* 12. POL_AGENTS_BV via AGENTDETAILS (has own LAST_UPDATED_DATE) */
  /*     Chain: AGENTS.CODE = AGENTDETAILS.AGENT_CODE */
  /*            AGENTDETAILS.BASE_TABLE_ID = POL_POLICIES_BV.ID */
  /*     Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_AGENTS_BV AS ag
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV AS ad
    ON ag.`CODE` = ad.`AGENT_CODE` AND ad.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON ad.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ag.is_deleted = 'N' AND ag.etl_update_date >= '{context.last_load_date}'
  UNION
  /* ---------------------------------------------------------------- */
  /* 13. POL_AGENTS_BV via BANCADETAIL (has own LAST_UPDATED_DATE) */
  /*     Chain: AGENTS.CODE = BANCADETAIL.AGENT_CODE */
  /*            BANCADETAIL.BASE_TABLE_ID = POL_POLICIES_BV.ID */
  /*     Join to POL_POLICIES_BV to resolve CODE */
  /* ---------------------------------------------------------------- */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_AGENTS_BV AS ag
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_BANCADETAIL_BV AS bd
    ON ag.`CODE` = bd.`AGENT_CODE` AND bd.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON bd.`BASE_TABLE_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ag.is_deleted = 'N' AND ag.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS a
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON a.`POLICY_GID` = p.`GID` AND p.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV AS a
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS c
    ON a.`BASE_TABLE_ID` = c.`ID` AND c.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON c.`POLICY_GID` = p.`GID` AND p.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
  UNION
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV AS a
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ATTACHED_POLICY_DATA_BV AS c
    ON a.`BASE_TABLE_ID` = c.`ID` AND c.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON c.`POLICY_GID` = p.`GID` AND p.is_deleted = 'N'
  WHERE
    a.is_deleted = 'N' AND a.etl_update_date >= '{context.last_load_date}'
  UNION
  /* POL_ENROLLMENT_PRODUCTS_BV */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS ep
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS c
    ON ep.`ID` = c.`ENPR_ID` AND c.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS enr
    ON c.`POEN_ID` = enr.`ID` AND enr.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON enr.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    ep.is_deleted = 'N' AND ep.etl_update_date >= '{context.last_load_date}'
  UNION
  /* PAS_PRODUCTS_BV */
  SELECT
    p.`ID` AS base_id,
    p.`CODE` AS base_code
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.PAS_PRODUCTS_BV AS pp
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLL_PRODUCT_DETAILS_BV AS epd
    ON pp.`ID` = epd.`PROD_ID` AND epd.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS ep
    ON epd.`ENPR_ID` = ep.`ID` AND ep.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS b
    ON b.`ENPR_ID` = ep.`ID` AND b.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
    ON a.`ID` = b.`POEN_ID` AND a.is_deleted = 'N'
  JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    ON a.`POLI_ID` = p.`ID` AND p.is_deleted = 'N'
  WHERE
    pp.is_deleted = 'N' AND pp.etl_update_date >= '{context.last_load_date}'
)
SELECT
  *
FROM INCREMENTAL_IDS
"""), ['base_id', 'base_code'])
    df_row22 = talend_schema(df_row22, [('base_id', 'BigDecimal'), ('base_code', 'BigDecimal')])
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ohi_policy_product_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row22.select(F.col("base_id").alias("base_id"), F.col("base_code").alias("base_code")), _t, 'INSERT')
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
    'POL_POLICY_ENROLLMENTS_BV',
    'POL_POLICY_ENROLL_PRODUCTS_BV',
    'POL_ENROLLMENT_PRODUCTS_BV',
    'POL_PARAMETER_VALUES_BV',
    'POL_PARAMETER_ALIASES_BV',
    'POL_POLICIES_DF_COVERAGETYPE_BV',
    'POL_POLICIES_DR_AGENTDETAILS_BV',
    'POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV',
    'OHI_INSURABLE_ENTITIES_BV',
    'POL_POLICIES_DR_BANCADETAIL_BV',
    'POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV',
    'POL_POLICYHOLDERS_BV',
    'REL_RELATIONS_BV',
    'POL_AGENTS_BV',
    'POL_ATTACHED_POLICY_DATA_BV',
    'POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV',
    'POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV',
    'POL_ENROLL_PRODUCT_DETAILS_BV',
    'PAS_PRODUCTS_BV'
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
    # --- tPostgresqlInput tDBInput_11 (PAS_PRODUCTS_BV)
    df_row14 = by_position(read_sql(f"""
SELECT DISTINCT
  a.`POLI_ID`,
  pp.`DESCR` AS product_name
/*    ,ep.\"CODE\" */
/*   ,ep.\"UIN\"        AS uin */
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_product_incremental_id AS i
  ON i.base_id = a.`POLI_ID`
LEFT JOIN (
  SELECT
    `ENPR_ID`,
    __lat_k0
  FROM (
    SELECT
      b2.`ENPR_ID`,
      b2.`POEN_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY b2.`POEN_ID` ORDER BY b2.`START_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS b2
    WHERE
      b2.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS b
  ON b.__lat_k0 = a.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS ep
  ON ep.`ID` = b.`ENPR_ID` AND ep.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLL_PRODUCT_DETAILS_BV AS epd
  ON epd.`ENPR_ID` = ep.`ID` AND epd.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.PAS_PRODUCTS_BV AS pp
  ON pp.`ID` = epd.`PROD_ID` AND pp.is_deleted = 'N'
WHERE
  a.is_deleted = 'N'
"""), ['POLI_ID', 'product_name'])
    df_row14 = talend_schema(df_row14, [('POLI_ID', 'BigDecimal'), ('product_name', 'String')])
    # --- tPostgresqlInput tDBInput_5 (POL_POLICIES_BV)
    df_row7 = by_position(read_sql(f"""
WITH `CHANGED_APP_IDS` AS (
  SELECT DISTINCT
    p.`APPLICATION_ID`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
  JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_product_incremental_id AS i
    ON i.base_id = p.`ID`
  WHERE
    p.is_deleted = 'N'
), `CHANGED_PN` AS (
  SELECT DISTINCT
    p.`POLICY_NUMBER`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
  JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_product_incremental_id AS i
    ON i.base_id = p.`ID`
  WHERE
    p.is_deleted = 'N' AND p.`POLICY_NUMBER` IS NOT NULL
), `POL_APPROVED` AS (
  SELECT
    *
  FROM (
    SELECT
      p.`ID`,
      p.`VERSION`,
      p.`POLICY_NUMBER`,
      p.`ADULTS_COVERED`,
      p.`CHILD_COVERED`,
      p.`PLAN_NAME`,
      p.`ROOM_RENT_MODIFICATION`,
      p.`IS_ACH_SIOPTED_DESCR`,
      p.`CREATION_DATE`,
      p.`LAST_UPDATED_DATE`,
      CASE
        WHEN CAST(COALESCE(NULLIF(TRIM(p.`RENEWAL_VERSION`), ''), '0') AS DECIMAL) > 0
        THEN CAST(p.`APPLICATION_ID` AS STRING) || '_' || CAST(p.`RENEWAL_VERSION` AS STRING)
        ELSE CAST(p.`APPLICATION_ID` AS STRING)
      END AS `DERIVED_APPLICATION_ID`,
      ROW_NUMBER() OVER (PARTITION BY p.`POLICY_NUMBER` ORDER BY p.`VERSION` DESC NULLS FIRST) AS `ANCHOR_RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS p
    JOIN `CHANGED_APP_IDS` AS c
      ON c.`APPLICATION_ID` = p.`APPLICATION_ID`
    WHERE
      p.is_deleted = 'N' AND p.`STATUS` = 'APPROVED' AND p.`POLICY_NUMBER` IS NOT NULL
  ) AS `ranked`
  WHERE
    `ANCHOR_RN` = 1
), `POL_ANCHOR` AS (
  SELECT
    *
  FROM (
    SELECT
      d.*,
      MAX(d.`VERSION`) OVER (PARTITION BY d.`DERIVED_APPLICATION_ID`) AS `MAX_VERSION`
    FROM `POL_APPROVED` AS d
  ) AS x
  WHERE
    x.`VERSION` = x.`MAX_VERSION`
    AND x.`POLICY_NUMBER` IN (
      SELECT
        `POLICY_NUMBER`
      FROM `CHANGED_PN`
    )
), `PARAM_CODES` AS (
  SELECT
    `ID`,
    `CODE`
  FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_ALIASES_BV
  WHERE
    is_deleted = 'N'
    AND `CODE` IN (
      'BASE_SUM_INSURED',
      'PERSONAL_ACCIDENT_SI',
      'ANNUAL_AGGREGATE_DEDUCTIBLE',
      'MATERNITY_WAIT_PERIOD'
    )
)
SELECT DISTINCT
  CAST(P.`POLICY_NUMBER` AS STRING) AS policy_number,
  P.`DERIVED_APPLICATION_ID` AS application_id,
  P.`ADULTS_COVERED` AS adultcovered,
  P.`CHILD_COVERED` AS childcovered,
  CAST(EP.`CODE` AS STRING) AS name_of_the_product,
  EP.`DESCR` AS card_type_variant,
  P.`PLAN_NAME` AS product_name_desc,
  CAST(NULL AS STRING) AS plan_id,
  MAX(CASE WHEN PV.`CODE` = 'BASE_SUM_INSURED' THEN PV.`AMOUNT` END) AS plan_limit,
  MAX(CASE WHEN PV.`CODE` = 'BASE_SUM_INSURED' THEN PV.`AMOUNT` END) AS floater_limit,
  MAX(CASE WHEN PV.`CODE` = 'PERSONAL_ACCIDENT_SI' THEN PV.`AMOUNT` END) AS pa_limit,
  CAST(NULL AS DECIMAL) AS corp_floater_limit,
  CT.`COVERAGE_TYPE` AS plan_type,
  CT.`COVERAGE_TYPE_DESCR` AS si_type,
  CT.`COVERAGE_TYPE_DESCR` AS si_type_new_temp,
  MAX(PE.`PED_TENURE`) AS preexist_wait_period,
  CAST(EP.`PRODUCT_ID` AS STRING) AS product_code,
  CAST(NULL AS STRING) AS product_version,
  CAST(NULL AS STRING) AS waitingperiod,
  CASE
    WHEN MAX(CASE WHEN PV.`CODE` = 'MATERNITY_WAIT_PERIOD' THEN PV.`AMOUNT` END) IS NOT NULL
    THEN 'Y'
    ELSE 'N'
  END AS maternity,
  P.`IS_ACH_SIOPTED_DESCR` AS si_mandate,
  P.`ROOM_RENT_MODIFICATION` AS roomcategory,
  MAX(CASE WHEN PV.`CODE` = 'ANNUAL_AGGREGATE_DEDUCTIBLE' THEN PV.`AMOUNT` END) AS deduct_amount,
  MAX(CASE WHEN PV.`CODE` = 'ANNUAL_AGGREGATE_DEDUCTIBLE' THEN PV.`AMOUNT` END) AS deduct_amount_d,
  CAST(NULL AS STRING) AS network_category,
  EP.`DESCR` AS cover_type_desc,
  P.`CREATION_DATE` AS create_datetime_src,
  P.`LAST_UPDATED_DATE` AS upd_datetime_src,
  P.`ID`,
  GL.`PRODUCT` AS product_gl,
  GL.`LOB` AS line_of_business
/* ,EP.\"CODE\"::character varying           AS product_name */
FROM `POL_ANCHOR` AS P
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS PE
  ON PE.`POLI_ID` = P.`ID` AND PE.is_deleted = 'N'
JOIN (
  SELECT
    `ID`,
    `ENPR_ID`,
    __lat_k0
  FROM (
    SELECT
      enp2.`ID`,
      enp2.`ENPR_ID`,
      enp2.`POEN_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY enp2.`POEN_ID` ORDER BY enp2.`START_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS enp2
    WHERE
      enp2.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS ENP
  ON ENP.__lat_k0 = PE.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS EP
  ON EP.`ID` = ENP.`ENPR_ID` AND EP.is_deleted = 'N'
LEFT JOIN (
  SELECT
    `CODE`,
    `AMOUNT`,
    __lat_k0
  FROM (
    SELECT
      pc.`CODE`,
      pv.`AMOUNT`,
      pv.`POEP_ID` AS __lat_k0,
      ROW_NUMBER() OVER (
        PARTITION BY pv.`POEP_ID`, pv.`PARA_ID`
        ORDER BY pv.`PARA_ID` NULLS LAST, pv.`START_DATE` DESC NULLS FIRST
      ) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS pv
    JOIN `PARAM_CODES` AS pc
      ON pc.`ID` = pv.`PARA_ID`
    WHERE
      pv.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS PV
  ON PV.__lat_k0 = ENP.`ID`
LEFT JOIN (
  SELECT
    `COVERAGE_TYPE`,
    `COVERAGE_TYPE_DESCR`,
    __lat_k0
  FROM (
    SELECT
      ct2.`COVERAGE_TYPE`,
      ct2.`COVERAGE_TYPE_DESCR`,
      ct2.`BASE_TABLE_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY ct2.`BASE_TABLE_ID` ORDER BY ct2.`START_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_COVERAGETYPE_BV AS ct2
    WHERE
      ct2.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS CT
  ON CT.__lat_k0 = P.`ID`
LEFT JOIN (
  SELECT
    `PRODUCT`,
    `LOB`,
    __lat_k0
  FROM (
    SELECT
      gl2.`PRODUCT`,
      gl2.`LOB`,
      gl2.`BASE_TABLE_ID` AS __lat_k0,
      ROW_NUMBER() OVER (PARTITION BY gl2.`BASE_TABLE_ID` ORDER BY gl2.`START_DATE` DESC NULLS FIRST) AS __lat_rn
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_GL_BV AS gl2
    WHERE
      gl2.is_deleted = 'N'
  ) AS __lat
  WHERE
    __lat_rn <= 1
) AS GL
  ON GL.__lat_k0 = P.`ID`
WHERE
  P.`POLICY_NUMBER` IS NOT NULL
GROUP BY
  P.`POLICY_NUMBER`,
  P.`DERIVED_APPLICATION_ID`,
  P.`ADULTS_COVERED`,
  P.`CHILD_COVERED`,
  P.`PLAN_NAME`,
  P.`ROOM_RENT_MODIFICATION`,
  P.`IS_ACH_SIOPTED_DESCR`,
  P.`CREATION_DATE`,
  P.`LAST_UPDATED_DATE`,
  P.`ID`,
  EP.`PRODUCT_ID`,
  EP.`CODE`,
  EP.`DESCR`,
  CT.`COVERAGE_TYPE`,
  CT.`COVERAGE_TYPE_DESCR`,
  GL.`PRODUCT`,
  GL.`LOB`
"""), ['policy_number', 'application_id', 'adultcovered', 'childcovered', 'name_of_the_product', 'card_type_variant', 'product_name_desc', 'plan_id', 'plan_limit', 'floater_limit', 'pa_limit', 'corp_floater_limit', 'plan_type', 'si_type', 'si_type_new_temp', 'preexist_wait_period', 'product_code', 'product_version', 'waitingperiod', 'maternity', 'si_mandate', 'roomcategory', 'deduct_amount', 'deduct_amount_d', 'network_category', 'cover_type_desc', 'create_datetime_src', 'upd_datetime_src', 'ID', 'product_gl', 'line_of_business'])
    df_row7 = talend_schema(df_row7, [('policy_number', 'String'), ('application_id', 'String'), ('adultcovered', 'BigDecimal'), ('childcovered', 'BigDecimal'), ('name_of_the_product', 'String'), ('card_type_variant', 'String'), ('product_name_desc', 'String'), ('plan_id', 'String'), ('plan_limit', 'BigDecimal'), ('floater_limit', 'BigDecimal'), ('pa_limit', 'BigDecimal'), ('corp_floater_limit', 'BigDecimal'), ('plan_type', 'String'), ('si_type', 'String'), ('si_type_new_temp', 'String'), ('preexist_wait_period', 'BigDecimal'), ('product_code', 'String'), ('product_version', 'String'), ('waitingperiod', 'String'), ('maternity', 'String'), ('si_mandate', 'String'), ('roomcategory', 'String'), ('deduct_amount', 'BigDecimal'), ('deduct_amount_d', 'BigDecimal'), ('network_category', 'String'), ('cover_type_desc', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('ID', 'BigDecimal'), ('product_gl', 'String'), ('line_of_business', 'String')])
    # --- tPostgresqlInput tDBInput_7 (POL_POLICIES_DR_AGENTDETAILS_BV)
    df_row8 = by_position(read_sql(f"""
SELECT DISTINCT
  P.`ID`,
  AD.`SALES_BRANCH` AS sales_zone
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV AS AD
  ON AD.`BASE_TABLE_ID` = P.`ID` AND AD.is_deleted = 'N'
WHERE
  P.is_deleted = 'N'
  AND P.`ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_product_incremental_id
  )
"""), ['ID', 'SALES_BRANCH'])
    df_row8 = talend_schema(df_row8, [('ID', 'BigDecimal'), ('SALES_BRANCH', 'String')])
    # --- tPostgresqlInput tDBInput_8 (POL_POLICY_ENROLLMENTS_BV)
    df_row11 = by_position(read_sql(f"""
SELECT DISTINCT
  ENR.`POLI_ID`,
  EP.`WAITING_PERIOD_APPLICABLE` AS waitingperiod
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS ENR
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV AS EP
  ON ENR.`ID` = EP.`BASE_TABLE_ID` AND EP.is_deleted = 'N'
WHERE
  ENR.is_deleted = 'N'
  AND EXISTS(
    SELECT
      1
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_BV AS P1
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS IE1
      ON P1.`OLDEST_MEMBER_ON_POLICY` = IE1.`CODE` AND IE1.is_deleted = 'N'
    WHERE
      ENR.`POLI_ID` = P1.`ID` AND ENR.`INSE_ID` = IE1.`ID` AND P1.is_deleted = 'N'
  )
  AND ENR.`POLI_ID` IN (
    SELECT
      base_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.ohi_policy_product_incremental_id
  )
"""), ['POLI_ID', 'waitingperiod'])
    df_row11 = talend_schema(df_row11, [('POLI_ID', 'BigDecimal'), ('waitingperiod', 'String')])
    # --- tMap tMap_3
    _m = df_row7.alias('row7')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row7.ID")).eqNullSafe(F.col("row11.POLI_ID")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row7.ID")).eqNullSafe(F.col("row8.ID")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row7.ID")).eqNullSafe(F.col("row14.POLI_ID")), 'left')
    df_copyOfout1_0 = _m.select(
    F.col("row7.policy_number").alias('policy_number'),
    F.col("row7.application_id").alias('application_id'),
    F.col("row7.adultcovered").alias('adultcovered'),
    F.col("row7.childcovered").alias('childcovered'),
    F.col("row7.name_of_the_product").alias('name_of_the_product'),
    F.col("row7.card_type_variant").alias('card_type_variant'),
    F.col("row7.product_name_desc").alias('product_name_desc'),
    F.col("row7.plan_id").alias('plan_id'),
    F.col("row7.plan_limit").alias('plan_limit'),
    F.lit(Decimal(str(0))).alias('floater_limit'),
    F.col("row7.pa_limit").alias('pa_limit'),
    F.col("row7.corp_floater_limit").alias('corp_floater_limit'),
    F.col("row7.plan_type").alias('plan_type'),
    F.col("row7.si_type").alias('si_type'),
    F.col("row7.si_type_new_temp").alias('si_type_new_temp'),
    F.col("row7.preexist_wait_period").alias('preexist_wait_period'),
    F.col("row7.product_code").alias('product_code'),
    F.col("row7.product_version").alias('product_version'),
    F.col("row11.waitingperiod").alias('waitingperiod'),
    F.col("row7.maternity").alias('maternity'),
    F.col("row7.si_mandate").alias('si_mandate'),
    F.col("row7.roomcategory").alias('roomcategory'),
    F.col("row7.deduct_amount").alias('deduct_amount'),
    F.col("row7.deduct_amount_d").alias('deduct_amount_d'),
    F.col("row7.network_category").alias('network_category'),
    F.col("row7.cover_type_desc").alias('cover_type_desc'),
    F.lit(None).alias('policy_score'),
    F.lit('N').alias('deletion_status'),
    F.lit('OHI').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('updated_date_policy_master'),
    getCurrentDate().alias('replicationdatetime'),
    F.col("row7.create_datetime_src").alias('create_datetime_src'),
    F.col("row7.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row8.SALES_BRANCH").alias('sales_zone'),
    F.col("row14.product_name").alias('product_name'),
    F.col("row7.product_gl").alias('product_gl'),
    F.col("row7.line_of_business").alias('line_of_business')
)
    # --- tPostgresqlOutput tDBOutput_8 (policy_product_OHI)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1_0.select(F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("adultcovered").alias("adultcovered"), F.col("childcovered").alias("childcovered"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("card_type_variant").alias("card_type_variant"), F.col("product_name_desc").alias("product_name_desc"), F.col("plan_id").alias("plan_id"), F.col("plan_limit").alias("plan_limit"), F.col("floater_limit").alias("floater_limit"), F.col("pa_limit").alias("pa_limit"), F.col("corp_floater_limit").alias("corp_floater_limit"), F.col("plan_type").alias("plan_type"), F.col("si_type").alias("si_type"), F.col("si_type_new_temp").alias("si_type_new_temp"), F.col("preexist_wait_period").alias("preexist_wait_period"), F.col("product_code").alias("product_code"), F.col("product_version").alias("product_version"), F.col("waitingperiod").alias("waitingperiod"), F.col("maternity").alias("maternity"), F.col("si_mandate").alias("si_mandate"), F.col("roomcategory").alias("roomcategory"), F.col("deduct_amount").alias("deduct_amount"), F.col("deduct_amount_d").alias("deduct_amount_d"), F.col("network_category").alias("network_category"), F.col("cover_type_desc").alias("cover_type_desc"), F.col("policy_score").alias("policy_score"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("updated_date_policy_master").alias("updated_date_policy_master"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("sales_zone").alias("sales_zone"), F.col("product_name").alias("product_name"), F.col("product_gl").alias("product_gl"), F.col("line_of_business").alias("line_of_business")), _t, 'UPDATE_OR_INSERT', keys=['policy_number'])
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
