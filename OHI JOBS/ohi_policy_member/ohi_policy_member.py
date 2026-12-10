# Databricks notebook source
# Translated from Talend job ohi_policy_member 0.7 (OHI JOBS/ohi_policy_member/process/ohi_policy_member_0.7.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'ohi_policy_member'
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
 'target_table_name': 'ohi_policy_member',
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_ohi_policy_member.csv"',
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
      `ID`,
      `CODE`,
      `POLICY_NUMBER`,
      `APPLICATION_ID`,
      `CREATION_DATE`,
      `POLICY_TERM`,
      `POLICY_SUB_STATUS`,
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
), `ENROLLED_MEMBERS` AS (
  SELECT
    `INSE_ID`,
    `POLI_ID`,
    `AGE`,
    `MEMBER_ID`,
    `MEMBER_REL_ID`,
    `MEMBER_FIRST_NAME`,
    `MEMBER_MIDDLE_NAME`,
    `GENDER`,
    `MEMBER_LAST_NAME`,
    `DOB`,
    `START_DATE`,
    `END_DATE`,
    `BASE_SI`,
    `PA_SI`,
    `PRODUCT_NAME`
  FROM (
    SELECT
      `PE`.`INSE_ID`,
      `PE`.`POLI_ID`,
      `PE`.`AGE`,
      `IE`.`CODE` AS `MEMBER_ID`,
      `MR`.`ID` AS `MEMBER_REL_ID`,
      `MR`.`FIRST_NAME` AS `MEMBER_FIRST_NAME`,
      `MR`.`MIDDLE_NAME` AS `MEMBER_MIDDLE_NAME`,
      `MR`.`GENDER`,
      `MR`.`NAME` AS `MEMBER_LAST_NAME`,
      `MR`.`DATE_OF_BIRTH` AS `DOB`,
      `ENP`.`START_DATE`,
      `ENP`.`END_DATE`,
      `PV`.`AMOUNT` AS `BASE_SI`,
      `PV2`.`AMOUNT` AS `PA_SI`,
      `PROD`.`CODE` AS `PRODUCT_NAME`,
      ROW_NUMBER() OVER (
        PARTITION BY `PE`.`ID`, `ENP`.`ID`
        ORDER BY `MR`.`OBJECT_VERSION_NUMBER` DESC, `MR`.`ID` DESC NULLS FIRST
      ) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS `PE`
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.OHI_INSURABLE_ENTITIES_BV AS `IE`
      ON `PE`.`INSE_ID` = `IE`.`ID` AND `IE`.is_deleted = 'N'
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS `MR`
      ON `IE`.`CODE` = `MR`.`CODE` AND `MR`.is_deleted = 'N'
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS `ENP`
      ON `PE`.`ID` = `ENP`.`POEN_ID` AND `ENP`.is_deleted = 'N'
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS `PV`
      ON `ENP`.`ID` = `PV`.`POEP_ID`
      AND `PV`.`PARA_ID` = 215689595
      AND `PV`.is_deleted = 'N'
    LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_PARAMETER_VALUES_BV AS `PV2`
      ON `ENP`.`ID` = `PV2`.`POEP_ID`
      AND `PV2`.`PARA_ID` = 401034981
      AND `PV2`.is_deleted = 'N'
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLLMENT_PRODUCTS_BV AS `PROD`
      ON `ENP`.`ENPR_ID` = `PROD`.`ID` AND `PROD`.is_deleted = 'N'
    WHERE
      `PE`.is_deleted = 'N'
  ) AS `em_sub`
  WHERE
    `RN` = 1
), `ACTIVE_CONTR_PERIOD` AS (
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
    /* WHERE (\"END_DATE\" IS NULL OR CURRENT_DATE <= \"END_DATE\") */
    WHERE
      is_deleted = 'N'
  ) AS `sub`
  WHERE
    `RN` = 1
), `MAIN_AGENTDETAIL` AS (
  SELECT
    `BASE_TABLE_ID`,
    `AGENT_CODE`,
    `CHANNEL_CODE`
  FROM (
    SELECT
      `BASE_TABLE_ID`,
      `AGENT_CODE`,
      `CHANNEL_CODE`,
      ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_AGENTDETAILS_BV
    /* -(\"END_DATE\"::DATE IS NULL OR CURRENT_DATE <= \"END_DATE\"::DATE) AND */
    WHERE
      is_deleted = 'N'
  ) AS `sub`
  WHERE
    `RN` = 1
), `PH_CURRENT_ADDRESS` /* ==== CHANGED IN v2 ==== */ AS (
  SELECT
    `POLI_ID`,
    `STATE`,
    `PHONE_NUMBER_BUSINESS`,
    `PHONE_NUMBER_MOBILE`
  FROM (
    SELECT
      `PH`.`POLI_ID`,
      `ADDR`.`PINCODE_ADDRESS_DESCR` AS `STATE`,
      `REL`.`PHONE_NUMBER_BUSINESS`,
      `REL`.`PHONE_NUMBER_MOBILE`,
      ROW_NUMBER() OVER (
        PARTITION BY `PH`.`POLI_ID`
        ORDER BY `ADDR`.`START_DATE` DESC, `ADDR`.`ID` DESC NULLS FIRST
      ) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICYHOLDERS_BV AS `PH`
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_RELATIONS_BV AS `REL`
      ON `PH`.`RELA_ID_PERS` = `REL`.`ID` AND `REL`.is_deleted = 'N'
    JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_ADDRESSES_BV AS `ADDR`
      ON `ADDR`.`RELA_ID` = `REL`.`ID` AND `ADDR`.is_deleted = 'N'
    WHERE
      `PH`.is_deleted = 'N'
      AND `ADDR`.`ADTY_ID` IN (
        SELECT
          `ID`
        FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.REL_ADDRESS_TYPES_BV
        WHERE
          `CODE` = 'CURRENT' AND is_deleted = 'N'
      )
  ) AS `sub`
  WHERE
    `RN` = 1
), `CURRENT_COVERAGE` /* ==== END v2 CHANGE ==== */ /* ==== ADDED IN v3 ==== */ AS (
  SELECT
    `BASE_TABLE_ID`,
    `COVERAGE_TYPE_DESCR`
  FROM (
    SELECT
      `BASE_TABLE_ID`,
      `COVERAGE_TYPE_DESCR`,
      ROW_NUMBER() OVER (PARTITION BY `BASE_TABLE_ID` ORDER BY `START_DATE` DESC, `ID` DESC NULLS FIRST) AS `RN`
    FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DF_COVERAGETYPE_BV
    WHERE
      is_deleted = 'N'
  ) AS `sub`
  WHERE
    `RN` = 1
)
/* ==== END v3 CHANGE ==== */
SELECT DISTINCT
  `P`.`ID`,
  `P`.`CODE`,
  `P`.`POLICY_NUMBER`,
  `P`.`APPLICATION_ID`,
  `P`.`CREATION_DATE` AS `Application_Creation_Date`,
  `P`.`POLICY_TERM`,
  `P`.`POLICY_SUB_STATUS` AS `POLICY_STATUS`,
  `EM`.`MEMBER_ID`,
  `EM`.`MEMBER_FIRST_NAME`,
  `EM`.`MEMBER_MIDDLE_NAME`,
  `EM`.`MEMBER_LAST_NAME`,
  `EM`.`GENDER`,
  `EM`.`DOB`,
  `EM`.`AGE`,
  `EM`.`PRODUCT_NAME`,
  `AGDET`.`AGENT_CODE`,
  `AGDET`.`CHANNEL_CODE` AS `CHANNEL`,
  `CONTRP`.`END_DATE` AS `Policy_END_DATE`,
  `CONTRP`.`START_DATE` AS `Policy_START_DATE`,
  `EM`.`START_DATE` AS `Memb_Start_DT`,
  `EM`.`END_DATE` AS `Memb_End_DT`,
  `PH_CA`.`STATE`,
  `PH_CA`.`PHONE_NUMBER_BUSINESS`,
  `PH_CA`.`PHONE_NUMBER_MOBILE`,
  `EM`.`BASE_SI`,
  `EM`.`PA_SI`,
  `COVT`.`COVERAGE_TYPE_DESCR` AS `POLICY_COVERAGE_TYPE`,
  `POL_CAN`.`CANC_EFFECTIVE_DATE` AS policy_cancellation_effective_date,
  CURRENT_TIMESTAMP() AS `LAST_REFRESH`,
  CURRENT_TIMESTAMP() AS `LAST_UPDATED_DATE_AND_TIME`
FROM `BASE_POLICIES` AS `P`
JOIN `ENROLLED_MEMBERS` AS `EM`
  ON `EM`.`POLI_ID` = `P`.`ID`
LEFT JOIN `ACTIVE_CONTR_PERIOD` AS `CONTRP`
  ON `CONTRP`.`POLI_ID` = `P`.`ID`
LEFT JOIN `MAIN_AGENTDETAIL` AS `AGDET`
  ON `AGDET`.`BASE_TABLE_ID` = `P`.`ID`
LEFT JOIN `PH_CURRENT_ADDRESS` AS `PH_CA`
  ON `PH_CA`.`POLI_ID` = `P`.`ID`
LEFT JOIN `CURRENT_COVERAGE` AS `COVT`
  ON `COVT`.`BASE_TABLE_ID` = `P`.`ID`
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV AS `POL_CAN`
  ON `P`.`ID` = `POL_CAN`.`BASE_TABLE_ID` AND `POL_CAN`.is_deleted = 'N'
"""), ['ID', 'CODE', 'POLICY_NUMBER', 'APPLICATION_ID', 'Application_Creation_Date', 'POLICY_TERM', 'POLICY_STATUS', 'MEMBER_ID', 'MEMBER_FIRST_NAME', 'MEMBER_MIDDLE_NAME', 'MEMBER_LAST_NAME', 'GENDER', 'DOB', 'AGE', 'PRODUCT_NAME', 'AGENT_CODE', 'CHANNEL', 'Policy_END_DATE', 'Policy_START_DATE', 'Memb_Start_DT', 'Memb_End_DT', 'STATE', 'PHONE_NUMBER_BUSINESS', 'PHONE_NUMBER_MOBILE', 'BASE_SI', 'PA_SI', 'POLICY_COVERAGE_TYPE', 'policy_cancellation_effective_date', 'LAST_REFRESH', 'LAST_UPDATED_DATE_AND_TIME'])
    df_row1 = talend_schema(df_row1, [('ID', 'BigDecimal'), ('CODE', 'BigDecimal'), ('POLICY_NUMBER', 'BigDecimal'), ('APPLICATION_ID', 'BigDecimal'), ('Application_Creation_Date', 'Date'), ('POLICY_TERM', 'String'), ('POLICY_STATUS', 'String'), ('MEMBER_ID', 'BigDecimal'), ('MEMBER_FIRST_NAME', 'String'), ('MEMBER_MIDDLE_NAME', 'String'), ('MEMBER_LAST_NAME', 'String'), ('GENDER', 'String'), ('DOB', 'Date'), ('AGE', 'String'), ('PRODUCT_NAME', 'String'), ('AGENT_CODE', 'String'), ('CHANNEL', 'String'), ('Policy_END_DATE', 'Date'), ('Policy_START_DATE', 'Date'), ('Memb_Start_DT', 'Date'), ('Memb_End_DT', 'Date'), ('STATE', 'String'), ('PHONE_NUMBER_BUSINESS', 'String'), ('PHONE_NUMBER_MOBILE', 'String'), ('BASE_SI', 'BigDecimal'), ('PA_SI', 'BigDecimal'), ('POLICY_COVERAGE_TYPE', 'String'), ('policy_cancellation_effective_date', 'Date'), ('LAST_REFRESH', 'Date'), ('LAST_UPDATED_DATE_AND_TIME', 'Date')])
    # --- tPostgresqlInput tDBInput_3 (OHI)
    df_row2 = by_position(read_sql(f"""
SELECT
  a.`POLI_ID`,
  pp.`DESCR` AS product_name
FROM `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLLMENTS_BV AS a
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_POLICY_ENROLL_PRODUCTS_BV AS b
  ON b.`POEN_ID` = a.`ID` AND b.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.POL_ENROLL_PRODUCT_DETAILS_BV AS epd
  ON epd.`ENPR_ID` = b.`ENPR_ID` AND epd.is_deleted = 'N'
LEFT JOIN `nivabupa_{env}_ohi_policy_catalog`.nivabupa_ohi_policy_raw.PAS_PRODUCTS_BV AS pp
  ON pp.`ID` = epd.`PROD_ID` AND pp.is_deleted = 'N'
WHERE
  a.is_deleted = 'N' /* LIMIT 5 */
"""), ['POLI_ID', 'product_name'])
    df_row2 = talend_schema(df_row2, [('POLI_ID', 'BigDecimal'), ('product_name', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['POLI_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.ID")).eqNullSafe(F.col("row2.POLI_ID")), 'left')
    df_out1 = _m.select(
    F.col("row1.CODE").alias('CODE'),
    F.col("row1.POLICY_NUMBER").alias('POLICY_NUMBER'),
    F.col("row1.APPLICATION_ID").alias('APPLICATION_ID'),
    F.col("row1.Application_Creation_Date").alias('Application_Creation_Date'),
    F.col("row1.POLICY_TERM").alias('POLICY_TERM'),
    F.col("row1.POLICY_STATUS").alias('POLICY_STATUS'),
    F.col("row1.MEMBER_ID").alias('MEMBER_ID'),
    F.col("row1.MEMBER_FIRST_NAME").alias('MEMBER_FIRST_NAME'),
    F.col("row1.MEMBER_MIDDLE_NAME").alias('MEMBER_MIDDLE_NAME'),
    F.col("row1.MEMBER_LAST_NAME").alias('MEMBER_LAST_NAME'),
    F.col("row1.GENDER").alias('GENDER'),
    F.col("row1.DOB").alias('DOB'),
    F.col("row1.AGE").alias('AGE'),
    F.col("row1.PRODUCT_NAME").alias('PRODUCT_NAME'),
    F.col("row1.AGENT_CODE").alias('AGENT_CODE'),
    F.col("row1.CHANNEL").alias('CHANNEL'),
    F.col("row1.Policy_END_DATE").alias('Policy_END_DATE'),
    F.col("row1.Policy_START_DATE").alias('Policy_START_DATE'),
    F.col("row1.Memb_Start_DT").alias('Memb_Start_DT'),
    F.col("row1.Memb_End_DT").alias('Memb_End_DT'),
    F.col("row1.STATE").alias('STATE'),
    F.col("row1.PHONE_NUMBER_BUSINESS").alias('PHONE_NUMBER_BUSINESS'),
    F.col("row1.PHONE_NUMBER_MOBILE").alias('PHONE_NUMBER_MOBILE'),
    F.col("row1.BASE_SI").alias('BASE_SI'),
    F.col("row1.PA_SI").alias('PA_SI'),
    F.col("row1.POLICY_COVERAGE_TYPE").alias('POLICY_COVERAGE_TYPE'),
    F.col("row1.LAST_REFRESH").alias('LAST_REFRESH'),
    F.col("row2.product_name").alias('new_product_name'),
    F.col("row1.policy_cancellation_effective_date").alias('policy_cancellation_effective_date'),
    F.col("row1.LAST_UPDATED_DATE_AND_TIME").alias('LAST_UPDATED_DATE_AND_TIME')
)
    # --- tPostgresqlOutput tDBOutput_2 (ohi_policy_member)
    _t = f"nivabupa_{env}_ohi_catalog.nivabupa_ohi_curated.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("CODE").alias("CODE"), F.col("POLICY_NUMBER").alias("POLICY_NUMBER"), F.col("APPLICATION_ID").alias("APPLICATION_ID"), F.col("Application_Creation_Date").alias("Application_Creation_Date"), F.col("POLICY_TERM").alias("POLICY_TERM"), F.col("POLICY_STATUS").alias("POLICY_STATUS"), F.col("MEMBER_ID").alias("MEMBER_ID"), F.col("MEMBER_FIRST_NAME").alias("MEMBER_FIRST_NAME"), F.col("MEMBER_MIDDLE_NAME").alias("MEMBER_MIDDLE_NAME"), F.col("MEMBER_LAST_NAME").alias("MEMBER_LAST_NAME"), F.col("GENDER").alias("GENDER"), F.col("DOB").alias("DOB"), F.col("AGE").alias("AGE"), F.col("PRODUCT_NAME").alias("PRODUCT_NAME"), F.col("AGENT_CODE").alias("AGENT_CODE"), F.col("CHANNEL").alias("CHANNEL"), F.col("Policy_END_DATE").alias("Policy_END_DATE"), F.col("Policy_START_DATE").alias("Policy_START_DATE"), F.col("Memb_Start_DT").alias("Memb_Start_DT"), F.col("Memb_End_DT").alias("Memb_End_DT"), F.col("STATE").alias("STATE"), F.col("PHONE_NUMBER_BUSINESS").alias("PHONE_NUMBER_BUSINESS"), F.col("PHONE_NUMBER_MOBILE").alias("PHONE_NUMBER_MOBILE"), F.col("BASE_SI").alias("BASE_SI"), F.col("PA_SI").alias("PA_SI"), F.col("POLICY_COVERAGE_TYPE").alias("POLICY_COVERAGE_TYPE"), F.col("LAST_REFRESH").alias("LAST_REFRESH"), F.col("new_product_name").alias("new_product_name"), F.col("policy_cancellation_effective_date").alias("policy_cancellation_effective_date"), F.col("LAST_UPDATED_DATE_AND_TIME").alias("LAST_UPDATED_DATE_AND_TIME")), _t, 'INSERT')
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
