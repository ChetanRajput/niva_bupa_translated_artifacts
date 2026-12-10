# Databricks notebook source
# Translated from Talend job underwriting 1.3 (underwriting/process/underwriting_1.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'underwriting'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'dbclass': 'String',
 'dbdriver': 'String',
 'dbusername': 'String',
 'javaurl': 'String',
 'last_load_date': 'String',
 'saltkey': 'String',
 'secretkey': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'source_system2': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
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
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'config_file_path': 'String',
 'hist_table_name': 'String',
 'incremental_end_datetime': 'String',
 'target_table_name2': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': None,
 'source_system': 'HUMS',
 'source_table_name': None,
 'table_name': None,
 'target_table_name': 'underwriting',
 'context_file_path': None,
 'dbclass': None,
 'dbdriver': None,
 'dbusername': None,
 'javaurl': None,
 'last_load_date': None,
 'saltkey': None,
 'secretkey': None,
 'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'source_system2': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'HUMS',
 'sourcedbmainschema2': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_operations',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'config_file_path': '"/home/nivanewbi/context_underwriting_prod.csv"',
 'hist_table_name': None,
 'incremental_end_datetime': None,
 'target_table_name2': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    if context.incrementalload:  # RunIf tJava_2 -> tJava_8
        sj_tJava_8()
    if (not context.incrementalload):  # RunIf tJava_2 -> tJava_7
        sj_tJava_7()
    sj_tJava_5()  # SUBJOB_OK tJava_2 -> tJava_5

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
    F.lit(context.source_table_name).alias('table_name'),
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
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tJavaRow tJavaRow_1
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
    # --- tSendMail tSendMail_1
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_2()  # SUBJOB_OK tJava_3 -> tJava_2

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
SELECT
  CAST(MIN(last_load_date) AS TIMESTAMP) AS last_load_date
FROM (
  SELECT
    MAX(CAST(created_date AS DATE)) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
  UNION ALL
  SELECT
    MAX(CAST(last_load_date AS DATE)) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
) AS ab /* select '2025-01-10 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_4()  # COMPONENT_OK tJavaRow_2 -> tJava_4

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.incremental_end_datetime),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_3

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_3_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_2
    sj_tJava_1()  # SUBJOB_OK tJava_5 -> tJava_1

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_7 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = True
    context.source_table_name = 'T_MEMBER_INFO'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_10 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_10 -> tJava_3

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_1 -> tJava_11
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_ods)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_12()  # COMPONENT_ERROR tDBConnection_3 -> tJava_12
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass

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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_11 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_2()  # COMPONENT_OK tSendMail_2 -> tDie_2

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_12 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_1()  # COMPONENT_OK tSendMail_3 -> tDie_1

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('failed due to connection issue', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('failed due to connection issue', 4)

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (T_MEMBER_INFO)
    df_row1 = by_position(read_sql(f"""
WITH cte_recommendation AS (
  SELECT
    `MEMBER_ID_FK`,
    `PROPOSER_ID_FK`,
    `COMMENTS`,
    `PPCUWDECISION`,
    ROW_NUMBER() OVER (PARTITION BY `MEMBER_ID_FK`, `PROPOSER_ID_FK` ORDER BY `O_ID` ASC NULLS LAST) AS rwn
  FROM `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_RECOMMENDATION
)
SELECT
  A.`O_ID` AS mi_o_id,
  `MBR_ID_CARD_NO` AS piv_mbr_no,
  `MBR_FIRST_NAME` AS first_name,
  `MBR_MIDDLE_NAME` AS middle_name,
  `MBR_LAST_NAME` AS last_name,
  `MBR_IS_HYPERTENSION` AS is_hypertension,
  `MBR_IS_DIABETES` AS is_diabetes,
  `MER_HEIGHT` AS height,
  `MER_WEIGHT` AS weight,
  `MBR_MBRSHP_NO` AS membership_id,
  `MBR_LOADING_FACTOR` AS loading_factor,
  `CCS_APPLICATION_REF_NUMBER` AS ccs_application_ref_number,
  B.`O_ID` AS pi_o_id,
  `CONT_SALES_CODE` AS sales_code,
  `CONT_SALES_NAME` AS sales_name,
  REGEXP_REPLACE(`CONT_AGT_BRK_CODE`, '^~', '') AS agent_code,
  REGEXP_REPLACE(`CONT_AGT_BRK_NAME`, '^~', '') AS agent_name, /* REPLACE(\"CONT_AGT_BRK_CODE\",'~',NULL)	as	agent_code	, */
  B.`CREATE_DATE` AS proposal_create_date,
  B.`CASE_AGE` AS case_age,
  REGEXP_REPLACE(`CUST_PIVOTAL_ID`, '^~', '') AS customer_id, /* REPLACE(REPLACE(\"CUST_PIVOTAL_ID\",'~',NULL),',',' ')	*/
  REGEXP_REPLACE(`CUST_PIVOTAL_APP_ID`, '^~', '') AS application_id,
  REGEXP_REPLACE(`CUST_APP_NO`, '^~', '') AS application_number,
  CASE WHEN `CUST_RENEW_FLAG` = '~Y' THEN 'Renewal' ELSE 'New Business' END AS business_type,
  `WDMS_WORK_ITEM_ID` AS application_form_id,
  SUBSTRING(`PIV_UW_DECISION_DATE`, 2, LOCATE(' ', `PIV_UW_DECISION_DATE`) - 2) AS decision_date,
  CAST(TRIM(LEADING '~' FROM `PIV_AMOUNT`) AS DECIMAL) * 1 AS piv_amount,
  CAST(TRIM(LEADING '~' FROM `PIV_AMOUNT`) AS DECIMAL) * 1 / 1.18 AS net_premium,
  REPLACE(PStatus.`STATUS_NAME`, ',', ' ') AS application_level_status,
  REPLACE(MStatus.`STATUS_NAME`, ',', ' ') AS member_level_status,
  REPLACE(TPUDFI.`DECISION`, ',', ' ') AS app_level_final_decision,
  REPLACE(TMUDFI.`DECISION`, ',', ' ') AS member_level_final_decision,
  REPLACE(TPUDINT.`DECISION`, ',', ' ') AS app_level_final_decision2,
  REPLACE(TMUDINT.`DECISION`, ',', ' ') AS member_level_final_decision2,
  TRIM(
    SUBSTRING(
      REPLACE(
        REPLACE(REPLACE(REPLACE(`PPCUWDECISION`, CHR(  13), ''), CHR(  10), ' '), ',', ' '),
        '\"\"\"\"\"\"\"\"',
        ''
      ),
      1,
      1000
    )
  ) AS private_comments,
  TRIM(
    SUBSTRING(
      REPLACE(
        REPLACE(REPLACE(REPLACE(`COMMENTS`, CHR(  13), ''), CHR(  10), ' '), ',', ' '),
        '\"\"\"\"',
        ''
      ),
      1,
      1000
    )
  ) AS public_comments,
  DeclMem.`DESCRIPTION` AS mem_decline_reason,
  DeclApp.`DESCRIPTION` AS prop_decline_reason,
  CAST(REGEXP_REPLACE(`MBR_DOB`, '^~', '') AS DATE) AS member_dob,
  CAST(ROW_NUMBER() OVER (
    PARTITION BY `PROPOSAL_INFO_FK`
    ORDER BY CAST(REGEXP_REPLACE(`MBR_DOB`, '^~', '') AS DATE) ASC NULLS LAST
  ) AS INT) AS app_id_max_age
FROM `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_MEMBER_INFO AS A
INNER JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_PROPOSAL_INFO AS B
  ON A.`PROPOSAL_INFO_FK` = B.`O_ID`
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_STATUS AS PStatus
  ON B.`PIV_UW_STATUS_FK` = PStatus.`STATUS_ID`
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_STATUS AS MStatus
  ON A.`PIV_UW_STATUS_FK` = MStatus.`STATUS_ID`
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_UNDERWRITING_DECISION AS TPUDFI
  ON TPUDFI.`O_ID` = B.`DECISION_ID_FK`
  AND (
    TPUDFI.`DISPLAYON` = 'REC'
    OR TPUDFI.`DISPLAYON` = 'Other'
    OR TPUDFI.`DISPLAYON` = 'None'
  )
  AND NOT TPUDFI.`O_ID` IN (26, 28)
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_UNDERWRITING_DECISION AS TMUDFI
  ON TMUDFI.`O_ID` = A.`DECISION_ID_FK`
  AND (
    TMUDFI.`DISPLAYON` = 'REC'
    OR TMUDFI.`DISPLAYON` = 'Other'
    OR TMUDFI.`DISPLAYON` = 'None'
  )
  AND NOT TMUDFI.`O_ID` IN (26, 28)
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_UNDERWRITING_DECISION AS TPUDINT
  ON TPUDINT.`O_ID` = B.`DECISION_ID_FK`
  AND (
    TPUDINT.`DISPLAYON` = 'PPC'
    OR TPUDINT.`DISPLAYON` = 'Summary'
    OR TPUDINT.`O_ID` IN (26, 28)
  )
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_UNDERWRITING_DECISION AS TMUDINT
  ON TMUDINT.`O_ID` = A.`DECISION_ID_FK`
  AND (
    TMUDINT.`DISPLAYON` = 'PPC'
    OR TMUDINT.`DISPLAYON` = 'Summary'
    OR TMUDINT.`O_ID` IN (26, 28)
  )
LEFT JOIN cte_recommendation AS C
  ON C.`MEMBER_ID_FK` = A.`O_ID` AND C.`PROPOSER_ID_FK` = B.`O_ID` AND C.rwn = 1
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_SYS_CODE AS DeclMem
  ON A.`DECLINE_REASON` = DeclMem.`SYS_CODE` AND DeclMem.`SYS_TYPE` = 'DECLINE_REASON'
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_SYS_CODE AS DeclApp
  ON B.`DECLINE_REASON` = DeclApp.`SYS_CODE` AND DeclApp.`SYS_TYPE` = 'DECLINE_REASON'
WHERE
  A.`CREATE_DATE` >= '2024-04-01 00:00:00' /* with cte_recommendation as (select \"MEMBER_ID_FK\",\"PROPOSER_ID_FK\",\"COMMENTS\",\"PPCUWDECISION\"
,ROW_NUMBER() OVER (PARTITION BY \"MEMBER_ID_FK\",\"PROPOSER_ID_FK\" ORDER BY \"O_ID\" ASC) rwn	
from \"HUMS\".\"T_RECOMMENDATION\"
)
select 
A.\"O_ID\"	as	mi_o_id	,
\"MBR_ID_CARD_NO\"	as	piv_mbr_no	,
\"MBR_FIRST_NAME\"	as	first_name	,
\"MBR_MIDDLE_NAME\"	as	middle_name	,
\"MBR_LAST_NAME\"	as	last_name	,
\"MBR_IS_HYPERTENSION\"	as	is_hypertension	,
\"MBR_IS_DIABETES\"	as	is_diabetes	,
\"MER_HEIGHT\"	as	height	,
\"MER_WEIGHT\"	as	weight	,
\"MBR_MBRSHP_NO\"	as	membership_id	,
\"MBR_LOADING_FACTOR\"	as	loading_factor,
\"CCS_APPLICATION_REF_NUMBER\"	as	ccs_application_ref_number	,
B.\"O_ID\"	as	pi_o_id	,
\"CONT_SALES_CODE\"	as	sales_code	,
\"CONT_SALES_NAME\"	as	sales_name	,
REPLACE(\"CONT_AGT_BRK_CODE\",'~',NULL)	as	agent_code	,
REPLACE(\"CONT_AGT_BRK_NAME\",'~',NULL)	as	agent_name	,
B.\"CREATE_DATE\"	as	proposal_create_date	,
B.\"CASE_AGE\"	as	case_age	,
REPLACE(REPLACE(\"CUST_PIVOTAL_ID\",'~',NULL),',',' ')	as	customer_id	,
REPLACE(\"CUST_PIVOTAL_APP_ID\",'~',NULL)	as	application_id	,
REPLACE(REPLACE(\"CUST_APP_NO\",'~',NULL),',',' ')	as	application_number	,
CASE
    WHEN \"CUST_RENEW_FLAG\" = '~Y'
    THEN 'Renewal'
    ELSE 'New Business'
  END	as	business_type	,
\"WDMS_WORK_ITEM_ID\"	as	application_form_id	

,
SUBSTRING(\"PIV_UW_DECISION_DATE\" FROM 2 FOR POSITION(' ' IN \"PIV_UW_DECISION_DATE\") - 2)
	as decision_date,
  TRIM(LEADING '~' FROM \"PIV_AMOUNT\")::numeric*1 as piv_amount,
  TRIM(LEADING '~' FROM \"PIV_AMOUNT\")::numeric*1/1.18 as net_premium,
REPLACE(PStatus.\"STATUS_NAME\",',',' ') as application_level_status,
REPLACE(MStatus.\"STATUS_NAME\",',',' ') as member_level_status,
REPLACE(TPUDFI.\"DECISION\",',',' ') as app_level_final_decision,
REPLACE(TMUDFI.\"DECISION\",',',' ') as member_level_final_decision,
REPLACE(TPUDINT.\"DECISION\",',',' ') as app_level_final_decision2,
REPLACE(TMUDINT.\"DECISION\",',',' ') as member_level_final_decision2,
	TRIM(
    SUBSTRING(
        REPLACE(
            REPLACE(
                REPLACE(
                    REPLACE(\"PPCUWDECISION\", CHR(13), ''),
                CHR(10), ' '),
            ',', ' '),
        '\"\"\"\"\"\"\"\"', ''
    ) FROM 1 FOR 1000
)) AS private_comments,

	
TRIM(
    SUBSTRING(
        REPLACE(
            REPLACE(
                REPLACE(
                    REPLACE(\"COMMENTS\", CHR(13), ''),
                CHR(10), ' '),
            ',', ' '),
        '\"\"\"\"', ''
    ) FROM 1 FOR 1000
)) AS public_comments,

	
DeclMem.\"DESCRIPTION\" as mem_decline_reason,
DeclApp.\"DESCRIPTION\" as prop_decline_reason
	
from \"HUMS\".\"T_MEMBER_INFO\" A 
inner join \"HUMS\".\"T_PROPOSAL_INFO\" B 
	on A.\"PROPOSAL_INFO_FK\" = B.\"O_ID\"

left join  \"HUMS\".\"T_STATUS\" PStatus 
	on B.\"PIV_UW_STATUS_FK\"=PStatus.\"STATUS_ID\"
	
left join  \"HUMS\".\"T_STATUS\" MStatus 
	on A.\"PIV_UW_STATUS_FK\"=MStatus.\"STATUS_ID\"

left join \"HUMS\".\"T_UNDERWRITING_DECISION\" as TPUDFI
	on TPUDFI.\"O_ID\"        = B.\"DECISION_ID_FK\"
    AND (TPUDFI.\"DISPLAYON\" = 'REC'
    OR TPUDFI.\"DISPLAYON\"   = 'Other'
    OR TPUDFI.\"DISPLAYON\"   = 'None')
    AND TPUDFI.\"O_ID\" NOT  IN(26,28)

left join \"HUMS\".\"T_UNDERWRITING_DECISION\" as TMUDFI
	on TMUDFI.\"O_ID\"        = A.\"DECISION_ID_FK\"
    AND (TMUDFI.\"DISPLAYON\" = 'REC'
    OR TMUDFI.\"DISPLAYON\"   = 'Other'
    OR TMUDFI.\"DISPLAYON\"   = 'None')
    AND TMUDFI.\"O_ID\" NOT  IN(26,28)

left join \"HUMS\".\"T_UNDERWRITING_DECISION\" as TPUDINT
    on TPUDINT.\"O_ID\" = B.\"DECISION_ID_FK\"
    AND (TPUDINT.\"DISPLAYON\" = 'PPC'
    OR TPUDINT.\"DISPLAYON\"   = 'Summary'
    OR TPUDINT.\"O_ID\"   IN(26,28))

left join \"HUMS\".\"T_UNDERWRITING_DECISION\" as TMUDINT
	ON TMUDINT.\"O_ID\"        = A.\"DECISION_ID_FK\"
    AND (TMUDINT.\"DISPLAYON\" = 'PPC'
    OR TMUDINT.\"DISPLAYON\"   = 'Summary'
    OR TMUDINT.\"O_ID\"       IN(26,28)) 

left join cte_recommendation	C
    on C.\"MEMBER_ID_FK\"    = A.\"O_ID\"
    AND C.\"PROPOSER_ID_FK\" = B.\"O_ID\"
AND C.rwn=1

left join \"HUMS\".\"T_SYS_CODE\" DeclMem
	on A.\"DECLINE_REASON\" =DeclMem.\"SYS_CODE\" 
    AND  DeclMem.\"SYS_TYPE\"='DECLINE_REASON' 

left join \"HUMS\".\"T_SYS_CODE\" DeclApp
	on B.\"DECLINE_REASON\" =DeclApp.\"SYS_CODE\"
   AND  DeclApp.\"SYS_TYPE\"='DECLINE_REASON'
WHERE A.\"CREATE_DATE\">='2024-04-01 00:00:00'

	

*/ /*	limit 5 */
"""), ['mi_o_id', 'piv_mbr_no', 'first_name', 'middle_name', 'last_name', 'is_hypertension', 'is_diabetes', 'height', 'weight', 'membership_id', 'loading_factor', 'ccs_application_ref_number', 'pi_o_id', 'sales_code', 'sales_name', 'agent_code', 'agent_name', 'proposal_create_date', 'case_age', 'customer_id', 'application_id', 'application_number', 'business_type', 'application_form_id', 'decision_date', 'piv_amount', 'net_premium', 'application_level_status', 'member_level_status', 'app_level_final_decision', 'member_level_final_decision', 'app_level_final_decision2', 'member_level_final_decision2', 'private_comments', 'public_comments', 'mem_decline_reason', 'prop_decline_reason', 'member_dob', 'app_id_max_age'])
    df_row1 = talend_schema(df_row1, [('mi_o_id', 'BigDecimal'), ('piv_mbr_no', 'String'), ('first_name', 'String'), ('middle_name', 'String'), ('last_name', 'String'), ('is_hypertension', 'String'), ('is_diabetes', 'String'), ('height', 'String'), ('weight', 'String'), ('membership_id', 'String'), ('loading_factor', 'BigDecimal'), ('ccs_application_ref_number', 'String'), ('pi_o_id', 'BigDecimal'), ('sales_code', 'String'), ('sales_name', 'String'), ('agent_code', 'String'), ('agent_name', 'String'), ('proposal_create_date', 'Date'), ('case_age', 'Date'), ('customer_id', 'String'), ('application_id', 'String'), ('application_number', 'String'), ('business_type', 'String'), ('application_form_id', 'String'), ('decision_date', 'String'), ('piv_amount', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('application_level_status', 'String'), ('member_level_status', 'String'), ('app_level_final_decision', 'String'), ('member_level_final_decision', 'String'), ('app_level_final_decision2', 'String'), ('member_level_final_decision2', 'String'), ('private_comments', 'String'), ('public_comments', 'String'), ('mem_decline_reason', 'String'), ('prop_decline_reason', 'String'), ('member_dob', 'Date'), ('app_id_max_age', 'Integer')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    F.col("row1.mi_o_id").alias('mi_o_id'),
    F.col("row1.piv_mbr_no").alias('piv_mbr_no'),
    F.col("row1.first_name").alias('first_name'),
    F.col("row1.middle_name").alias('middle_name'),
    F.col("row1.last_name").alias('last_name'),
    F.col("row1.is_hypertension").alias('is_hypertension'),
    F.col("row1.is_diabetes").alias('is_diabetes'),
    F.col("row1.height").alias('height'),
    F.col("row1.weight").alias('weight'),
    F.col("row1.membership_id").alias('membership_id'),
    F.col("row1.loading_factor").alias('loading_factor'),
    F.col("row1.ccs_application_ref_number").alias('ccs_application_ref_number'),
    F.col("row1.pi_o_id").alias('pi_o_id'),
    F.col("row1.sales_code").alias('sales_code'),
    F.col("row1.sales_name").alias('sales_name'),
    F.col("row1.agent_code").alias('agent_code'),
    F.col("row1.agent_name").alias('agent_name'),
    F.col("row1.proposal_create_date").alias('proposal_create_date'),
    F.col("row1.case_age").alias('case_age'),
    F.col("row1.customer_id").alias('customer_id'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.business_type").alias('business_type'),
    F.col("row1.application_form_id").alias('application_form_id'),
    F.col("row1.decision_date").alias('decision_date'),
    F.col("row1.piv_amount").alias('piv_amount'),
    F.col("row1.net_premium").alias('net_premium'),
    F.col("row1.application_level_status").alias('application_level_status'),
    F.col("row1.member_level_status").alias('member_level_status'),
    F.col("row1.app_level_final_decision").alias('app_level_final_decision'),
    F.col("row1.member_level_final_decision").alias('member_level_final_decision'),
    F.col("row1.app_level_final_decision2").alias('app_level_final_decision2'),
    F.col("row1.member_level_final_decision2").alias('member_level_final_decision2'),
    F.col("row1.private_comments").alias('private_comments'),
    F.col("row1.public_comments").alias('public_comments'),
    F.col("row1.mem_decline_reason").alias('mem_decline_reason'),
    F.col("row1.prop_decline_reason").alias('prop_decline_reason'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.member_dob").alias('member_dob'),
    F.col("row1.app_id_max_age").alias('app_id_max_age')
)
    # --- tPostgresqlOutput tDBOutput_1 (underwriting)
    _t = f"nivabupa_{env}_operations_catalog.nivabupa_operations_curated.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("mi_o_id").alias("mi_o_id"), F.col("piv_mbr_no").alias("piv_mbr_no"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("is_hypertension").alias("is_hypertension"), F.col("is_diabetes").alias("is_diabetes"), F.col("height").alias("height"), F.col("weight").alias("weight"), F.col("membership_id").alias("membership_id"), F.col("loading_factor").alias("loading_factor"), F.col("ccs_application_ref_number").alias("ccs_application_ref_number"), F.col("pi_o_id").alias("pi_o_id"), F.col("sales_code").alias("sales_code"), F.col("sales_name").alias("sales_name"), F.col("agent_code").alias("agent_code"), F.col("agent_name").alias("agent_name"), F.col("proposal_create_date").alias("proposal_create_date"), F.col("case_age").alias("case_age"), F.col("customer_id").alias("customer_id"), F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("business_type").alias("business_type"), F.col("application_form_id").alias("application_form_id"), F.col("decision_date").alias("decision_date"), F.col("piv_amount").alias("piv_amount"), F.col("net_premium").alias("net_premium"), F.col("application_level_status").alias("application_level_status"), F.col("member_level_status").alias("member_level_status"), F.col("app_level_final_decision").alias("app_level_final_decision"), F.col("member_level_final_decision").alias("member_level_final_decision"), F.col("app_level_final_decision2").alias("app_level_final_decision2"), F.col("member_level_final_decision2").alias("member_level_final_decision2"), F.col("private_comments").alias("private_comments"), F.col("public_comments").alias("public_comments"), F.col("mem_decline_reason").alias("mem_decline_reason"), F.col("prop_decline_reason").alias("prop_decline_reason"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("member_dob").alias("member_dob"), F.col("app_id_max_age").alias("app_id_max_age")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_8 -> tDBInput_3
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (T_MEMBER_INFO)
    df_row2 = by_position(read_sql(f"""
WITH cte_recommendation AS (
  SELECT
    `MEMBER_ID_FK`,
    `PROPOSER_ID_FK`,
    `COMMENTS`,
    `PPCUWDECISION`,
    ROW_NUMBER() OVER (PARTITION BY `MEMBER_ID_FK`, `PROPOSER_ID_FK` ORDER BY `O_ID` ASC NULLS LAST) AS rwn
  FROM `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_RECOMMENDATION
)
SELECT
  A.`O_ID` AS mi_o_id,
  `MBR_ID_CARD_NO` AS piv_mbr_no,
  `MBR_FIRST_NAME` AS first_name,
  `MBR_MIDDLE_NAME` AS middle_name,
  `MBR_LAST_NAME` AS last_name,
  `MBR_IS_HYPERTENSION` AS is_hypertension,
  `MBR_IS_DIABETES` AS is_diabetes,
  `MER_HEIGHT` AS height,
  `MER_WEIGHT` AS weight,
  `MBR_MBRSHP_NO` AS membership_id,
  `MBR_LOADING_FACTOR` AS loading_factor,
  `CCS_APPLICATION_REF_NUMBER` AS ccs_application_ref_number,
  B.`O_ID` AS pi_o_id,
  `CONT_SALES_CODE` AS sales_code,
  `CONT_SALES_NAME` AS sales_name,
  REGEXP_REPLACE(`CONT_AGT_BRK_CODE`, '^~', '') AS agent_code,
  REGEXP_REPLACE(`CONT_AGT_BRK_NAME`, '^~', '') AS agent_name, /* REPLACE(\"CONT_AGT_BRK_CODE\",'~',NULL)	as	agent_code	, */
  B.`CREATE_DATE` AS proposal_create_date,
  B.`CASE_AGE` AS case_age,
  REGEXP_REPLACE(`CUST_PIVOTAL_ID`, '^~', '') AS customer_id, /* REPLACE(REPLACE(\"CUST_PIVOTAL_ID\",'~',NULL),',',' ')	*/
  REGEXP_REPLACE(`CUST_PIVOTAL_APP_ID`, '^~', '') AS application_id,
  REGEXP_REPLACE(`CUST_APP_NO`, '^~', '') AS application_number,
  CASE WHEN `CUST_RENEW_FLAG` = '~Y' THEN 'Renewal' ELSE 'New Business' END AS business_type,
  `WDMS_WORK_ITEM_ID` AS application_form_id,
  CASE
    WHEN LOCATE(' ', `PIV_UW_DECISION_DATE`) > 2
    THEN SUBSTRING(`PIV_UW_DECISION_DATE`, 2, LOCATE(' ', `PIV_UW_DECISION_DATE`) - 2)
    ELSE NULL
  END AS decision_date,
  CAST(TRIM(LEADING '~' FROM `PIV_AMOUNT`) AS DECIMAL) * 1 AS piv_amount,
  CAST(TRIM(LEADING '~' FROM `PIV_AMOUNT`) AS DECIMAL) * 1 / 1.18 AS net_premium,
  REPLACE(PStatus.`STATUS_NAME`, ',', ' ') AS application_level_status,
  REPLACE(MStatus.`STATUS_NAME`, ',', ' ') AS member_level_status,
  REPLACE(TPUDFI.`DECISION`, ',', ' ') AS app_level_final_decision,
  REPLACE(TMUDFI.`DECISION`, ',', ' ') AS member_level_final_decision,
  REPLACE(TPUDINT.`DECISION`, ',', ' ') AS app_level_final_decision2,
  REPLACE(TMUDINT.`DECISION`, ',', ' ') AS member_level_final_decision2,
  TRIM(
    SUBSTRING(
      REPLACE(
        REPLACE(REPLACE(REPLACE(`PPCUWDECISION`, CHR(  13), ''), CHR(  10), ' '), ',', ' '),
        '\"\"\"\"\"\"\"\"',
        ''
      ),
      1,
      1000
    )
  ) AS private_comments,
  TRIM(
    SUBSTRING(
      REPLACE(
        REPLACE(REPLACE(REPLACE(`COMMENTS`, CHR(  13), ''), CHR(  10), ' '), ',', ' '),
        '\"\"\"\"',
        ''
      ),
      1,
      1000
    )
  ) AS public_comments,
  DeclMem.`DESCRIPTION` AS mem_decline_reason,
  DeclApp.`DESCRIPTION` AS prop_decline_reason,
  CAST(REGEXP_REPLACE(`MBR_DOB`, '^~', '') AS DATE) AS member_dob,
  CAST(ROW_NUMBER() OVER (
    PARTITION BY `PROPOSAL_INFO_FK`
    ORDER BY CAST(REGEXP_REPLACE(`MBR_DOB`, '^~', '') AS DATE) ASC NULLS LAST
  ) AS INT) AS app_id_max_age
FROM `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_MEMBER_INFO AS A
INNER JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_PROPOSAL_INFO AS B
  ON A.`PROPOSAL_INFO_FK` = B.`O_ID`
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_STATUS AS PStatus
  ON B.`PIV_UW_STATUS_FK` = PStatus.`STATUS_ID`
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_STATUS AS MStatus
  ON A.`PIV_UW_STATUS_FK` = MStatus.`STATUS_ID`
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_UNDERWRITING_DECISION AS TPUDFI
  ON TPUDFI.`O_ID` = B.`DECISION_ID_FK`
  AND (
    TPUDFI.`DISPLAYON` = 'REC'
    OR TPUDFI.`DISPLAYON` = 'Other'
    OR TPUDFI.`DISPLAYON` = 'None'
  )
  AND NOT TPUDFI.`O_ID` IN (26, 28)
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_UNDERWRITING_DECISION AS TMUDFI
  ON TMUDFI.`O_ID` = A.`DECISION_ID_FK`
  AND (
    TMUDFI.`DISPLAYON` = 'REC'
    OR TMUDFI.`DISPLAYON` = 'Other'
    OR TMUDFI.`DISPLAYON` = 'None'
  )
  AND NOT TMUDFI.`O_ID` IN (26, 28)
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_UNDERWRITING_DECISION AS TPUDINT
  ON TPUDINT.`O_ID` = B.`DECISION_ID_FK`
  AND (
    TPUDINT.`DISPLAYON` = 'PPC'
    OR TPUDINT.`DISPLAYON` = 'Summary'
    OR TPUDINT.`O_ID` IN (26, 28)
  )
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_UNDERWRITING_DECISION AS TMUDINT
  ON TMUDINT.`O_ID` = A.`DECISION_ID_FK`
  AND (
    TMUDINT.`DISPLAYON` = 'PPC'
    OR TMUDINT.`DISPLAYON` = 'Summary'
    OR TMUDINT.`O_ID` IN (26, 28)
  )
LEFT JOIN cte_recommendation AS C
  ON C.`MEMBER_ID_FK` = A.`O_ID` AND C.`PROPOSER_ID_FK` = B.`O_ID` AND C.rwn = 1
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_SYS_CODE AS DeclMem
  ON A.`DECLINE_REASON` = DeclMem.`SYS_CODE` AND DeclMem.`SYS_TYPE` = 'DECLINE_REASON'
LEFT JOIN `nivabupa_{env}_hums_catalog`.nivabupa_hums_raw.T_SYS_CODE AS DeclApp
  ON B.`DECLINE_REASON` = DeclApp.`SYS_CODE` AND DeclApp.`SYS_TYPE` = 'DECLINE_REASON'
/* WHERE A.\"CREATE_DATE\">='2024-04-01 00:00:00' */
WHERE
  (
    A.`CREATE_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR A.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['mi_o_id', 'piv_mbr_no', 'first_name', 'middle_name', 'last_name', 'is_hypertension', 'is_diabetes', 'height', 'weight', 'membership_id', 'loading_factor', 'ccs_application_ref_number', 'pi_o_id', 'sales_code', 'sales_name', 'agent_code', 'agent_name', 'proposal_create_date', 'case_age', 'customer_id', 'application_id', 'application_number', 'business_type', 'application_form_id', 'decision_date', 'piv_amount', 'net_premium', 'application_level_status', 'member_level_status', 'app_level_final_decision', 'member_level_final_decision', 'app_level_final_decision2', 'member_level_final_decision2', 'private_comments', 'public_comments', 'mem_decline_reason', 'prop_decline_reason', 'member_dob', 'app_id_max_age'])
    df_row2 = talend_schema(df_row2, [('mi_o_id', 'BigDecimal'), ('piv_mbr_no', 'String'), ('first_name', 'String'), ('middle_name', 'String'), ('last_name', 'String'), ('is_hypertension', 'String'), ('is_diabetes', 'String'), ('height', 'String'), ('weight', 'String'), ('membership_id', 'String'), ('loading_factor', 'BigDecimal'), ('ccs_application_ref_number', 'String'), ('pi_o_id', 'BigDecimal'), ('sales_code', 'String'), ('sales_name', 'String'), ('agent_code', 'String'), ('agent_name', 'String'), ('proposal_create_date', 'Date'), ('case_age', 'Date'), ('customer_id', 'String'), ('application_id', 'String'), ('application_number', 'String'), ('business_type', 'String'), ('application_form_id', 'String'), ('decision_date', 'String'), ('piv_amount', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('application_level_status', 'String'), ('member_level_status', 'String'), ('app_level_final_decision', 'String'), ('member_level_final_decision', 'String'), ('app_level_final_decision2', 'String'), ('member_level_final_decision2', 'String'), ('private_comments', 'String'), ('public_comments', 'String'), ('mem_decline_reason', 'String'), ('prop_decline_reason', 'String'), ('member_dob', 'Date'), ('app_id_max_age', 'Integer')])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_copyOfout1_0 = _m.select(
    F.col("row2.mi_o_id").alias('mi_o_id'),
    F.col("row2.piv_mbr_no").alias('piv_mbr_no'),
    F.col("row2.first_name").alias('first_name'),
    F.col("row2.middle_name").alias('middle_name'),
    F.col("row2.last_name").alias('last_name'),
    F.col("row2.is_hypertension").alias('is_hypertension'),
    F.col("row2.is_diabetes").alias('is_diabetes'),
    F.col("row2.height").alias('height'),
    F.col("row2.weight").alias('weight'),
    F.col("row2.membership_id").alias('membership_id'),
    F.col("row2.loading_factor").alias('loading_factor'),
    F.col("row2.ccs_application_ref_number").alias('ccs_application_ref_number'),
    F.col("row2.pi_o_id").alias('pi_o_id'),
    F.col("row2.sales_code").alias('sales_code'),
    F.col("row2.sales_name").alias('sales_name'),
    F.col("row2.agent_code").alias('agent_code'),
    F.col("row2.agent_name").alias('agent_name'),
    F.col("row2.proposal_create_date").alias('proposal_create_date'),
    F.col("row2.case_age").alias('case_age'),
    F.col("row2.customer_id").alias('customer_id'),
    F.col("row2.application_id").alias('application_id'),
    F.col("row2.application_number").alias('application_number'),
    F.col("row2.business_type").alias('business_type'),
    F.col("row2.application_form_id").alias('application_form_id'),
    F.col("row2.decision_date").alias('decision_date'),
    F.col("row2.piv_amount").alias('piv_amount'),
    F.col("row2.net_premium").alias('net_premium'),
    F.col("row2.application_level_status").alias('application_level_status'),
    F.col("row2.member_level_status").alias('member_level_status'),
    F.col("row2.app_level_final_decision").alias('app_level_final_decision'),
    F.col("row2.member_level_final_decision").alias('member_level_final_decision'),
    F.col("row2.app_level_final_decision2").alias('app_level_final_decision2'),
    F.col("row2.member_level_final_decision2").alias('member_level_final_decision2'),
    F.col("row2.private_comments").alias('private_comments'),
    F.col("row2.public_comments").alias('public_comments'),
    F.col("row2.mem_decline_reason").alias('mem_decline_reason'),
    F.col("row2.prop_decline_reason").alias('prop_decline_reason'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row2.member_dob").alias('member_dob'),
    F.col("row2.app_id_max_age").alias('app_id_max_age')
)
    # --- tPostgresqlOutput tDBOutput_3 (underwriting)
    _t = f"nivabupa_{env}_operations_catalog.nivabupa_operations_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1_0.select(F.col("mi_o_id").alias("mi_o_id"), F.col("piv_mbr_no").alias("piv_mbr_no"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("is_hypertension").alias("is_hypertension"), F.col("is_diabetes").alias("is_diabetes"), F.col("height").alias("height"), F.col("weight").alias("weight"), F.col("membership_id").alias("membership_id"), F.col("loading_factor").alias("loading_factor"), F.col("ccs_application_ref_number").alias("ccs_application_ref_number"), F.col("pi_o_id").alias("pi_o_id"), F.col("sales_code").alias("sales_code"), F.col("sales_name").alias("sales_name"), F.col("agent_code").alias("agent_code"), F.col("agent_name").alias("agent_name"), F.col("proposal_create_date").alias("proposal_create_date"), F.col("case_age").alias("case_age"), F.col("customer_id").alias("customer_id"), F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("business_type").alias("business_type"), F.col("application_form_id").alias("application_form_id"), F.col("decision_date").alias("decision_date"), F.col("piv_amount").alias("piv_amount"), F.col("net_premium").alias("net_premium"), F.col("application_level_status").alias("application_level_status"), F.col("member_level_status").alias("member_level_status"), F.col("app_level_final_decision").alias("app_level_final_decision"), F.col("member_level_final_decision").alias("member_level_final_decision"), F.col("app_level_final_decision2").alias("app_level_final_decision2"), F.col("member_level_final_decision2").alias("member_level_final_decision2"), F.col("private_comments").alias("private_comments"), F.col("public_comments").alias("public_comments"), F.col("mem_decline_reason").alias("mem_decline_reason"), F.col("prop_decline_reason").alias("prop_decline_reason"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("member_dob").alias("member_dob"), F.col("app_id_max_age").alias("app_id_max_age")), _t, 'INSERT_OR_UPDATE', keys=['mi_o_id', 'pi_o_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v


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
