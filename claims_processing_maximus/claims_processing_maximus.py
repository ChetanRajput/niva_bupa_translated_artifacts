# Databricks notebook source
# Translated from Talend job claims_processing_maximus 2.12 (claims_processing_maximus/process/claims_processing_maximus_2.12.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'claims_processing_maximus'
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
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'config_file_path': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'incremental_end_datetime': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '01-01-1900 00:00',
 'source_system': 'MAXIMUS',
 'source_table_name': 'CL_CLM_HIST_VOU',
 'table_name': None,
 'target_table_name': 'claims_processing',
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
 'source_system2': 'PHOENIX',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': 'PHOENIX',
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_claims',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'config_file_path': '"/home/nivanewbi/context_claimsprocessing.csv"',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'incremental_end_datetime': None,
 'hist_table_name': 'claims_processing_hist'}  # non-secret values from the Talend context file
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
    if (not context.incrementalload):  # RunIf tJava_2 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_2 -> tJava_8
        sj_tJava_8()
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

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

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
) AS ab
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

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_1 -> tDBRow_1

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
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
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
    sj_tJava_9()  # SUBJOB_OK tJava_5 -> tJava_9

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
    globalMap['record_count_updated'] = 0

def sj_tSetGlobalVar_3():
    """Talend subjob starting at tSetGlobalVar_3."""
    globalMap["__current_component"] = 'tSetGlobalVar_3'
    # --- tSetGlobalVar tSetGlobalVar_3
    globalMap['recordCount'] = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_3_NB_LINE_UPDATED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_7 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_8 -> tDBInput_3
    sj_tSetGlobalVar_3()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_3

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4
    sj_tJava_1()  # SUBJOB_OK tJava_9 -> tJava_1

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (stg_tb_fl)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`replicationdatetime`) AS last_load_date
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name}`
WHERE
  `source_application` = 'MAXIMUS'
"""), ['last_load_date'])
    df_row7 = talend_schema(df_row7, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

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
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_INSERTED'] = int('0')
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
    sj_tDBInput_5()  # SUBJOB_OK tDBConnection_4 -> tDBInput_5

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
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_2()  # COMPONENT_OK tJava_11 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_12 (online_claim_id)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row21 = by_position(read_sql(f"""
SELECT
  `M_CLAIM_ID` AS claim_id,
  MAX(`W_CLM_WEBSITE_UNIQUE_ID`) AS online_claim_id,
  b.`WDMS_WORKITEM_ID` AS workitem_id
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_CLM_EXT_TABLE AS a
JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_WDMS_WORKITEM_MAPPING AS b
  ON a.`W_CLM_WINAME` = b.`WDMS_WORKITEM_ID`
WHERE
  LENGTH(COALESCE(`W_CLM_WEBSITE_UNIQUE_ID`, '')) > 1
  AND `W_CLM_WEBSITE_UNIQUE_ID` NOT LIKE (
    'WEBCLAIM_%'
  )
  AND `W_CLM_SOURCE` IN ('Website', 'Mobile')
GROUP BY
  `M_CLAIM_ID`,
  b.`WDMS_WORKITEM_ID`
"""), ['claim_id', 'online_claim_id', 'workitem_id'])
    df_row21 = talend_schema(df_row21, [('claim_id', 'String'), ('online_claim_id', 'String'), ('workitem_id', 'String')])
    # --- tPostgresqlInput tDBInput_2 (claim_processing_input)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row12 = by_position(read_sql(f"""
SELECT
  ch.`VOU_NO` AS Claim_ID,
  ch.`DIAG_NOTE` AS Primary_Disease_Condition,
  ch.`DIAG_CODE` AS Primary_Disease_Condition_Code_ICD,
  ch.`PCSCODE1` AS Primary_Procedure_code,
  ch.`DIAG_CODE2` AS Secondary_Disease_Condition_Code_ICD,
  ch.`DIAG_CODE3` AS Tertiary_Disease_Condition_Code_ICD,
  ch.`NON_DISC` AS Non_Disc_Flag,
  ch.`UPD_DATE` AS `LAST_AMEND_DATE`,
  ch.`UPD_USER` AS `Claim_Decision_User`,
  ch.`RCV_DATE` AS `Claim_Reported_Date`,
  ct.`CHEQUE_DISPATCH_DATE` AS `Cheque_dispatch_date`,
  ct.`CHEQUE_HANDOVER_DATE` AS `Cheque Handover Date`,
  ct.`DOC_RECEPT_DATE` AS `Doc_Received_Date`,
  ct.`CLAIM_PUTUP_DATE` AS `debit_note_number`,
  ct.`FINAL_RESPONSE_DATE` AS `debit_note_submission`,
  ct.`PAYMENT_AFTERREOPEN_DATE` AS `payment_after_reopen_date`,
  ct.`APP_AMT_AFTERREOPEN` AS `approved_amount_after_reopen`,
  ct.`REOPENING_DATE` AS `Reopen_Date`,
  ct.`DECISION_AFTERREOPEN_DATE` AS `Decision_Date_after_reopen`,
  ct.`PAID_AMT_AFTERREOPEN` AS `paid_amount_after_reopening`,
  ct.`ACK_SENT_DATE` AS `Acknowledge_date`,
  ct.`CLAIM_INTIMATION_DATE` AS `claim_intimation_date`,
  ct.`CLAIMED_AMOUNT` AS `Claimed_Amount`,
  ct.`COMP_DOC_RECEPT_DATE` AS `comp_doc_received_date`,
  ct.`CLAIM_PUTUP_DATE` AS `claim_putup_date`,
  ct.`FINAL_RESPONSE_DATE` AS `debit_date`,
  fi.`INTIMATION_DATE` AS `investigation_start_date`,
  fi.`REPORT_SHARING_DATE` AS `investigation_end_date`,
  am.`AGENCY_NAME` AS `investigator_name`,
  ac.`ACK1` AS `Missing_Info_request_date`,
  ch.`REPLICATIONDATETIME` AS `replicationdatetime`,
  ch.`MAIN_CLAIM_NO` AS `main_claim_number`,
  ch.`APPROVER` AS `claim_approver`,
  ac.`REM1` AS `missing_info_1st_rem_date`,
  ac.`REM2` AS `missing_info_2nd_rem_date`,
  ac.`REM3` AS `missing_info_3rd_rem_date`,
  CASE WHEN (
    tw.`AV_SI`
  ) IS NULL THEN twt.`AV_SI` ELSE tw.`AV_SI` END AS `av_si`,
  bc.`INVOICE_AMOUNT` AS `beacon_invoice_amount`,
  bc.`VENDOR_CODE` AS `beacon_vendor_code`,
  CASE
    WHEN ch.`PROC_CODE` IS NULL OR LENGTH(TRIM(ch.`PROC_CODE`)) = 0
    THEN 'Medical'
    ELSE 'Surgical'
  END AS Procedure_Type,
  fi.`FRAUD_STATUS` AS fraud_status,
  ch.`PREPOST_IND` AS pre_post_indicator,
  ct.`REOPEN_STATUS` AS reopen_status,
  CLMREPSTAT.`EDESC` AS reopen_status_desc,
  APRDT.upd_date AS claim_approval_date,
  ch.`USE_CORP_FLOATER` AS corporate_floater_flag,
  ct.`PAST_MED_HIST` AS past_medical_history,
  ch.`FIRST_DIAG_DATE` AS first_diagnosis_date,
  ch.`PROC_CODE` AS procedure_code,
  ch.`PROC_CODE2` AS procedure_code2,
  ch.`TD_NAME` AS treatment_doctor_name,
  ch.`ACTUAL_ROOM_TYPE` AS actual_room_type,
  ch.`PCSCODE1` AS pcscode1,
  ch.`PCSCODE2` AS pcscode2
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_HIST_VOU AS ch
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLAIM_TRACKER AS ct
  ON CAST(ch.`VOU_NO` AS INT) = CAST(ct.`VOU_NO` AS INT)
LEFT JOIN (
  SELECT
    MIN(`INTIMATION_DATE`) AS `INTIMATION_DATE`,
    MAX(`REPORT_SHARING_DATE`) AS `REPORT_SHARING_DATE`,
    MAX(`FRAUD_STATUS`) AS `FRAUD_STATUS`,
    MAX(`ASSIGN_TO`) AS `ASSIGN_TO`,
    `VOU_NO`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.FI_FRA_IND_DETAIL
  GROUP BY
    `VOU_NO`
) AS fi
  ON CAST(ch.`VOU_NO` AS STRING) = CAST(fi.`VOU_NO` AS STRING)
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.FI_AGENCY_MASTER AS am
  ON TRIM(CAST(fi.`ASSIGN_TO` AS STRING)) = TRIM(CAST(am.`AGENCY_ID` AS STRING))
LEFT JOIN (
  SELECT
    MAX(`REM1`) AS `REM1`,
    MAX(`REM2`) AS `REM2`,
    MAX(`REM3`) AS `REM3`,
    MAX(`ACK1`) AS `ACK1`,
    `VOU_NO`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_MISSING
  GROUP BY
    `VOU_NO`
) AS ac
  ON CAST(ch.`VOU_NO` AS STRING) = CAST(ac.`VOU_NO` AS STRING)
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_TRACKER_WRK_NEW AS tw
  ON CAST(ch.`VOU_NO` AS INT) = CAST(tw.`VOU_NO` AS INT)
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_TRACKER_WRK_TOTAL AS twt
  ON CAST(ch.`VOU_NO` AS INT) = CAST(twt.`VOU_NO` AS INT)
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.XXNB_MAXIMUS_CLAIM_LOG_MV AS bc
  ON CAST(ch.`VOU_NO` AS STRING) = CAST(bc.`CLAIM_NUM` AS STRING)
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS CLMREPSTAT
  ON CLMREPSTAT.`SYS_TYPE` = 'CLAIM_REOPEN_STATUS'
  AND TRIM(CLMREPSTAT.`SYS_CODE`) = TRIM(ct.`REOPEN_STATUS`)
LEFT JOIN (
  SELECT
    MAX(`PROCESS_DATE`) AS upd_date,
    `VOU_NO` /* MAX(\"UPD_DATE\") as upd_date, */
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_HIST_LINE
  WHERE
    `STATUS` /* \"ACTION\" IN ('I', 'U') */ /* header_operation in ('INSERT','UPDATE')	  AND */ = 'AC'
  GROUP BY
    `VOU_NO`
) AS APRDT
  ON TRIM(APRDT.`VOU_NO`) = ch.`VOU_NO`
"""), ['Claim_ID', 'Primary_Disease_Condition', 'Primary_Disease_Condition_Code_ICD', 'Primary_Procedure_code', 'Secondary_Disease_Condition_Code_ICD', 'Tertiary_Disease_Condition_Code_ICD', 'Non_Disc_Flag', 'LAST_AMEND_DATE', 'Claim_Decision_User', 'Claim_Reported_Date', 'Cheque_dispatch_date', 'Cheque_Handover_Date', 'Doc_Received_Date', 'debit_note_number', 'debit_note_submission', 'payment_after_reopen_date', 'approved_amount_after_reopen', 'Reopen_Date', 'Decision_Date_after_repoen', 'paid_amount_after_reopening', 'Acknowledge_date', 'claim_intimation_date', 'Claimed_Amount', 'comp_doc_received_date', 'claim_putup_date', 'debit_date', 'investigation_start_date', 'investigation_end_date', 'investigator_name', 'Missing_Info_request_date', 'replicationdatetime', 'main_claim_number', 'claim_approver', 'missing_info_1st_rem_date', 'missing_info_2nd_rem_date', 'missing_info_3rd_rem_date', 'av_si', 'beacon_invoice_amount', 'beacon_vendor_code', 'PROC_CODE', 'fraud_status', 'pre_post_indicator', 'reopen_status', 'reopen_status_desc', 'claim_approval_date', 'corporate_floater_flag', 'past_medical_history', 'first_diagnosis_date', 'procedure_code', 'procedure_code2', 'treatment_doctor_name', 'actual_room_type', 'pcscode1', 'pcscode2'])
    df_row12 = talend_schema(df_row12, [('Claim_ID', 'String'), ('Primary_Disease_Condition', 'String'), ('Primary_Disease_Condition_Code_ICD', 'String'), ('Primary_Procedure_code', 'String'), ('Secondary_Disease_Condition_Code_ICD', 'String'), ('Tertiary_Disease_Condition_Code_ICD', 'String'), ('Non_Disc_Flag', 'String'), ('LAST_AMEND_DATE', 'Date'), ('Claim_Decision_User', 'String'), ('Claim_Reported_Date', 'Date'), ('Cheque_dispatch_date', 'Date'), ('Cheque_Handover_Date', 'Date'), ('Doc_Received_Date', 'Date'), ('debit_note_number', 'BigDecimal'), ('debit_note_submission', 'Date'), ('payment_after_reopen_date', 'Date'), ('approved_amount_after_reopen', 'BigDecimal'), ('Reopen_Date', 'Date'), ('Decision_Date_after_repoen', 'String'), ('paid_amount_after_reopening', 'BigDecimal'), ('Acknowledge_date', 'Date'), ('claim_intimation_date', 'Date'), ('Claimed_Amount', 'BigDecimal'), ('comp_doc_received_date', 'Date'), ('claim_putup_date', 'Date'), ('debit_date', 'Date'), ('investigation_start_date', 'Date'), ('investigation_end_date', 'Date'), ('investigator_name', 'String'), ('Missing_Info_request_date', 'Date'), ('replicationdatetime', 'Date'), ('main_claim_number', 'String'), ('claim_approver', 'String'), ('missing_info_1st_rem_date', 'Date'), ('missing_info_2nd_rem_date', 'Date'), ('missing_info_3rd_rem_date', 'Date'), ('av_si', 'BigDecimal'), ('beacon_invoice_amount', 'BigDecimal'), ('beacon_vendor_code', 'String'), ('PROC_CODE', 'String'), ('fraud_status', 'String'), ('pre_post_indicator', 'String'), ('reopen_status', 'String'), ('reopen_status_desc', 'String'), ('claim_approval_date', 'Date'), ('corporate_floater_flag', 'String'), ('past_medical_history', 'String'), ('first_diagnosis_date', 'Date'), ('procedure_code', 'String'), ('procedure_code2', 'String'), ('treatment_doctor_name', 'String'), ('actual_room_type', 'String'), ('pcscode1', 'String'), ('pcscode2', 'String')])
    # --- tPostgresqlInput tDBInput_6
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row15 = by_position(read_sql(f"""
SELECT
  `DB_DISABILITY`.`DIS_CODE`,
  MAX(`DB_DISABILITY`.`EDESC`) AS `EDESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
GROUP BY
  `DIS_CODE`
"""), ['DIS_CODE', 'EDESC'])
    df_row15 = talend_schema(df_row15, [('DIS_CODE', 'String'), ('EDESC', 'String')])
    # --- tPostgresqlInput tDBInput_8
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row17 = by_position(read_sql(f"""
SELECT
  `DB_DISABILITY`.`DIS_CODE`,
  MAX(`DB_DISABILITY`.`EDESC`) AS `EDESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
GROUP BY
  `DIS_CODE`
"""), ['DIS_CODE', 'EDESC'])
    df_row17 = talend_schema(df_row17, [('DIS_CODE', 'String'), ('EDESC', 'String')])
    # --- tPostgresqlInput tDBInput_9
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row18 = by_position(read_sql(f"""
SELECT
  `DB_DISABILITY`.`DIS_CODE`,
  MAX(`DB_DISABILITY`.`EDESC`) AS `EDESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
GROUP BY
  `DIS_CODE`
"""), ['DIS_CODE', 'EDESC'])
    df_row18 = talend_schema(df_row18, [('DIS_CODE', 'String'), ('EDESC', 'String')])
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_row12, ['Claim_ID'], case_sensitive=False)
    df_row1 = _uniq
    df_row8 = _dups
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['DIS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.Primary_Disease_Condition_Code_ICD")).eqNullSafe(F.col("row15.DIS_CODE")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['DIS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.procedure_code")).eqNullSafe(F.col("row17.DIS_CODE")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['DIS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.procedure_code2")).eqNullSafe(F.col("row18.DIS_CODE")), 'left')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['claim_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.Claim_ID")).eqNullSafe(F.col("row21.claim_id")), 'left')
    df_out1 = _m.select(
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(context.source_system).alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('create_datetime_src'),
    getCurrentDate().alias('upd_datetime_src'),
    F.col("row1.Claim_ID").alias('Claim_ID'),
    F.col("row1.Primary_Disease_Condition").alias('Primary_Disease_Condition'),
    F.col("row1.Primary_Disease_Condition_Code_ICD").alias('Primary_Disease_Condition_Code_ICD'),
    F.col("row1.Primary_Procedure_code").alias('Primary_Procedure_code'),
    F.col("row1.Secondary_Disease_Condition_Code_ICD").alias('Secondary_Disease_Condition_Code_ICD'),
    F.col("row1.Tertiary_Disease_Condition_Code_ICD").alias('Tertiary_Disease_Condition_Code_ICD'),
    F.col("row1.Non_Disc_Flag").alias('Non_Disc_Flag'),
    F.col("row1.LAST_AMEND_DATE").alias('LAST_AMEND_DATE'),
    F.col("row1.Claim_Decision_User").alias('Claim_Decision_User'),
    F.col("row1.Claim_Reported_Date").alias('Claim_Reported_Date'),
    F.col("row1.Cheque_dispatch_date").alias('Cheque_dispatch_date'),
    F.col("row1.Cheque_Handover_Date").alias('Cheque_Handover_Date'),
    F.col("row1.Doc_Received_Date").alias('Doc_Received_Date'),
    F.col("row1.debit_note_number").alias('debit_note_number'),
    F.col("row1.debit_note_submission").alias('debit_note_submission'),
    F.col("row1.payment_after_reopen_date").alias('payment_after_reopen_date'),
    F.col("row1.approved_amount_after_reopen").alias('approved_amount_after_reopen'),
    F.col("row1.Reopen_Date").alias('Reopen_Date'),
    F.col("row1.Decision_Date_after_repoen").alias('Decision_Date_after_repoen'),
    F.col("row1.paid_amount_after_reopening").alias('paid_amount_after_reopening'),
    F.col("row1.Acknowledge_date").alias('Acknowledge_date'),
    F.col("row1.claim_intimation_date").alias('claim_intimation_date'),
    F.col("row1.Claimed_Amount").alias('Claimed_Amount'),
    F.col("row1.comp_doc_received_date").alias('comp_doc_received_date'),
    F.col("row1.claim_putup_date").alias('claim_putup_date'),
    F.col("row1.debit_date").alias('debit_date'),
    F.col("row1.investigation_start_date").alias('investigation_start_date'),
    F.col("row1.investigation_end_date").alias('investigation_end_date'),
    F.col("row1.investigator_name").alias('investigator_name'),
    F.col("row1.Missing_Info_request_date").alias('Missing_Info_request_date'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row1.main_claim_number").alias('main_claim_number'),
    F.col("row1.claim_approver").alias('claim_approver'),
    F.col("row1.missing_info_1st_rem_date").alias('missing_info_1st_rem_date'),
    F.col("row1.missing_info_2nd_rem_date").alias('missing_info_2nd_rem_date'),
    F.col("row1.missing_info_3rd_rem_date").alias('missing_info_3rd_rem_date'),
    F.col("row1.av_si").alias('av_si'),
    F.col("row1.beacon_invoice_amount").alias('beacon_invoice_amount'),
    F.col("row1.beacon_vendor_code").alias('beacon_vendor_code'),
    F.col("row1.PROC_CODE").alias('Treatment_Type'),
    F.col("row1.fraud_status").alias('fraud_status'),
    F.col("row1.pre_post_indicator").alias('pre_post_indicator'),
    F.col("row1.reopen_status").alias('reopen_status'),
    F.col("row1.reopen_status_desc").alias('reopen_status_desc'),
    F.col("row1.claim_approval_date").alias('claim_approval_date'),
    F.col("row15.EDESC").alias('icd_description'),
    F.col("row1.corporate_floater_flag").alias('corporate_floater_flag'),
    F.col("row1.past_medical_history").alias('past_medical_history'),
    F.col("row1.first_diagnosis_date").alias('first_diagnosis_date'),
    F.col("row1.procedure_code").alias('procedure_code'),
    F.col("row1.procedure_code2").alias('procedure_code2'),
    F.col("row17.EDESC").alias('procedure_description'),
    F.col("row18.EDESC").alias('procedure_description2'),
    F.col("row21.online_claim_id").alias('online_claim_id'),
    F.col("row21.workitem_id").alias('workitem_id'),
    F.col("row1.treatment_doctor_name").alias('treatment_doctor_name'),
    F.col("row1.actual_room_type").alias('actual_room_type'),
    F.col("row1.pcscode1").alias('pcscode1'),
    F.col("row1.pcscode2").alias('pcscode2')
)
    # --- tPostgresqlOutput tDBOutput_1 (claim_target)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("Claim_ID").alias("claim_id"), F.col("Primary_Disease_Condition").alias("primary_disease_condition"), F.col("Primary_Disease_Condition_Code_ICD").alias("primary_disease_condition_code_icd"), F.col("Primary_Procedure_code").alias("primary_procedure_code"), F.col("Secondary_Disease_Condition_Code_ICD").alias("secondary_disease_condition_code_icd"), F.col("Tertiary_Disease_Condition_Code_ICD").alias("tertiary_disease_condition_code_icd"), F.col("Non_Disc_Flag").alias("non_disc_flag"), F.col("LAST_AMEND_DATE").alias("last_amend_date"), F.col("Claim_Decision_User").alias("claim_decision_user"), F.col("Claim_Reported_Date").alias("claim_reported_date"), F.col("Cheque_dispatch_date").alias("cheque_dispatch_date"), F.col("Cheque_Handover_Date").alias("cheque_handover_date"), F.col("Doc_Received_Date").alias("doc_received_date"), F.col("debit_note_number").alias("debit_note_number"), F.col("debit_note_submission").alias("debit_note_submission"), F.col("payment_after_reopen_date").alias("payment_after_reopen_date"), F.col("approved_amount_after_reopen").alias("approved_amount_after_reopen"), F.col("Reopen_Date").alias("reopen_date"), F.col("Decision_Date_after_repoen").alias("decision_date_after_repoen"), F.col("paid_amount_after_reopening").alias("paid_amount_after_reopening"), F.col("Acknowledge_date").alias("acknowledge_date"), F.col("claim_intimation_date").alias("claim_intimation_date"), F.col("Claimed_Amount").alias("claimed_amount"), F.col("comp_doc_received_date").alias("comp_doc_received_date"), F.col("claim_putup_date").alias("claim_putup_date"), F.col("debit_date").alias("debit_date"), F.col("investigation_start_date").alias("investigation_start_date"), F.col("investigation_end_date").alias("investigation_end_date"), F.col("investigator_name").alias("investigator_name"), F.col("Missing_Info_request_date").alias("missing_info_request_date"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("main_claim_number").alias("main_claim_number"), F.col("claim_approver").alias("claim_approver"), F.col("missing_info_1st_rem_date").alias("missing_info_1st_rem_date"), F.col("missing_info_2nd_rem_date").alias("missing_info_2nd_rem_date"), F.col("missing_info_3rd_rem_date").alias("missing_info_3rd_rem_date"), F.col("av_si").alias("av_si"), F.col("beacon_invoice_amount").alias("beacon_invoice_amount"), F.col("beacon_vendor_code").alias("beacon_vendor_code"), F.col("Treatment_Type").alias("treatment_type"), F.col("fraud_status").alias("fraud_status"), F.col("pre_post_indicator").alias("pre_post_indicator"), F.col("reopen_status").alias("reopen_status"), F.col("reopen_status_desc").alias("reopen_status_desc"), F.col("claim_approval_date").alias("claim_approval_date"), F.col("icd_description").alias("icd_description"), F.col("corporate_floater_flag").alias("corporate_floater_flag"), F.col("past_medical_history").alias("past_medical_history"), F.col("first_diagnosis_date").alias("first_diagnosis_date"), F.col("procedure_code").alias("procedure_code"), F.col("procedure_code2").alias("procedure_code2"), F.col("procedure_description").alias("procedure_description"), F.col("procedure_description2").alias("procedure_description2"), F.col("online_claim_id").alias("online_claim_id"), F.col("workitem_id").alias("workitem_id"), F.col("treatment_doctor_name").alias("treatment_doctor_name"), F.col("actual_room_type").alias("actual_room_type"), F.col("pcscode1").alias("pcscode1"), F.col("pcscode2").alias("pcscode2")), _t, 'INSERT', keys=['source_application', 'claim_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    df_rej_uniq_full = _m.select(
    sequence_col('s1', (context.max_rejection_id + 1), 1).alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.lit('Claim_ID').alias('source_field'),
    concat_java(concat_java(F.lit('{"claim_id":"'), F.col("row8.Claim_ID")), F.lit('","is duplicate composit key"}')).alias('rejected_record'),
    F.lit('Duplicate key - claim_id').alias('rejection_reason'),
    F.lit('Claims_processing_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_9 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_rej_uniq_full.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_10
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row19 = by_position(read_sql(f"""
SELECT
  `DB_DISABILITY`.`DIS_CODE`,
  MAX(`DB_DISABILITY`.`EDESC`) AS `EDESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
GROUP BY
  `DIS_CODE`
"""), ['DIS_CODE', 'EDESC'])
    df_row19 = talend_schema(df_row19, [('DIS_CODE', 'String'), ('EDESC', 'String')])
    # --- tPostgresqlInput tDBInput_11
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row20 = by_position(read_sql(f"""
SELECT
  `DB_DISABILITY`.`DIS_CODE`,
  MAX(`DB_DISABILITY`.`EDESC`) AS `EDESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
GROUP BY
  `DIS_CODE`
"""), ['DIS_CODE', 'EDESC'])
    df_row20 = talend_schema(df_row20, [('DIS_CODE', 'String'), ('EDESC', 'String')])
    # --- tPostgresqlInput tDBInput_13 (online_claim_id)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row22 = by_position(read_sql(f"""
SELECT
  `M_CLAIM_ID` AS claim_id,
  MAX(`W_CLM_WEBSITE_UNIQUE_ID`) AS online_claim_id,
  b.`WDMS_WORKITEM_ID` AS workitem_id
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_CLM_EXT_TABLE AS a
JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_WDMS_WORKITEM_MAPPING AS b
  ON a.`W_CLM_WINAME` = b.`WDMS_WORKITEM_ID`
WHERE
  LENGTH(COALESCE(`W_CLM_WEBSITE_UNIQUE_ID`, '')) > 1
  AND `W_CLM_WEBSITE_UNIQUE_ID` NOT LIKE (
    'WEBCLAIM_%'
  )
  AND `W_CLM_SOURCE` IN ('Website', 'Mobile')
GROUP BY
  `M_CLAIM_ID`,
  b.`WDMS_WORKITEM_ID`
"""), ['claim_id', 'online_claim_id', 'workitem_id'])
    df_row22 = talend_schema(df_row22, [('claim_id', 'String'), ('online_claim_id', 'String'), ('workitem_id', 'String')])
    # --- tPostgresqlInput tDBInput_3 (claim_processing_input)
    df_row13 = by_position(read_sql(f"""
WITH FI_FRA_IND_DETAIL AS (
  SELECT
    MIN(`INTIMATION_DATE`) AS `INTIMATION_DATE`,
    MAX(`REPORT_SHARING_DATE`) AS `REPORT_SHARING_DATE`,
    MAX(`FRAUD_STATUS`) AS `FRAUD_STATUS`,
    MAX(`ASSIGN_TO`) AS `ASSIGN_TO`,
    MAX(`REPLICATIONDATETIME`) AS `REPLICATIONDATETIME`,
    `VOU_NO`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.FI_FRA_IND_DETAIL
  GROUP BY
    `VOU_NO`
), APRDT AS (
  SELECT
    MAX(`PROCESS_DATE`) AS upd_date,
    TRIM(`VOU_NO`) AS `VOU_NO` /* MAX(\"UPD_DATE\") as upd_date, */
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_HIST_LINE
  WHERE
    `STATUS` /* \"ACTION\" IN ('I', 'U') */ /* header_operation in ('INSERT','UPDATE')	  AND */ = 'AC'
  GROUP BY
    `VOU_NO`
)
SELECT
  ch.`VOU_NO` AS Claim_ID,
  ch.`DIAG_NOTE` AS Primary_Disease_Condition,
  ch.`DIAG_CODE` AS Primary_Disease_Condition_Code_ICD,
  ch.`PCSCODE1` AS Primary_Procedure_code,
  ch.`DIAG_CODE2` AS Secondary_Disease_Condition_Code_ICD,
  ch.`DIAG_CODE3` AS Tertiary_Disease_Condition_Code_ICD,
  ch.`NON_DISC` AS Non_Disc_Flag,
  ch.`UPD_DATE` AS `LAST_AMEND_DATE`,
  ch.`UPD_USER` AS `Claim_Decision_User`,
  ch.`RCV_DATE` AS `Claim_Reported_Date`,
  ct.`CHEQUE_DISPATCH_DATE` AS `Cheque_dispatch_date`,
  ct.`CHEQUE_HANDOVER_DATE` AS `Cheque Handover Date`,
  ct.`DOC_RECEPT_DATE` AS `Doc_Received_Date`,
  ct.`CLAIM_PUTUP_DATE` AS `debit_note_number`,
  ct.`FINAL_RESPONSE_DATE` AS `debit_note_submission`,
  ct.`PAYMENT_AFTERREOPEN_DATE` AS `payment_after_reopen_date`,
  ct.`APP_AMT_AFTERREOPEN` AS `approved_amount_after_reopen`,
  ct.`REOPENING_DATE` AS `Reopen_Date`,
  ct.`DECISION_AFTERREOPEN_DATE` AS `Decision_Date_after_reopen`,
  ct.`PAID_AMT_AFTERREOPEN` AS `paid_amount_after_reopening`,
  ct.`ACK_SENT_DATE` AS `Acknowledge_date`,
  ct.`CLAIM_INTIMATION_DATE` AS `claim_intimation_date`,
  ct.`CLAIMED_AMOUNT` AS `Claimed_Amount`,
  ct.`COMP_DOC_RECEPT_DATE` AS `comp_doc_received_date`,
  ct.`CLAIM_PUTUP_DATE` AS `claim_putup_date`,
  ct.`FINAL_RESPONSE_DATE` AS `debit_date`,
  fi.`INTIMATION_DATE` AS `investigation_start_date`,
  fi.`REPORT_SHARING_DATE` AS `investigation_end_date`,
  am.`AGENCY_NAME` AS `investigator_name`,
  ac.`ACK1` AS `Missing_Info_request_date`,
  ch.`REPLICATIONDATETIME` AS `replicationdatetime`,
  ch.`MAIN_CLAIM_NO` AS `main_claim_number`,
  ch.`APPROVER` AS `claim_approver`,
  ac.`REM1` AS `missing_info_1st_rem_date`,
  ac.`REM2` AS `missing_info_2nd_rem_date`,
  ac.`REM3` AS `missing_info_3rd_rem_date`,
  CASE WHEN (
    tw.`AV_SI`
  ) IS NULL THEN twt.`AV_SI` ELSE tw.`AV_SI` END AS `av_si`,
  bc.`INVOICE_AMOUNT` AS `beacon_invoice_amount`,
  bc.`VENDOR_CODE` AS `beacon_vendor_code`,
  CASE
    WHEN ch.`PROC_CODE` IS NULL OR LENGTH(TRIM(ch.`PROC_CODE`)) = 0
    THEN 'Medical'
    ELSE 'Surgical'
  END AS Procedure_Type,
  fi.`FRAUD_STATUS` AS fraud_status,
  ch.`PREPOST_IND` AS pre_post_indicator,
  ct.`REOPEN_STATUS` AS reopen_status,
  CLMREPSTAT.`EDESC` AS reopen_status_desc,
  APRDT.upd_date AS claim_approval_date,
  ch.`USE_CORP_FLOATER` AS corporate_floater_flag,
  ct.`PAST_MED_HIST` AS past_medical_history,
  ch.`FIRST_DIAG_DATE` AS first_diagnosis_date,
  ch.`PROC_CODE` AS procedure_code,
  ch.`PROC_CODE2` AS procedure_code2,
  ch.`TD_NAME` AS treatment_doctor_name,
  ch.`ACTUAL_ROOM_TYPE` AS actual_room_type,
  ch.`PCSCODE1` AS pcscode1,
  ch.`PCSCODE2` AS pcscode2
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_HIST_VOU AS ch
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLAIM_TRACKER AS ct
  ON CAST(ch.`VOU_NO` AS INT) = CAST(ct.`VOU_NO` AS INT)
LEFT JOIN FI_FRA_IND_DETAIL AS fi
  ON ch.`VOU_NO` = fi.`VOU_NO`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.FI_AGENCY_MASTER AS am
  ON TRIM(fi.`ASSIGN_TO`) = TRIM(am.`AGENCY_ID`)
LEFT JOIN (
  SELECT
    MAX(`REM1`) AS `REM1`,
    MAX(`REM2`) AS `REM2`,
    MAX(`REM3`) AS `REM3`,
    MAX(`ACK1`) AS `ACK1`,
    `VOU_NO`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_MISSING
  GROUP BY
    `VOU_NO`
) AS ac
  ON ch.`VOU_NO` = ac.`VOU_NO`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_TRACKER_WRK_NEW AS tw
  ON ch.`VOU_NO` = tw.`VOU_NO`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_TRACKER_WRK_TOTAL AS twt
  ON ch.`VOU_NO` = twt.`VOU_NO`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.XXNB_MAXIMUS_CLAIM_LOG_MV AS bc
  ON ch.`VOU_NO` = bc.`CLAIM_NUM`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS CLMREPSTAT
  ON CLMREPSTAT.`SYS_TYPE` = 'CLAIM_REOPEN_STATUS'
  AND TRIM(CLMREPSTAT.`SYS_CODE`) = TRIM(ct.`REOPEN_STATUS`)
LEFT JOIN APRDT
  ON APRDT.`VOU_NO` = ch.`VOU_NO`
WHERE
  (
    ch.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR ct.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR fi.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR APRDT.upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['Claim_ID', 'Primary_Disease_Condition', 'Primary_Disease_Condition_Code_ICD', 'Primary_Procedure_code', 'Secondary_Disease_Condition_Code_ICD', 'Tertiary_Disease_Condition_Code_ICD', 'Non_Disc_Flag', 'LAST_AMEND_DATE', 'Claim_Decision_User', 'Claim_Reported_Date', 'Cheque_dispatch_date', 'Cheque_Handover_Date', 'Doc_Received_Date', 'debit_note_number', 'debit_note_submission', 'payment_after_reopen_date', 'approved_amount_after_reopen', 'Reopen_Date', 'Decision_Date_after_repoen', 'paid_amount_after_reopening', 'Acknowledge_date', 'claim_intimation_date', 'Claimed_Amount', 'comp_doc_received_date', 'claim_putup_date', 'debit_date', 'investigation_start_date', 'investigation_end_date', 'investigator_name', 'Missing_Info_request_date', 'replicationdatetime', 'main_claim_number', 'claim_approver', 'missing_info_1st_rem_date', 'missing_info_2nd_rem_date', 'missing_info_3rd_rem_date', 'av_si', 'beacon_invoice_amount', 'beacon_vendor_code', 'PROC_CODE', 'fraud_status', 'pre_post_indicator', 'reopen_status', 'reopen_status_desc', 'claim_approval_date', 'corporate_floater_flag', 'past_medical_history', 'first_diagnosis_date', 'procedure_code', 'procedure_code2', 'treatment_doctor_name', 'actual_room_type', 'pcscode1', 'pcscode2'])
    df_row13 = talend_schema(df_row13, [('Claim_ID', 'String'), ('Primary_Disease_Condition', 'String'), ('Primary_Disease_Condition_Code_ICD', 'String'), ('Primary_Procedure_code', 'String'), ('Secondary_Disease_Condition_Code_ICD', 'String'), ('Tertiary_Disease_Condition_Code_ICD', 'String'), ('Non_Disc_Flag', 'String'), ('LAST_AMEND_DATE', 'Date'), ('Claim_Decision_User', 'String'), ('Claim_Reported_Date', 'Date'), ('Cheque_dispatch_date', 'Date'), ('Cheque_Handover_Date', 'Date'), ('Doc_Received_Date', 'Date'), ('debit_note_number', 'BigDecimal'), ('debit_note_submission', 'Date'), ('payment_after_reopen_date', 'Date'), ('approved_amount_after_reopen', 'BigDecimal'), ('Reopen_Date', 'Date'), ('Decision_Date_after_repoen', 'String'), ('paid_amount_after_reopening', 'BigDecimal'), ('Acknowledge_date', 'Date'), ('claim_intimation_date', 'Date'), ('Claimed_Amount', 'BigDecimal'), ('comp_doc_received_date', 'Date'), ('claim_putup_date', 'Date'), ('debit_date', 'Date'), ('investigation_start_date', 'Date'), ('investigation_end_date', 'Date'), ('investigator_name', 'String'), ('Missing_Info_request_date', 'Date'), ('replicationdatetime', 'Date'), ('main_claim_number', 'String'), ('claim_approver', 'String'), ('missing_info_1st_rem_date', 'Date'), ('missing_info_2nd_rem_date', 'Date'), ('missing_info_3rd_rem_date', 'Date'), ('av_si', 'BigDecimal'), ('beacon_invoice_amount', 'BigDecimal'), ('beacon_vendor_code', 'String'), ('PROC_CODE', 'String'), ('fraud_status', 'String'), ('pre_post_indicator', 'String'), ('reopen_status', 'String'), ('reopen_status_desc', 'String'), ('claim_approval_date', 'Date'), ('corporate_floater_flag', 'String'), ('past_medical_history', 'String'), ('first_diagnosis_date', 'Date'), ('procedure_code', 'String'), ('procedure_code2', 'String'), ('treatment_doctor_name', 'String'), ('actual_room_type', 'String'), ('pcscode1', 'String'), ('pcscode2', 'String')])
    # --- tPostgresqlInput tDBInput_7
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row16 = by_position(read_sql(f"""
SELECT
  `DB_DISABILITY`.`DIS_CODE`,
  MAX(`DB_DISABILITY`.`EDESC`) AS `EDESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
GROUP BY
  `DIS_CODE`
"""), ['DIS_CODE', 'EDESC'])
    df_row16 = talend_schema(df_row16, [('DIS_CODE', 'String'), ('EDESC', 'String')])
    # --- tUniqRow tUniqRow_2
    _uniq, _dups = tUniqRow(df_row13, ['Claim_ID'], case_sensitive=False)
    df_row2 = _uniq
    df_row11 = _dups
    # --- tMap tMap_5
    _m = df_row11.alias('row11')
    df_copyOfrej_uniq_full = _m.select(
    sequence_col('s1', (context.max_rejection_id + 1), 1).alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.lit('Claim_ID').alias('source_field'),
    concat_java(concat_java(F.lit('{"claim_id":"'), F.col("row11.Claim_ID")), F.lit('","is duplicate composit key"}')).alias('rejected_record'),
    F.lit('Duplicate key - claim_id').alias('rejection_reason'),
    F.lit('Claims_processing_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_10 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfrej_uniq_full.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['DIS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.Primary_Disease_Condition_Code_ICD")).eqNullSafe(F.col("row16.DIS_CODE")), 'left')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['DIS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.procedure_code")).eqNullSafe(F.col("row19.DIS_CODE")), 'left')
    _lk = df_row20.alias('row20')
    _lk = dedupe_lookup(_lk, ['DIS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.procedure_code2")).eqNullSafe(F.col("row20.DIS_CODE")), 'left')
    _lk = df_row22.alias('row22')
    _lk = dedupe_lookup(_lk, ['claim_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.Claim_ID")).eqNullSafe(F.col("row22.claim_id")), 'left')
    df_out2 = _m.select(
    getCurrentDate().alias('last_updated_date_and_time'),
    getCurrentDate().alias('create_datetime_src'),
    getCurrentDate().alias('upd_datetime_src'),
    F.lit(context.source_system).alias('source_application'),
    F.lit('no').alias('deletion_status'),
    F.col("row2.Claim_ID").alias('Claim_ID'),
    F.col("row2.Primary_Disease_Condition").alias('Primary_Disease_Condition'),
    F.col("row2.Primary_Disease_Condition_Code_ICD").alias('Primary_Disease_Condition_Code_ICD'),
    F.col("row2.Primary_Procedure_code").alias('Primary_Procedure_code'),
    F.col("row2.Secondary_Disease_Condition_Code_ICD").alias('Secondary_Disease_Condition_Code_ICD'),
    F.col("row2.Tertiary_Disease_Condition_Code_ICD").alias('Tertiary_Disease_Condition_Code_ICD'),
    F.col("row2.Non_Disc_Flag").alias('Non_Disc_Flag'),
    F.col("row2.LAST_AMEND_DATE").alias('LAST_AMEND_DATE'),
    F.col("row2.Claim_Decision_User").alias('Claim_Decision_User'),
    F.col("row2.Claim_Reported_Date").alias('Claim_Reported_Date'),
    F.col("row2.Cheque_dispatch_date").alias('Cheque_dispatch_date'),
    F.col("row2.Cheque_Handover_Date").alias('Cheque_Handover_Date'),
    F.col("row2.Doc_Received_Date").alias('Doc_Received_Date'),
    F.col("row2.debit_note_number").alias('debit_note_number'),
    F.col("row2.debit_note_submission").alias('debit_note_submission'),
    F.col("row2.payment_after_reopen_date").alias('payment_after_reopen_date'),
    F.col("row2.approved_amount_after_reopen").alias('approved_amount_after_reopen'),
    F.col("row2.Reopen_Date").alias('Reopen_Date'),
    F.col("row2.Decision_Date_after_repoen").alias('Decision_Date_after_repoen'),
    F.col("row2.paid_amount_after_reopening").alias('paid_amount_after_reopening'),
    F.col("row2.Acknowledge_date").alias('Acknowledge_date'),
    F.col("row2.claim_intimation_date").alias('claim_intimation_date'),
    F.col("row2.Claimed_Amount").alias('Claimed_Amount'),
    F.col("row2.comp_doc_received_date").alias('comp_doc_received_date'),
    F.col("row2.claim_putup_date").alias('claim_putup_date'),
    F.col("row2.debit_date").alias('debit_date'),
    F.col("row2.investigation_start_date").alias('investigation_start_date'),
    F.col("row2.investigation_end_date").alias('investigation_end_date'),
    F.col("row2.investigator_name").alias('investigator_name'),
    F.col("row2.Missing_Info_request_date").alias('Missing_Info_request_date'),
    F.col("row2.replicationdatetime").alias('replicationdatetime'),
    F.col("row2.main_claim_number").alias('main_claim_number'),
    F.col("row2.claim_approver").alias('claim_approver'),
    F.col("row2.missing_info_1st_rem_date").alias('missing_info_1st_rem_date'),
    F.col("row2.missing_info_2nd_rem_date").alias('missing_info_2nd_rem_date'),
    F.col("row2.missing_info_3rd_rem_date").alias('missing_info_3rd_rem_date'),
    F.col("row2.av_si").alias('av_si'),
    F.col("row2.beacon_invoice_amount").alias('beacon_invoice_amount'),
    F.col("row2.beacon_vendor_code").alias('beacon_vendor_code'),
    F.col("row2.PROC_CODE").alias('Treatment_Type'),
    F.col("row2.fraud_status").alias('fraud_status'),
    F.col("row2.pre_post_indicator").alias('pre_post_indicator'),
    F.col("row2.reopen_status").alias('reopen_status'),
    F.col("row2.reopen_status_desc").alias('reopen_status_desc'),
    F.col("row2.claim_approval_date").alias('claim_approval_date'),
    F.col("row16.EDESC").alias('icd_description'),
    F.col("row2.corporate_floater_flag").alias('corporate_floater_flag'),
    F.col("row2.past_medical_history").alias('past_medical_history'),
    F.col("row2.first_diagnosis_date").alias('first_diagnosis_date'),
    F.col("row2.procedure_code").alias('procedure_code'),
    F.col("row2.procedure_code2").alias('procedure_code2'),
    F.col("row19.EDESC").alias('procedure_description'),
    F.col("row20.EDESC").alias('procedure_description2'),
    F.col("row22.online_claim_id").alias('online_claim_id'),
    F.col("row22.workitem_id").alias('workitem_id'),
    F.col("row2.treatment_doctor_name").alias('treatment_doctor_name'),
    F.col("row2.actual_room_type").alias('actual_room_type'),
    F.col("row2.pcscode1").alias('pcscode1'),
    F.col("row2.pcscode2").alias('pcscode2')
)
    # --- tPostgresqlOutput tDBOutput_3 (claim_target)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("Claim_ID").alias("claim_id"), F.col("Primary_Disease_Condition").alias("primary_disease_condition"), F.col("Primary_Disease_Condition_Code_ICD").alias("primary_disease_condition_code_icd"), F.col("Primary_Procedure_code").alias("primary_procedure_code"), F.col("Secondary_Disease_Condition_Code_ICD").alias("secondary_disease_condition_code_icd"), F.col("Tertiary_Disease_Condition_Code_ICD").alias("tertiary_disease_condition_code_icd"), F.col("Non_Disc_Flag").alias("non_disc_flag"), F.col("LAST_AMEND_DATE").alias("last_amend_date"), F.col("Claim_Decision_User").alias("claim_decision_user"), F.col("Claim_Reported_Date").alias("claim_reported_date"), F.col("Cheque_dispatch_date").alias("cheque_dispatch_date"), F.col("Cheque_Handover_Date").alias("cheque_handover_date"), F.col("Doc_Received_Date").alias("doc_received_date"), F.col("debit_note_number").alias("debit_note_number"), F.col("debit_note_submission").alias("debit_note_submission"), F.col("payment_after_reopen_date").alias("payment_after_reopen_date"), F.col("approved_amount_after_reopen").alias("approved_amount_after_reopen"), F.col("Reopen_Date").alias("reopen_date"), F.col("Decision_Date_after_repoen").alias("decision_date_after_repoen"), F.col("paid_amount_after_reopening").alias("paid_amount_after_reopening"), F.col("Acknowledge_date").alias("acknowledge_date"), F.col("claim_intimation_date").alias("claim_intimation_date"), F.col("Claimed_Amount").alias("claimed_amount"), F.col("comp_doc_received_date").alias("comp_doc_received_date"), F.col("claim_putup_date").alias("claim_putup_date"), F.col("debit_date").alias("debit_date"), F.col("investigation_start_date").alias("investigation_start_date"), F.col("investigation_end_date").alias("investigation_end_date"), F.col("investigator_name").alias("investigator_name"), F.col("Missing_Info_request_date").alias("missing_info_request_date"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("main_claim_number").alias("main_claim_number"), F.col("claim_approver").alias("claim_approver"), F.col("missing_info_1st_rem_date").alias("missing_info_1st_rem_date"), F.col("missing_info_2nd_rem_date").alias("missing_info_2nd_rem_date"), F.col("missing_info_3rd_rem_date").alias("missing_info_3rd_rem_date"), F.col("av_si").alias("av_si"), F.col("beacon_invoice_amount").alias("beacon_invoice_amount"), F.col("beacon_vendor_code").alias("beacon_vendor_code"), F.col("Treatment_Type").alias("treatment_type"), F.col("fraud_status").alias("fraud_status"), F.col("pre_post_indicator").alias("pre_post_indicator"), F.col("reopen_status").alias("reopen_status"), F.col("reopen_status_desc").alias("reopen_status_desc"), F.col("claim_approval_date").alias("claim_approval_date"), F.col("icd_description").alias("icd_description"), F.col("corporate_floater_flag").alias("corporate_floater_flag"), F.col("past_medical_history").alias("past_medical_history"), F.col("first_diagnosis_date").alias("first_diagnosis_date"), F.col("procedure_code").alias("procedure_code"), F.col("procedure_code2").alias("procedure_code2"), F.col("procedure_description").alias("procedure_description"), F.col("procedure_description2").alias("procedure_description2"), F.col("online_claim_id").alias("online_claim_id"), F.col("workitem_id").alias("workitem_id"), F.col("treatment_doctor_name").alias("treatment_doctor_name"), F.col("actual_room_type").alias("actual_room_type"), F.col("pcscode1").alias("pcscode1"), F.col("pcscode2").alias("pcscode2")), _t, 'UPDATE_OR_INSERT', keys=['source_application', 'claim_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (rejected_records)
    df_row14 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
"""), ['max_id'])
    df_row14 = talend_schema(df_row14, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_4 (max_rejection_id)
    _rows_out = []
    for _r in df_row14.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row14 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (claims_processing_hist)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.hist_table_name}` (
  claim_id,
  claim_reported_date,
  treatment_type,
  primary_disease_condition,
  primary_disease_condition_code_icd,
  primary_procedure_code,
  secondary_disease_condition_code_icd,
  tertiary_disease_condition_code_icd,
  last_amend_date,
  investigation_start_date,
  investigation_end_date,
  investigator_name,
  missing_info_request_date,
  cheque_dispatch_date,
  cheque_handover_date,
  doc_received_date,
  comp_doc_received_date,
  claim_putup_date,
  debit_date,
  reopen_date,
  decision_date_after_repoen,
  paid_amount_after_reopening,
  claim_decision_user,
  acknowledge_date,
  non_disc_flag,
  creation_date_and_time,
  last_updated_date_and_time,
  deletion_status,
  replicationdatetime,
  create_datetime_src,
  upd_datetime_src,
  source_application,
  claim_intimation_date,
  claimed_amount,
  debit_note_submission,
  debit_note_number,
  payment_after_reopen_date,
  approved_amount_after_reopen,
  main_claim_number,
  claim_approver,
  missing_info_1st_rem_date,
  missing_info_2nd_rem_date,
  missing_info_3rd_rem_date,
  av_si,
  disease_category,
  beacon_vendor_code,
  beacon_invoice_amount,
  pre_post_indicator,
  fraud_status,
  reopen_status,
  reopen_status_desc,
  claim_approval_date,
  icd_description,
  status,
  close_date,
  corporate_floater_flag,
  past_medical_history,
  first_diagnosis_date,
  procedure_code,
  procedure_code2,
  procedure_description,
  procedure_description2,
  w_clm_website_unique_id,
  online_claim_id,
  workitem_id,
  treatment_doctor_name
)
SELECT
  claim_id,
  claim_reported_date,
  treatment_type,
  primary_disease_condition,
  primary_disease_condition_code_icd,
  primary_procedure_code,
  secondary_disease_condition_code_icd,
  tertiary_disease_condition_code_icd,
  last_amend_date,
  investigation_start_date,
  investigation_end_date,
  investigator_name,
  missing_info_request_date,
  cheque_dispatch_date,
  cheque_handover_date,
  doc_received_date,
  comp_doc_received_date,
  claim_putup_date,
  debit_date,
  reopen_date,
  decision_date_after_repoen,
  paid_amount_after_reopening,
  claim_decision_user,
  acknowledge_date,
  non_disc_flag,
  creation_date_and_time,
  last_updated_date_and_time,
  deletion_status,
  replicationdatetime,
  create_datetime_src,
  upd_datetime_src,
  source_application,
  claim_intimation_date,
  claimed_amount,
  debit_note_submission,
  debit_note_number,
  payment_after_reopen_date,
  approved_amount_after_reopen,
  main_claim_number,
  claim_approver,
  missing_info_1st_rem_date,
  missing_info_2nd_rem_date,
  missing_info_3rd_rem_date,
  av_si,
  disease_category,
  beacon_vendor_code,
  beacon_invoice_amount,
  pre_post_indicator,
  fraud_status,
  reopen_status,
  reopen_status_desc,
  claim_approval_date,
  icd_description,
  status,
  close_date,
  corporate_floater_flag,
  past_medical_history,
  first_diagnosis_date,
  procedure_code,
  procedure_code2,
  procedure_description,
  procedure_description2,
  w_clm_website_unique_id,
  online_claim_id,
  workitem_id,
  treatment_doctor_name
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name}`
WHERE
  source_application = 'MAXIMUS' AND last_updated_date_and_time > '{context.last_load_date}'
""")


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
