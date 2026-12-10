# Databricks notebook source
# Translated from Talend job policy_product_maximus 1.8 (policy_product/process/policy_product_maximus_1.8.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_product_maximus'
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
 'endtime': 'Date',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'config_file_path': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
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
 'sourcedbserver': 'String',
 'sourcedbport': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'incremental_end_datetime': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'maximus',
 'source_table_name': 'policy_master',
 'table_name': None,
 'target_table_name': 'policy_product',
 'context_file_path': None,
 'dbclass': None,
 'dbdriver': None,
 'dbusername': None,
 'javaurl': None,
 'last_load_date': None,
 'saltkey': None,
 'secretkey': None,
 'endtime': None,
 'source_system2': 'phoenix',
 'sourcedbmainschema2': 'PHOENIX',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'config_file_path': None,
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'dayscount': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'sourcedbserver': '172.23.119.185',
 'sourcedbport': '5432',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbdatabase': 'postgres',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'incremental_end_datetime': None,
 'hist_table_name': 'policy_product_hist'}  # non-secret values from the Talend context file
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
) AS ab /* select '2025-05-15 16:00:00' as last_load_date */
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
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBRow_2()  # SUBJOB_OK tFixedFlowInput_1 -> tDBRow_2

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
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_9_NB_LINE_UPDATED')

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
    sj_tDBInput_5()  # COMPONENT_OK tJava_8 -> tDBInput_5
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
    # --- tPostgresqlInput tDBInput_4 (policy_product)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`upd_datetime_src`) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  `source_application` = 'maximus'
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
    globalMap['tDBOutput_9_NB_LINE_UPDATED'] = int('0')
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
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_4 -> tDBConnection_2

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
    sj_tDie_1()  # COMPONENT_OK tSendMail_2 -> tDie_1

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
    sj_tDie_2()  # COMPONENT_OK tSendMail_3 -> tDie_2

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_18 (CL_NO_CLAIM_BONUS)
    df_row27 = by_position(read_sql(f"""
SELECT
  policy_key,
  total_acc_ncb_amt,
  sg_amt,
  maagic_booster_amt
FROM (
  SELECT
    `CONT_NO` || LEFT(`CONT_YYMM`, 4) AS policy_key,
    `TOTAL_ACC_NCB_AMT` AS total_acc_ncb_amt,
    `SG_AMT` AS sg_amt,
    `MAAGIC_BOOSTER_AMT` AS maagic_booster_amt,
    ROW_NUMBER() OVER (
      PARTITION BY `CONT_NO`, `CONT_YYMM`
      ORDER BY `CONT_NO` NULLS LAST, `CONT_YYMM` NULLS LAST, `YEAR_NO` DESC NULLS FIRST, `UPD_DATE` DESC NULLS FIRST
    ) AS _row_number
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_NO_CLAIM_BONUS
) AS _t
WHERE
  _row_number = 1
"""), ['policy_key', 'total_acc_ncb_amt', 'sg_amt', 'maagic_booster_amt'])
    df_row27 = talend_schema(df_row27, [('policy_key', 'String'), ('total_acc_ncb_amt', 'BigDecimal'), ('sg_amt', 'BigDecimal'), ('maagic_booster_amt', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_19 (MR_CONT_INCREASED_SI)
    df_row28 = by_position(read_sql(f"""
SELECT
  policy_key,
  total_acc_loyalty
FROM (
  SELECT
    `CONT_NO` || LEFT(`CONT_YYMM`, 4) AS policy_key,
    `TOTAL_ACC_LOYALTY` AS total_acc_loyalty,
    ROW_NUMBER() OVER (
      PARTITION BY `CONT_NO`, `CONT_YYMM`
      ORDER BY `CONT_NO` NULLS LAST, `CONT_YYMM` NULLS LAST, `YEAR_NO` DESC NULLS FIRST, `UPD_DATE` DESC NULLS FIRST
    ) AS _row_number
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONT_INCREASED_SI
) AS _t
WHERE
  _row_number = 1
"""), ['policy_key', 'total_acc_loyalty'])
    df_row28 = talend_schema(df_row28, [('policy_key', 'String'), ('total_acc_loyalty', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_2 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  policy_number,
  application_id,
  upd_date AS updated_date_policy_master,
  plan_id,
  cont_no,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  cont_no || LEFT(pm.cont_yymm, 4) AS policy_key
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.source_table_name}`
WHERE
  UPPER(source_application) = 'MAXIMUS'
  AND UPPER(is_master_policy) = 'N'
  AND create_datetime_src >= '2020-04-01 00:00:00' /* and create_datetime_src<cast(now() as date) */
"""), ['policy_number', 'application_id', 'updated_date_policy_master', 'plan_id', 'cont_no', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'policy_key'])
    df_row1 = talend_schema(df_row1, [('policy_number', 'String'), ('application_id', 'String'), ('updated_date_policy_master', 'Date'), ('plan_id', 'String'), ('cont_no', 'BigDecimal'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('policy_key', 'String')])
    globalMap["tDBInput_2_NB_LINE"] = df_row1.count()
    # --- tPostgresqlInput tDBInput_3 (BT_PLAN_and_SY_SYS_CODE)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row2 = by_position(read_sql(f"""
SELECT
  a.`ADULT_COVERED` AS adultcovered,
  a.`CHILD_COVERED` AS childcovered,
  b.`EDESC` AS name_of_the_product,
  c.`EDESC` AS card_type_variant,
  a.`PA_LIMIT` AS pa_limit,
  a.`PLAN_DESC` AS product_name_desc,
  a.`PLAN_ID` AS plan_id,
  a.`PLAN_LIMIT` AS plan_limit,
  a.`CI_LIMIT` AS ci_limit,
  a.`FLOATER_LIMIT` AS floater_limit,
  a.`GTRM_FLOATER_CAP` AS corp_floater_limit,
  a.`PLAN_TYPE` AS plan_type,
  a.`PLAN_TYPE_1` AS si_type,
  a.`PREEXIST_WAIT_PERIOD` AS preexist_wait_period,
  a.`PROD_TYPE` AS product_code,
  a.`VARIANT` AS plan_variant,
  a.`VER_NUM` AS product_version,
  CASE
    WHEN a.`PROD_TYPE` IN ('IIND', 'IFFT', 'IFMF')
    THEN 'Heartbeat'
    WHEN a.`PROD_TYPE` = 'IIPR'
    THEN 'Health Premia'
    WHEN a.`PROD_TYPE` LIKE 'IH%'
    THEN 'Health Companion'
    WHEN a.`PROD_TYPE` = 'IIHA'
    THEN 'Health Assurance'
    WHEN a.`PROD_TYPE` = 'IIHP'
    THEN 'Health Pulse'
    WHEN a.`PROD_TYPE` = 'IIHR'
    THEN 'Health Recharge'
    WHEN a.`PROD_TYPE` = 'IIGA'
    THEN 'GoActive'
    WHEN a.`PROD_TYPE` = 'IISP'
    THEN 'Arogya Sanjeevani'
    WHEN a.`PROD_TYPE` = 'IIRA'
    THEN 'Reassure'
    WHEN a.`PROD_TYPE` = 'GSTD'
    THEN 'Group Standard'
    WHEN a.`PROD_TYPE` = 'GTCC'
    THEN 'Group Criti Care'
    WHEN a.`PROD_TYPE` = 'GTRM'
    THEN 'Group Health Insurance'
    WHEN a.`PROD_TYPE` = 'GTPA'
    THEN 'Group Personal Accident'
    WHEN a.`PROD_TYPE` = 'IFSP'
    THEN 'Swasth Parivar'
    WHEN a.`PROD_TYPE` = 'IMED'
    THEN 'International Medical Emergency Evacuation Program'
    WHEN a.`PROD_TYPE` = 'IMEP'
    THEN 'International Medical Emergency Policy'
    WHEN a.`PROD_TYPE` = 'IPMH'
    THEN 'Insurance Policy Micro Health'
    WHEN a.`PROD_TYPE` = 'IRSB'
    THEN 'RSBY'
    WHEN a.`PROD_TYPE` = 'IISF'
    THEN 'SENIOR FIRST'
    WHEN a.`PROD_TYPE` = 'IIPA'
    THEN 'Personal Accident'
    WHEN a.`PROD_TYPE` = 'IIER'
    THEN 'Elixir'
    WHEN a.`PROD_TYPE` = 'IIRO'
    THEN 'ReAssure 2.0'
    WHEN a.`PROD_TYPE` = 'IIAS'
    THEN 'Aspire'
    ELSE e.`EDESC`
  END AS product_name,
  CASE WHEN a.`BED_TYPE` IS NULL THEN 'NA' ELSE a.`BED_TYPE` END AS roomcategory,
  a.`GL_PRODUCT`,
  a.`NO_CLAIM_WAIT_PERIOD`,
  a.`MATERNITY`,
  a.`ZONE`,
  f.`DEDUCT_AMT` AS deduct_amount,
  f.`DEDUCT_AMT_D` AS deduct_amount_d,
  f.`NETWORK_CAT` AS network_category,
  g.`EDESC` AS cover_type_desc,
  a.`LINE_OF_BUSINESS` AS line_of_business
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN AS a
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS b
  ON b.`SYS_CODE` = a.`GL_PRODUCT` AND LTRIM(RTRIM(b.`SYS_TYPE`)) = 'GL_PRODUCT'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS c
  ON c.`SYS_CODE` = a.`CARD_TYPE` AND LTRIM(RTRIM(c.`SYS_TYPE`)) = 'CARD_TYPE'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS e
  ON e.`SYS_CODE` = a.`PROD_TYPE` AND LTRIM(RTRIM(e.`SYS_TYPE`)) = 'PRODUCT_TYPE'
LEFT JOIN (
  SELECT
    `PLAN_ID`,
    `DEDUCT_AMT`,
    `DEDUCT_AMT_D`,
    `NETWORK_CAT`,
    ROW_NUMBER() OVER (PARTITION BY `PLAN_ID` ORDER BY `UPD_DATE` DESC NULLS FIRST) AS rn
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN_DEDUCT
) AS f
  ON a.`PLAN_ID` = f.`PLAN_ID` AND rn = 1
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS g
  ON g.`SYS_CODE` = a.`COVER_TYPE` AND LTRIM(RTRIM(g.`SYS_TYPE`)) = 'COVER_TYPE'
"""), ['adultcovered', 'childcovered', 'name_of_the_product', 'card_type_variant', 'pa_limit', 'product_name_desc', 'plan_id', 'plan_limit', 'ci_limit', 'floater_limit', 'corp_floater_limit', 'plan_type', 'si_type', 'preexist_wait_period', 'product_code', 'plan_variant', 'product_version', 'product_name', 'roomcategory', 'GL_PRODUCT', 'NO_CLAIM_WAIT_PERIOD', 'MATERNITY', 'ZONE', 'deduct_amount', 'deduct_amount_d', 'network_category', 'cover_type_desc', 'line_of_business'])
    df_row2 = talend_schema(df_row2, [('adultcovered', 'Short'), ('childcovered', 'Short'), ('name_of_the_product', 'String'), ('card_type_variant', 'String'), ('pa_limit', 'BigDecimal'), ('product_name_desc', 'String'), ('plan_id', 'String'), ('plan_limit', 'BigDecimal'), ('ci_limit', 'BigDecimal'), ('floater_limit', 'BigDecimal'), ('corp_floater_limit', 'BigDecimal'), ('plan_type', 'String'), ('si_type', 'String'), ('preexist_wait_period', 'Short'), ('product_code', 'String'), ('plan_variant', 'BigDecimal'), ('product_version', 'String'), ('product_name', 'String'), ('roomcategory', 'String'), ('GL_PRODUCT', 'String'), ('NO_CLAIM_WAIT_PERIOD', 'String'), ('MATERNITY', 'String'), ('ZONE', 'String'), ('deduct_amount', 'BigDecimal'), ('deduct_amount_d', 'BigDecimal'), ('network_category', 'String'), ('cover_type_desc', 'String'), ('line_of_business', 'String')])
    # --- tPostgresqlInput tDBInput_6 (MR_CUSTOMER_TBL)
    df_row11 = by_position(read_sql(f"""
SELECT
  CAST(`CONT_NO` AS DECIMAL) AS cont_no,
  `ACH_SI_STATUS`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL
"""), ['cont_no', 'ACH_SI_STATUS'])
    df_row11 = talend_schema(df_row11, [('cont_no', 'BigDecimal'), ('ACH_SI_STATUS', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.plan_id")).eqNullSafe(F.col("row2.plan_id")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.cont_no")).eqNullSafe(F.col("row11.cont_no")), 'left')
    _lk = df_row27.alias('row27')
    _lk = dedupe_lookup(_lk, ['policy_key'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_key")).eqNullSafe(F.col("row27.policy_key")), 'left')
    _lk = df_row28.alias('row28')
    _lk = dedupe_lookup(_lk, ['policy_key'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_key")).eqNullSafe(F.col("row28.policy_key")), 'left')
    _m = _m.withColumn("__var_policy_number_flg", F.when(ISNULL(F.col("row1.policy_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_number_mess", F.when((F.col("__var_policy_number_flg") == F.lit(False)), F.lit('policy_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((F.col("__var_policy_number_flg") == F.lit(True)), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", F.when((F.col("__var_policy_number_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.lit(' ; '), F.col("__var_policy_number_mess")), F.lit(' is null'))))
    _m = _m.withColumn("__var_flg", F.when(F.col("__var_rejection_reason").contains(F.lit('is null')), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", F.when((F.col("__var_policy_number_mess") == F.lit('')), F.lit('')).otherwise(F.col("__var_policy_number_mess")))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_main_flow = _m.filter(F.col("__var_identifier")).select(
    F.col("row1.policy_number").alias('policy_number'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.updated_date_policy_master").alias('updated_date_policy_master'),
    F.col("row2.adultcovered").alias('adultcovered'),
    F.col("row2.childcovered").alias('childcovered'),
    F.col("row2.name_of_the_product").alias('name_of_the_product'),
    F.col("row2.card_type_variant").alias('card_type_variant'),
    F.col("row2.pa_limit").alias('pa_limit'),
    F.col("row2.product_name_desc").alias('product_name_desc'),
    F.col("row2.plan_id").alias('plan_id'),
    F.col("row2.plan_limit").alias('plan_limit'),
    F.col("row2.ci_limit").alias('ci_limit'),
    F.col("row2.floater_limit").alias('floater_limit'),
    F.col("row2.corp_floater_limit").alias('corp_floater_limit'),
    F.col("row2.plan_type").alias('plan_type'),
    F.col("row2.si_type").alias('si_type'),
    F.col("row2.preexist_wait_period").alias('preexist_wait_period'),
    F.col("row2.product_code").alias('product_code'),
    F.col("row2.plan_variant").alias('plan_variant'),
    F.col("row2.product_version").alias('product_version'),
    F.col("row2.product_name").alias('product_name'),
    F.lit('no').alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row2.roomcategory").alias('roomcategory'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row2.GL_PRODUCT").alias('product_gl'),
    F.col("row2.NO_CLAIM_WAIT_PERIOD").alias('waitingperiod'),
    F.col("row2.MATERNITY").alias('maternity'),
    F.col("row2.ZONE").alias('sales_zone'),
    F.col("row11.ACH_SI_STATUS").alias('si_mandate'),
    F.col("row2.deduct_amount").alias('deduct_amount'),
    F.col("row2.deduct_amount_d").alias('deduct_amount_d'),
    F.col("row2.network_category").alias('network_category'),
    F.col("row2.cover_type_desc").alias('cover_type_desc'),
    F.col("row2.line_of_business").alias('line_of_business'),
    F.col("row27.total_acc_ncb_amt").alias('total_acc_ncb_amt'),
    F.col("row27.sg_amt").alias('sg_amt'),
    F.col("row27.maagic_booster_amt").alias('maagic_booster_amt'),
    F.col("row28.total_acc_loyalty").alias('total_acc_loyalty')
)
    df_mandatory_rejected_flow = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flg") == F.lit(True)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row1.policy_number").alias('policy_number')
)
    # --- tPostgresqlOutput tDBOutput_1 (policy_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_main_flow.select(F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("updated_date_policy_master").alias("updated_date_policy_master"), F.col("adultcovered").alias("adultcovered"), F.col("childcovered").alias("childcovered"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("card_type_variant").alias("card_type_variant"), F.col("pa_limit").alias("pa_limit"), F.col("product_name_desc").alias("product_name_desc"), F.col("plan_id").alias("plan_id"), F.col("plan_limit").alias("plan_limit"), F.col("ci_limit").alias("ci_limit"), F.col("floater_limit").alias("floater_limit"), F.col("corp_floater_limit").alias("corp_floater_limit"), F.col("plan_type").alias("plan_type"), F.col("si_type").alias("si_type"), F.col("preexist_wait_period").alias("preexist_wait_period"), F.col("product_code").alias("product_code"), F.col("plan_variant").alias("plan_variant"), F.col("product_version").alias("product_version"), F.col("product_name").alias("product_name"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("roomcategory").alias("roomcategory"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("product_gl").alias("product_gl"), F.col("waitingperiod").alias("waitingperiod"), F.col("maternity").alias("maternity"), F.col("sales_zone").alias("sales_zone"), F.col("si_mandate").alias("si_mandate"), F.col("deduct_amount").alias("deduct_amount"), F.col("deduct_amount_d").alias("deduct_amount_d"), F.col("network_category").alias("network_category"), F.col("cover_type_desc").alias("cover_type_desc"), F.col("line_of_business").alias("line_of_business"), F.col("total_acc_ncb_amt").alias("total_acc_ncb_amt"), F.col("sg_amt").alias("sg_amt"), F.col("maagic_booster_amt").alias("maagic_booster_amt"), F.col("total_acc_loyalty").alias("total_acc_loyalty")), _t, 'INSERT', keys=['policy_number', 'product_gl'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row12 = write_json_field(df_mandatory_rejected_flow, 'root', root_tag='rootTag', remove_root=False, elements=[('policy_number', 'policy_number', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('policy_number', 'policy_number')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'policy_number'])
    # --- tMap tMap_4
    _m = df_row12.alias('row12')
    df_out1 = _m.select(
    F.col("row12.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row12.source_field").alias('source_field'),
    F.col("row12.root").alias('rejected_record'),
    F.col("row12.rejection_reason").alias('rejection_reason'),
    F.lit('policy_product_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_10 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out1.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    sj_tJava_13()  # SUBJOB_OK tDBInput_2 -> tJava_13

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    try:
        # --- tPostgresqlInput tDBInput_7 (log_db)
        # schema log_db resolved at translation time from context.targetdblogschema
        df_row20 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
"""), ['max_id'])
        df_row20 = talend_schema(df_row20, [('max_id', 'Integer')])
        # --- tJavaRow tJavaRow_4 (max_rejection_id)
        _rows_out = []
        for _r in df_row20.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
            input_row = row20 = _r.asDict()
            output_row = {}
            context.max_rejection_id = input_row['max_id']
            print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
            _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_3()  # COMPONENT_ERROR tDBInput_7 -> tDie_3
        raise

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_10_NB_LINE_INSERTED') > 0):  # RunIf tJava_13 -> tDBInput_8
        sj_tDBInput_8()

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_8
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row17 = by_position(read_sql(f"""
SELECT
  ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '') AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row17 = talend_schema(df_row17, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row17.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row17 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_8 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_2_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_1_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_10 (BT_PLAN_and_SY_SYS_CODE)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row14 = by_position(read_sql(f"""
SELECT
  a.`ADULT_COVERED` AS adultcovered,
  a.`CHILD_COVERED` AS childcovered,
  b.`EDESC` AS name_of_the_product,
  c.`EDESC` AS card_type_variant,
  a.`PA_LIMIT` AS pa_limit,
  a.`PLAN_DESC` AS product_name_desc,
  a.`PLAN_ID` AS plan_id,
  a.`PLAN_LIMIT` AS plan_limit,
  a.`CI_LIMIT` AS ci_limit,
  a.`FLOATER_LIMIT` AS floater_limit,
  a.`GTRM_FLOATER_CAP` AS corp_floater_limit,
  a.`PLAN_TYPE` AS plan_type,
  a.`PLAN_TYPE_1` AS si_type,
  a.`PREEXIST_WAIT_PERIOD` AS preexist_wait_period,
  a.`PROD_TYPE` AS product_code,
  a.`VARIANT` AS plan_variant,
  a.`VER_NUM` AS product_version,
  CASE
    WHEN a.`PROD_TYPE` IN ('IIND', 'IFFT', 'IFMF')
    THEN 'Heartbeat'
    WHEN a.`PROD_TYPE` = 'IIPR'
    THEN 'Health Premia'
    WHEN a.`PROD_TYPE` LIKE 'IH%'
    THEN 'Health Companion'
    WHEN a.`PROD_TYPE` = 'IIHA'
    THEN 'Health Assurance'
    WHEN a.`PROD_TYPE` = 'IIHP'
    THEN 'Health Pulse'
    WHEN a.`PROD_TYPE` = 'IIHR'
    THEN 'Health Recharge'
    WHEN a.`PROD_TYPE` = 'IIGA'
    THEN 'GoActive'
    WHEN a.`PROD_TYPE` = 'IISP'
    THEN 'Arogya Sanjeevani'
    WHEN a.`PROD_TYPE` = 'IIRA'
    THEN 'Reassure'
    WHEN a.`PROD_TYPE` = 'GSTD'
    THEN 'Group Standard'
    WHEN a.`PROD_TYPE` = 'GTCC'
    THEN 'Group Criti Care'
    WHEN a.`PROD_TYPE` = 'GTRM'
    THEN 'Group Health Insurance'
    WHEN a.`PROD_TYPE` = 'GTPA'
    THEN 'Group Personal Accident'
    WHEN a.`PROD_TYPE` = 'IFSP'
    THEN 'Swasth Parivar'
    WHEN a.`PROD_TYPE` = 'IMED'
    THEN 'International Medical Emergency Evacuation Program'
    WHEN a.`PROD_TYPE` = 'IMEP'
    THEN 'International Medical Emergency Policy'
    WHEN a.`PROD_TYPE` = 'IPMH'
    THEN 'Insurance Policy Micro Health'
    WHEN a.`PROD_TYPE` = 'IRSB'
    THEN 'RSBY'
    WHEN a.`PROD_TYPE` = 'IISF'
    THEN 'SENIOR FIRST'
    WHEN a.`PROD_TYPE` = 'IIPA'
    THEN 'Personal Accident'
    WHEN a.`PROD_TYPE` = 'IIER'
    THEN 'Elixir'
    WHEN a.`PROD_TYPE` = 'IIRO'
    THEN 'ReAssure 2.0'
    WHEN a.`PROD_TYPE` = 'IIAS'
    THEN 'Aspire'
    ELSE e.`EDESC`
  END AS product_name,
  CASE WHEN a.`BED_TYPE` IS NULL THEN 'NA' ELSE a.`BED_TYPE` END AS roomcategory,
  a.`GL_PRODUCT`,
  a.`NO_CLAIM_WAIT_PERIOD`,
  a.`MATERNITY`,
  a.`ZONE`,
  f.`DEDUCT_AMT` AS deduct_amount,
  f.`DEDUCT_AMT_D` AS deduct_amount_d,
  f.`NETWORK_CAT` AS network_category,
  g.`EDESC` AS cover_type_desc,
  a.`LINE_OF_BUSINESS` AS line_of_business
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN AS a
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS b
  ON b.`SYS_CODE` = a.`GL_PRODUCT` AND LTRIM(RTRIM(b.`SYS_TYPE`)) = 'GL_PRODUCT'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS c
  ON c.`SYS_CODE` = a.`CARD_TYPE` AND LTRIM(RTRIM(c.`SYS_TYPE`)) = 'CARD_TYPE'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS e
  ON e.`SYS_CODE` = a.`PROD_TYPE` AND LTRIM(RTRIM(e.`SYS_TYPE`)) = 'PRODUCT_TYPE'
LEFT JOIN (
  SELECT
    `PLAN_ID`,
    `DEDUCT_AMT`,
    `DEDUCT_AMT_D`,
    `NETWORK_CAT`,
    ROW_NUMBER() OVER (PARTITION BY `PLAN_ID` ORDER BY `UPD_DATE` DESC NULLS FIRST) AS rn
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN_DEDUCT
) AS f
  ON a.`PLAN_ID` = f.`PLAN_ID` AND rn = 1
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS g
  ON g.`SYS_CODE` = a.`COVER_TYPE` AND LTRIM(RTRIM(g.`SYS_TYPE`)) = 'COVER_TYPE'
"""), ['adultcovered', 'childcovered', 'name_of_the_product', 'card_type_variant', 'pa_limit', 'product_name_desc', 'plan_id', 'plan_limit', 'ci_limit', 'floater_limit', 'corp_floater_limit', 'plan_type', 'si_type', 'preexist_wait_period', 'product_code', 'plan_variant', 'product_version', 'product_name', 'roomcategory', 'GL_PRODUCT', 'NO_CLAIM_WAIT_PERIOD', 'MATERNITY', 'ZONE', 'deduct_amount', 'deduct_amount_d', 'network_category', 'cover_type_desc', 'line_of_business'])
    df_row14 = talend_schema(df_row14, [('adultcovered', 'Short'), ('childcovered', 'Short'), ('name_of_the_product', 'String'), ('card_type_variant', 'String'), ('pa_limit', 'BigDecimal'), ('product_name_desc', 'String'), ('plan_id', 'String'), ('plan_limit', 'BigDecimal'), ('ci_limit', 'BigDecimal'), ('floater_limit', 'BigDecimal'), ('corp_floater_limit', 'BigDecimal'), ('plan_type', 'String'), ('si_type', 'String'), ('preexist_wait_period', 'Short'), ('product_code', 'String'), ('plan_variant', 'BigDecimal'), ('product_version', 'String'), ('product_name', 'String'), ('roomcategory', 'String'), ('GL_PRODUCT', 'String'), ('NO_CLAIM_WAIT_PERIOD', 'String'), ('MATERNITY', 'String'), ('ZONE', 'String'), ('deduct_amount', 'BigDecimal'), ('deduct_amount_d', 'BigDecimal'), ('network_category', 'String'), ('cover_type_desc', 'String'), ('line_of_business', 'String')])
    # --- tPostgresqlInput tDBInput_12 (MR_CUSTOMER_TBL)
    df_row18 = by_position(read_sql(f"""
SELECT
  `CONT_NO` AS cont_no,
  `ACH_SI_STATUS`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL
WHERE
  `CONT_NO` IN (
    SELECT
      LEFT(policy_key, 8)
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_product_incremental_id
  )
"""), ['cont_no', 'ACH_SI_STATUS'])
    df_row18 = talend_schema(df_row18, [('cont_no', 'String'), ('ACH_SI_STATUS', 'String')])
    # --- tPostgresqlInput tDBInput_16 (CL_NO_CLAIM_BONUS)
    df_row25 = by_position(read_sql(f"""
SELECT
  policy_key,
  total_acc_ncb_amt,
  sg_amt,
  maagic_booster_amt
FROM (
  SELECT
    `CONT_NO` || LEFT(`CONT_YYMM`, 4) AS policy_key,
    `TOTAL_ACC_NCB_AMT` AS total_acc_ncb_amt,
    `SG_AMT` AS sg_amt,
    `MAAGIC_BOOSTER_AMT` AS maagic_booster_amt,
    ROW_NUMBER() OVER (
      PARTITION BY `CONT_NO`, `CONT_YYMM`
      ORDER BY `CONT_NO` NULLS LAST, `CONT_YYMM` NULLS LAST, `YEAR_NO` DESC NULLS FIRST, `UPD_DATE` DESC NULLS FIRST
    ) AS _row_number
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_NO_CLAIM_BONUS
  WHERE
    `CONT_NO` || LEFT(`CONT_YYMM`, 4) IN (
      SELECT
        policy_key
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_product_incremental_id
    )
) AS _t
WHERE
  _row_number = 1
"""), ['policy_key', 'total_acc_ncb_amt', 'sg_amt', 'maagic_booster_amt'])
    df_row25 = talend_schema(df_row25, [('policy_key', 'String'), ('total_acc_ncb_amt', 'BigDecimal'), ('sg_amt', 'BigDecimal'), ('maagic_booster_amt', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_17 (MR_CONT_INCREASED_SI)
    df_row26 = by_position(read_sql(f"""
SELECT
  policy_key,
  total_acc_loyalty
FROM (
  SELECT
    `CONT_NO` || LEFT(`CONT_YYMM`, 4) AS policy_key,
    `TOTAL_ACC_LOYALTY` AS total_acc_loyalty,
    ROW_NUMBER() OVER (
      PARTITION BY `CONT_NO`, `CONT_YYMM`
      ORDER BY `CONT_NO` NULLS LAST, `CONT_YYMM` NULLS LAST, `YEAR_NO` DESC NULLS FIRST, `UPD_DATE` DESC NULLS FIRST
    ) AS _row_number
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONT_INCREASED_SI
  WHERE
    `CONT_NO` || LEFT(`CONT_YYMM`, 4) IN (
      SELECT
        policy_key
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_product_incremental_id
    )
) AS _t
WHERE
  _row_number = 1
"""), ['policy_key', 'total_acc_loyalty'])
    df_row26 = talend_schema(df_row26, [('policy_key', 'String'), ('total_acc_loyalty', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_9 (policy_master)
    df_row13 = by_position(read_sql(f"""
SELECT
  pm.policy_number,
  pm.application_id,
  pm.upd_date AS updated_date_policy_master,
  pm.plan_id,
  pm.cont_no,
  pm.create_datetime_src,
  pm.upd_datetime_src,
  pm.replicationdatetime,
  pm.cont_no || LEFT(pm.cont_yymm, 4) AS policy_key
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pm
JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_product_incremental_id AS p
  ON p.policy_key = pm.cont_no || LEFT(pm.cont_yymm, 4)
"""), ['policy_number', 'application_id', 'updated_date_policy_master', 'plan_id', 'cont_no', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'policy_key'])
    df_row13 = talend_schema(df_row13, [('policy_number', 'String'), ('application_id', 'String'), ('updated_date_policy_master', 'Date'), ('plan_id', 'String'), ('cont_no', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('policy_key', 'String')])
    globalMap["tDBInput_9_NB_LINE"] = df_row13.count()
    # --- tMap tMap_5
    _m = df_row13.alias('row13')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.plan_id")).eqNullSafe(F.col("row14.plan_id")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.cont_no")).eqNullSafe(F.col("row18.cont_no")), 'left')
    _lk = df_row25.alias('row25')
    _lk = dedupe_lookup(_lk, ['policy_key'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.policy_key")).eqNullSafe(F.col("row25.policy_key")), 'left')
    _lk = df_row26.alias('row26')
    _lk = dedupe_lookup(_lk, ['policy_key'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.policy_key")).eqNullSafe(F.col("row26.policy_key")), 'left')
    _m = _m.withColumn("__var_policy_number_flg", F.when(ISNULL(F.col("row13.policy_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_number_mess", F.when((F.col("__var_policy_number_flg") == F.lit(False)), F.lit('policy_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((F.col("__var_policy_number_flg") == F.lit(True)), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", F.when((F.col("__var_policy_number_mess") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.lit(' ; '), F.col("__var_policy_number_mess")), F.lit(' is null'))))
    _m = _m.withColumn("__var_flg", F.when(F.col("__var_rejection_reason").contains(F.lit('is null')), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", F.when((F.col("__var_policy_number_mess") == F.lit('')), F.lit('')).otherwise(F.col("__var_policy_number_mess")))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_update_incremental = _m.filter(F.col("__var_identifier")).select(
    F.col("row13.policy_number").alias('policy_number'),
    F.col("row13.application_id").alias('application_id'),
    F.col("row13.updated_date_policy_master").alias('updated_date_policy_master'),
    F.col("row14.adultcovered").alias('adultcovered'),
    F.col("row14.childcovered").alias('childcovered'),
    F.col("row14.name_of_the_product").alias('name_of_the_product'),
    F.col("row14.card_type_variant").alias('card_type_variant'),
    F.col("row14.pa_limit").alias('pa_limit'),
    F.col("row14.product_name_desc").alias('product_name_desc'),
    F.col("row14.plan_id").alias('plan_id'),
    F.col("row14.plan_limit").alias('plan_limit'),
    F.col("row14.ci_limit").alias('ci_limit'),
    F.col("row14.floater_limit").alias('floater_limit'),
    F.col("row14.corp_floater_limit").alias('corp_floater_limit'),
    F.col("row14.plan_type").alias('plan_type'),
    F.col("row14.si_type").alias('si_type'),
    F.col("row14.preexist_wait_period").alias('preexist_wait_period'),
    F.col("row14.product_code").alias('product_code'),
    F.col("row14.plan_variant").alias('plan_variant'),
    F.col("row14.product_version").alias('product_version'),
    F.col("row14.product_name").alias('product_name'),
    F.lit('no').alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row14.roomcategory").alias('roomcategory'),
    F.col("row13.create_datetime_src").alias('create_datetime_src'),
    F.col("row13.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row13.replicationdatetime").alias('replicationdatetime'),
    F.col("row14.GL_PRODUCT").alias('product_gl'),
    F.col("row14.NO_CLAIM_WAIT_PERIOD").alias('waitingperiod'),
    F.col("row14.MATERNITY").alias('maternity'),
    F.col("row18.ACH_SI_STATUS").alias('si_mandate'),
    F.col("row14.ZONE").alias('sales_zone'),
    F.col("row14.deduct_amount").alias('deduct_amount'),
    F.col("row14.deduct_amount_d").alias('deduct_amount_d'),
    F.col("row14.network_category").alias('network_category'),
    F.col("row14.cover_type_desc").alias('cover_type_desc'),
    F.col("row14.line_of_business").alias('line_of_business'),
    F.col("row25.total_acc_ncb_amt").alias('total_acc_ncb_amt'),
    F.col("row25.sg_amt").alias('sg_amt'),
    F.col("row25.maagic_booster_amt").alias('maagic_booster_amt'),
    F.col("row26.total_acc_loyalty").alias('total_acc_loyalty')
)
    df_copyOfmandatory_rejected_flow = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flg") == F.lit(True)))).select(
    TRIM(F.col("__var_rejection_reason")).alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row13.policy_number").alias('policy_number')
)
    # --- tWriteJSONField tWriteJSONField_2 (mandatory_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row16 = write_json_field(df_copyOfmandatory_rejected_flow, 'root', root_tag='rootTag', remove_root=False, elements=[('policy_number', 'policy_number', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('policy_number', 'policy_number')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'policy_number'])
    # --- tMap tMap_6
    _m = df_row16.alias('row16')
    df_copyOfout1_0 = _m.select(
    F.col("row16.rejection_id").alias('rejection_id'),
    F.lit(context.target_table_name).alias('source_table'),
    F.col("row16.source_field").alias('source_field'),
    F.col("row16.root").alias('rejected_record'),
    F.col("row16.rejection_reason").alias('rejection_reason'),
    F.lit('policy_product_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_12 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout1_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_9 (policy_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_update_incremental.select(F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("updated_date_policy_master").alias("updated_date_policy_master"), F.col("adultcovered").alias("adultcovered"), F.col("childcovered").alias("childcovered"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("card_type_variant").alias("card_type_variant"), F.col("pa_limit").alias("pa_limit"), F.col("product_name_desc").alias("product_name_desc"), F.col("plan_id").alias("plan_id"), F.col("plan_limit").alias("plan_limit"), F.col("ci_limit").alias("ci_limit"), F.col("floater_limit").alias("floater_limit"), F.col("corp_floater_limit").alias("corp_floater_limit"), F.col("plan_type").alias("plan_type"), F.col("si_type").alias("si_type"), F.col("preexist_wait_period").alias("preexist_wait_period"), F.col("product_code").alias("product_code"), F.col("plan_variant").alias("plan_variant"), F.col("product_version").alias("product_version"), F.col("product_name").alias("product_name"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("roomcategory").alias("roomcategory"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("product_gl").alias("product_gl"), F.col("waitingperiod").alias("waitingperiod"), F.col("maternity").alias("maternity"), F.col("si_mandate").alias("si_mandate"), F.col("sales_zone").alias("sales_zone"), F.col("deduct_amount").alias("deduct_amount"), F.col("deduct_amount_d").alias("deduct_amount_d"), F.col("network_category").alias("network_category"), F.col("cover_type_desc").alias("cover_type_desc"), F.col("line_of_business").alias("line_of_business"), F.col("total_acc_ncb_amt").alias("total_acc_ncb_amt"), F.col("sg_amt").alias("sg_amt"), F.col("maagic_booster_amt").alias("maagic_booster_amt"), F.col("total_acc_loyalty").alias("total_acc_loyalty")), _t, 'UPDATE_OR_INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tJava_14()  # SUBJOB_OK tDBInput_9 -> tJava_14

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_12_NB_LINE_INSERTED') > 0):  # RunIf tJava_14 -> tDBInput_11
        sj_tDBInput_11()
    sj_tDBInput_13()  # SUBJOB_OK tJava_14 -> tDBInput_13

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_11
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row15 = by_position(read_sql(f"""
SELECT
  ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '') AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row15 = talend_schema(df_row15, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row15.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row15 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_12_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_11 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_9_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_3_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_13():
    """Talend subjob starting at tDBInput_13."""
    globalMap["__current_component"] = 'tDBInput_13'
    # --- tPostgresqlInput tDBInput_13 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  policy_number
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.source_table_name}`
WHERE
  source_application = 'MAXIMUS'
  AND is_master_policy = 'N'
  AND deletion_status = 'Y'
  AND (
    upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['policy_number'])
    df_row8 = talend_schema(df_row8, [('policy_number', 'String')])
    # --- tMap tMap_3
    _m = df_row8.alias('row8')
    df_out2 = _m.select(
    F.col("row8.policy_number").alias('policy_number'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_11 (policy_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("policy_number").alias("policy_number"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2 (policy_product_hist)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.hist_table_name}` (
  policy_number,
  application_id,
  adultcovered,
  childcovered,
  name_of_the_product,
  card_type_variant,
  pa_limit,
  product_name_desc,
  plan_id,
  plan_limit,
  ci_limit,
  floater_limit,
  corp_floater_limit,
  plan_type,
  si_type,
  preexist_wait_period,
  product_code,
  product_version,
  product_name,
  policy_score,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  updated_date_policy_master,
  plan_variant,
  roomcategory,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  product_gl,
  waitingperiod,
  maternity,
  sales_zone,
  si_mandate,
  si_type_new_temp,
  deduct_amount,
  deduct_amount_d,
  network_category,
  cover_type_desc,
  line_of_business
)
SELECT
  policy_number,
  application_id,
  adultcovered,
  childcovered,
  name_of_the_product,
  card_type_variant,
  pa_limit,
  product_name_desc,
  plan_id,
  plan_limit,
  ci_limit,
  floater_limit,
  corp_floater_limit,
  plan_type,
  si_type,
  preexist_wait_period,
  product_code,
  product_version,
  product_name,
  policy_score,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  updated_date_policy_master,
  plan_variant,
  roomcategory,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  product_gl,
  waitingperiod,
  maternity,
  sales_zone,
  si_mandate,
  si_type_new_temp,
  deduct_amount,
  deduct_amount_d,
  network_category,
  cover_type_desc,
  line_of_business
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  source_application = 'maximus' AND last_updated_date_and_time > '{context.last_load_date}'
""")

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('The job has failed due to a connection error', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('The job has failed due to a connection error', 4)

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('The job has failed due to a connection error', 4)

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (BT_PLAN)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row19 = by_position(read_sql(f"""
SELECT DISTINCT
  a.`PLAN_ID` AS plan_id
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN AS a
WHERE
  `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR `UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
"""), ['plan_id'])
    df_row19 = talend_schema(df_row19, [('plan_id', 'String')])
    # --- tPostgresqlOutput tDBOutput_3 (plan_lookup)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.policy_product_lookup_maximus"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row19.select(F.col("plan_id").alias("plan_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    sj_tDBInput_14()  # SUBJOB_OK tDBInput_5 -> tDBInput_14

def sj_tDBInput_14():
    """Talend subjob starting at tDBInput_14."""
    globalMap["__current_component"] = 'tDBInput_14'
    # --- tPostgresqlInput tDBInput_14 (policy_master)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row21 = by_position(read_sql(f"""
SELECT
  cont_no || LEFT(cont_yymm, 4) AS policy_key
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'MAXIMUS'
  AND is_master_policy = 'N'
  AND (
    upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR plan_id IN (
      SELECT
        plan_id
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_product_lookup_maximus
    )
  )
"""), ['policy_key'])
    df_row21 = talend_schema(df_row21, [('policy_key', 'String')])
    # --- tPostgresqlInput tDBInput_15 (MAXIMUS)
    df_row22 = by_position(read_sql(f"""
SELECT DISTINCT
  cont_no || LEFT(CAST(cont_yymm AS STRING), 4) AS policy_key
FROM (
  SELECT
    `CONT_NO` AS cont_no,
    `CONT_YYMM` AS cont_yymm
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_NO_CLAIM_BONUS
  WHERE
    `CONT_YYMM` IS NOT NULL AND `UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  UNION ALL
  SELECT
    `CONT_NO` AS cont_no,
    `CONT_YYMM` AS cont_yymm
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONT_INCREASED_SI
  WHERE
    `CONT_YYMM` IS NOT NULL AND `UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
) AS ab
"""), ['policy_key'])
    df_row22 = talend_schema(df_row22, [('policy_key', 'String')])
    # --- tUnite tUnite_1
    df_row23 = df_row21.select(['policy_key']).unionByName(df_row22.select(['policy_key']))
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_row23, ['policy_key'], case_sensitive=False)
    df_row24 = _uniq
    # --- tMap tMap_7
    _m = df_row24.alias('row24')
    df_out3 = _m.select(
    F.col("row24.policy_key").alias('policy_key')
)
    df_datalake = _m.select(
    F.col("row24.policy_key").alias('policy_key')
)
    # --- tPostgresqlOutput tDBOutput_13 (ods)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.policy_product_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out3.select(F.col("policy_key").alias("policy_key")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_13_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_14 (datalake)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.policy_product_incremental_id"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_datalake.select(F.col("policy_key").alias("policy_key")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_14_" + _k] = _v
    sj_tDBInput_9()  # SUBJOB_OK tDBInput_14 -> tDBInput_9

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    # --- tPostgresqlConnection tDBConnection_2 (stg_log_db)
    # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBInput_7()  # SUBJOB_OK tDBConnection_2 -> tDBInput_7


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
