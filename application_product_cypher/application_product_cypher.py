# Databricks notebook source
# Translated from Talend job application_product_cypher 0.7 (application_product_cypher/process/application_product_cypher_0.7.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'application_product_cypher'
CONTEXT_TYPES = {'endtime': 'Date',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_system2': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'dbclass': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'max_rejection_id': 'Integer',
 'last_load_date': 'String',
 'flag': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'sourcedbmainschema3': 'String',
 'last_load_date2': 'String',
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
 'targetdbserver': 'String',
 'toemail': 'String',
 'last_load_date3': 'String',
 'sourcedbmainschema4': 'String',
 'source_system3': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'incremental_day_count': 'Integer',
 'incremental_end_datetime': 'String',
 'environment': 'String'}
CONTEXT_DEFAULTS = {'endtime': None,
 'load_from_date': '1/1/1900 0:00',
 'source_system': 'WDMS',
 'source_system2': 'cur_sales',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'WDMS',
 'sourcedbmainschema2': 'cur_sales',
 'dbclass': None,
 'table_name': None,
 'target_table_name': 'application_product_cypher',
 'max_rejection_id': None,
 'last_load_date': None,
 'flag': None,
 'rejection_reason': None,
 'rejected_count': None,
 'sourcedbmainschema3': 'MAXIMUS',
 'last_load_date2': None,
 'dayscount': None,
 'enddateload': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'last_load_date3': None,
 'sourcedbmainschema4': 'CYPHER',
 'source_system3': 'CYPHER',
 'config_file_path': '"/home/nivanewbi/context_application_product_preprod.csv"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs_prod',
 'rejected_records_table': 'rejected_records',
 'incremental_day_count': '1',
 'incremental_end_datetime': None,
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
    context.source_table_name = 'cypher_merged_tbl'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_2()  # COMPONENT_OK tJava_1 -> tDBConnection_2
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_ods_cur_sales)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_3 -> tJava_4
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_4 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    # --- tPostgresqlClose tDBClose_1 (postgre_stg_cypher)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_1 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (postgre_ods_cur_sales)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_8()  # COMPONENT_OK tJava_6 -> tDBInput_8
    sj_tJava_7()  # SUBJOB_OK tJava_6 -> tJava_7

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1
    sj_tJava_9()  # SUBJOB_OK tJava_7 -> tJava_9

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_9()  # COMPONENT_OK tJava_8 -> tDBInput_9

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system3, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    sj_tJava_8()  # COMPONENT_OK tDBOutput_1 -> tJava_8

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_8 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row8 = by_position(read_sql(f"""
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
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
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

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_9 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row12 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
"""), ['max_id'])
    df_row12 = talend_schema(df_row12, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_2 (max_rejection_id)
    _rows_out = []
    for _r in df_row12.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row12 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_2
    sj_tJava_15()  # SUBJOB_OK tJava_10 -> tJava_15

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row4 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system3, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row4.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_12 -> tFixedFlowInput_3
    sj_tJava_10()  # SUBJOB_OK tJava_12 -> tJava_10

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_13 -> tDBInput_1
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_13 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_5_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_8_NB_LINE_INSERTED') + globalMap.get('tDBOutput_7_NB_LINE_INSERTED')) > 0):  # RunIf tJava_3 -> tDBInput_5
        sj_tDBInput_5()

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row15 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN COUNT(rejection_reason) = 0
    THEN NULL
    ELSE ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '')
  END AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row15 = talend_schema(df_row15, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row15.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row15 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = (globalMap.get('tDBOutput_8_NB_LINE_INSERTED') + globalMap.get('tDBOutput_7_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_2()  # SUBJOB_OK tDBInput_5 -> tSendMail_2

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_15 -> tJava_3
        sj_tJava_3()
    if context.incrementalload:  # RunIf tJava_15 -> tJava_16
        sj_tJava_16()

def sj_tJava_16():
    """Talend subjob starting at tJava_16."""
    globalMap["__current_component"] = 'tJava_16'
    # --- tJava tJava_16
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_10_NB_LINE_INSERTED') + globalMap.get('tDBOutput_11_NB_LINE_INSERTED')) > 0):  # RunIf tJava_16 -> tDBInput_6
        sj_tDBInput_6()

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row16 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN COUNT(rejection_reason) = 0
    THEN NULL
    ELSE ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '')
  END AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row16 = talend_schema(df_row16, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_7
    _rows_out = []
    for _r in df_row16.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row16 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = (globalMap.get('tDBOutput_10_NB_LINE_INSERTED') + globalMap.get('tDBOutput_11_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_6 -> tSendMail_5

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Data Load Notification - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_1_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_5_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Data Load Notification - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_2_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_9_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_9 -> tJava_13
        sj_tJava_13()
    if context.incrementalload:  # RunIf tJava_9 -> tJava_11
        sj_tJava_11()
    sj_tJava_5()  # SUBJOB_OK tJava_9 -> tJava_5

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_stg_cypher)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # SUBJOB_ERROR tDBConnection_2 -> tJava_2
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (cypher_merged_tbl)
    df_row23 = by_position(read_sql(f"""
SELECT
  pivotal_appid AS application_id,
  application_number,
  plan_id AS plan_id,
  plan_description AS name_of_the_product,
  NULL AS dm_rider,
  NULL AS product_desc,
  NULL AS room_rent,
  NULL AS product_genre,
  NULL AS payment_frequency,
  loan_tenure AS policy_tenure,
  NULL AS tiered_network_type,
  NULL AS ped_flag,
  member_dob,
  CASE
    WHEN member_dob_flg = 0
    THEN NULL
    ELSE (
      CASE
        WHEN CAST(CURRENT_TIMESTAMP() - INTERVAL '1' DAY AS TIMESTAMP) >= CAST(member_dob AS TIMESTAMP)
        THEN YEAR(CAST(CURRENT_TIMESTAMP() - INTERVAL '1' DAY AS TIMESTAMP)) - YEAR(CAST(member_dob AS TIMESTAMP)) - CASE
          WHEN DATE_FORMAT(CAST(CURRENT_TIMESTAMP() - INTERVAL '1' DAY AS TIMESTAMP), 'MMddHHmmss') < DATE_FORMAT(CAST(member_dob AS TIMESTAMP), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(CAST(member_dob AS TIMESTAMP)) - YEAR(CAST(CURRENT_TIMESTAMP() - INTERVAL '1' DAY AS TIMESTAMP)) - CASE
            WHEN DATE_FORMAT(CAST(member_dob AS TIMESTAMP), 'MMddHHmmss') < DATE_FORMAT(CAST(CURRENT_TIMESTAMP() - INTERVAL '1' DAY AS TIMESTAMP), 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    )
  END AS proposor_age,
  NULL AS si_mandate,
  is_renewalsignup AS mandate_type,
  NULL AS eldest_member_age,
  NULL AS product_code,
  NULL AS individual_sum_insured,
  product_type,
  NULL AS floater_sum_insured,
  policy_inception_date AS policy_inception_date,
  NULL AS mandate_flag,
  contract_description AS contract_description,
  CAST(contract_number AS INT) AS contract_number,
  goldloanrs AS goldloanrs,
  goldloanschemecode AS goldloanschemecode,
  loanagreementnolosno AS loanagreementnolosno, /* ,case when loan_disbursal_date_flg=0 then null else loan_disbursal_date end	loan_disbursal_date */
  loan_disbursal_date,
  remarks AS remarks,
  create_datetime_src AS create_datetime_src,
  upd_datetime_src AS upd_datetime_src,
  replicationdatetime AS replicationdatetime,
  NULL AS previous_policy_no,
  member_dob_flg,
  loan_disbursal_date_flg,
  source_application,
  gccsum_insured,
  ghisum_insured,
  gpasum_insured
FROM (
  SELECT
    pivotal_appid,
    application_number,
    plan_id,
    plan_description,
    loan_tenure,
    member_dob,
    product_type,
    policy_inception_date,
    contract_description,
    contract_number,
    CASE
      WHEN LENGTH(goldloanrs) < 1
      THEN NULL
      WHEN NOT REGEXP_LIKE(goldloanrs, '^-?([0-9]+[.]?[0-9]*|[.][0-9]+)$')
      THEN NULL
      ELSE goldloanrs
    END AS goldloanrs,
    goldloanschemecode,
    loanagreementnolosno,
    loan_disbursal_date,
    remarks,
    create_datetime_src,
    upd_datetime_src,
    replicationdatetime,
    is_renewalsignup,
    CASE
      WHEN member_dob LIKE '%-%'
      THEN 0
      WHEN LENGTH(member_dob) < 10
      THEN 0
      WHEN LENGTH(member_dob) > 10
      THEN 0
      WHEN CAST(LEFT(member_dob, LOCATE('/', member_dob) - 1) AS INT) > 12
      THEN 0
      ELSE 1
    END AS member_dob_flg,
    CASE
      WHEN loan_disbursal_date LIKE '%-%'
      THEN 0
      WHEN LENGTH(loan_disbursal_date) < 10
      THEN 0
      WHEN LENGTH(loan_disbursal_date) > 10
      THEN 0
      WHEN CAST(LEFT(loan_disbursal_date, LOCATE('/', loan_disbursal_date) - 1) AS INT) > 12
      THEN 0
      ELSE 1
    END AS loan_disbursal_date_flg,
    CASE
      WHEN CONCAT(COALESCE(partner_name, ''), COALESCE(schema_code, '')) IS NULL
      THEN 'Cypher NA'
      WHEN partner_name IS NULL
      THEN CONCAT('Cypher NA', COALESCE(schema_code, ''))
      WHEN schema_code IS NULL
      THEN CONCAT('Cypher', COALESCE(partner_name, ''), 'NA')
      ELSE CONCAT('Cypher', COALESCE(partner_name, ''), COALESCE(schema_code, ''))
    END AS source_application,
    ROW_NUMBER() OVER (
      PARTITION BY application_number, pivotal_appid
      ORDER BY create_datetime_src DESC NULLS FIRST
    ) AS rwn,
    CASE
      WHEN gccsum_insured IS NULL
      THEN NULL
      WHEN REGEXP_LIKE(gccsum_insured, '^[0-9]+(\\\\.[0-9]+)?$')
      THEN CAST(gccsum_insured AS DECIMAL)
      ELSE NULL
    END AS gccsum_insured,
    CASE
      WHEN ghisum_insured IS NULL
      THEN NULL
      WHEN REGEXP_LIKE(ghisum_insured, '^[0-9]+(\\\\.[0-9]+)?$')
      THEN CAST(ghisum_insured AS DECIMAL)
      ELSE NULL
    END AS ghisum_insured,
    CASE
      WHEN gpasum_insured IS NULL
      THEN NULL
      WHEN REGEXP_LIKE(gpasum_insured, '^[0-9]+(\\\\.[0-9]+)?$')
      THEN CAST(gpasum_insured AS DECIMAL)
      ELSE NULL
    END AS gpasum_insured
  FROM `nivabupa_{env}_cypher_catalog`.nivabupa_cypher_raw.cypher_merged_tbl
  WHERE
    member_relation = 'E'
    AND CAST(create_datetime_src AS DATE) >= '2020-04-01'
    AND application_number NOT LIKE 'API%'
    AND TRIM(application_number) <> ''
    AND CAST(create_datetime_src AS DATE) < CAST(CURRENT_TIMESTAMP() AS DATE)
) AS ab
WHERE
  rwn = 1 /* where 	pivotal_appid='50306200' and application_number='NB200200039547' */ /* limit 100 */
"""), ['application_id', 'application_number', 'plan_id', 'name_of_the_product', 'dm_rider', 'product_desc', 'room_rent', 'product_genre', 'payment_frequency', 'policy_tenure', 'tiered_network_type', 'ped_flag', 'member_dob', 'proposor_age', 'si_mandate', 'mandate_type', 'eldest_member_age', 'product_code', 'individual_sum_insured', 'product_type', 'floater_sum_insured', 'policy_inception_date', 'mandate_flag', 'contract_description', 'contract_number', 'goldloanrs', 'goldloanschemecode', 'loanagreementnolosno', 'loan_disbursal_date', 'remarks', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'previous_policy_no', 'member_dob_flg', 'loan_disbursal_date_flg', 'source_application', 'gccsum_insured', 'ghisum_insured', 'gpasum_insured'])
    df_row23 = talend_schema(df_row23, [('application_id', 'String'), ('application_number', 'String'), ('plan_id', 'String'), ('name_of_the_product', 'String'), ('dm_rider', 'String'), ('product_desc', 'String'), ('room_rent', 'String'), ('product_genre', 'String'), ('payment_frequency', 'String'), ('policy_tenure', 'String'), ('tiered_network_type', 'String'), ('ped_flag', 'String'), ('member_dob', 'String'), ('proposor_age', 'Integer'), ('si_mandate', 'String'), ('mandate_type', 'String'), ('eldest_member_age', 'Integer'), ('product_code', 'String'), ('individual_sum_insured', 'BigDecimal'), ('product_type', 'String'), ('floater_sum_insured', 'BigDecimal'), ('policy_inception_date', 'Date'), ('mandate_flag', 'String'), ('contract_description', 'String'), ('contract_number', 'Integer'), ('goldloanrs', 'BigDecimal'), ('goldloanschemecode', 'String'), ('loanagreementnolosno', 'String'), ('loan_disbursal_date', 'String'), ('remarks', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('previous_policy_no', 'String'), ('member_dob_flg', 'Integer'), ('loan_disbursal_date_flg', 'Integer'), ('source_application', 'String'), ('gccsum_insured', 'BigDecimal'), ('ghisum_insured', 'BigDecimal'), ('gpasum_insured', 'BigDecimal')])
    globalMap["tDBInput_1_NB_LINE"] = df_row23.count()
    # --- tMap tMap_6
    _m = df_row23.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row23')
    _m = sequence_when(_m, "__seq_out6_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.lit(True)) & F.coalesce(((F.col("row23.member_dob_flg") == F.lit(0)) | (F.col("row23.loan_disbursal_date_flg") == F.lit(0))), F.lit(False)), F.lit(None))  # Numeric.sequence, row by row
    df_row1 = _m.select(
    F.col("row23.application_id").alias('application_id'),
    F.col("row23.application_number").alias('application_number'),
    F.col("row23.plan_id").alias('plan_id'),
    F.col("row23.name_of_the_product").alias('name_of_the_product'),
    F.col("row23.dm_rider").alias('dm_rider'),
    F.col("row23.product_desc").alias('product_desc'),
    F.col("row23.room_rent").alias('room_rent'),
    F.col("row23.product_genre").alias('product_genre'),
    F.col("row23.payment_frequency").alias('payment_frequency'),
    F.col("row23.policy_tenure").alias('policy_tenure'),
    F.col("row23.tiered_network_type").alias('tiered_network_type'),
    F.col("row23.ped_flag").alias('ped_flag'),
    F.col("row23.member_dob").alias('member_dob'),
    F.col("row23.proposor_age").alias('proposor_age'),
    F.col("row23.si_mandate").alias('si_mandate'),
    F.col("row23.mandate_type").alias('mandate_type'),
    F.col("row23.eldest_member_age").alias('eldest_member_age'),
    F.col("row23.product_code").alias('product_code'),
    F.col("row23.individual_sum_insured").alias('individual_sum_insured'),
    F.col("row23.product_type").alias('product_type'),
    F.col("row23.floater_sum_insured").alias('floater_sum_insured'),
    F.col("row23.policy_inception_date").alias('policy_inception_date'),
    F.col("row23.mandate_flag").alias('mandate_flag'),
    F.col("row23.contract_description").alias('contract_description'),
    F.col("row23.contract_number").alias('contract_number'),
    F.col("row23.goldloanrs").alias('goldloanrs'),
    F.col("row23.goldloanschemecode").alias('goldloanschemecode'),
    F.col("row23.loanagreementnolosno").alias('loanagreementnolosno'),
    F.col("row23.loan_disbursal_date").alias('loan_disbursal_date'),
    F.col("row23.remarks").alias('remarks'),
    F.col("row23.create_datetime_src").alias('create_datetime_src'),
    F.col("row23.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row23.replicationdatetime").alias('replicationdatetime'),
    F.col("row23.previous_policy_no").alias('previous_policy_no'),
    F.col("row23.member_dob_flg").alias('member_dob_flg'),
    F.col("row23.loan_disbursal_date_flg").alias('loan_disbursal_date_flg'),
    F.col("row23.source_application").alias('source_application'),
    F.col("row23.gccsum_insured").alias('gccsum_insured'),
    F.col("row23.ghisum_insured").alias('ghisum_insured'),
    F.col("row23.gpasum_insured").alias('gpasum_insured')
)
    df_out6 = _m.filter(((F.col("row23.member_dob_flg") == F.lit(0)) | (F.col("row23.loan_disbursal_date_flg") == F.lit(0)))).select(
    F.col("row23.application_id").alias('application_id'),
    F.col("row23.application_number").alias('application_number'),
    F.col("row23.member_dob").alias('member_dob'),
    F.col("row23.loan_disbursal_date").alias('loan_disbursal_date'),
    F.when((F.col("row23.member_dob_flg") == F.lit(0)), F.lit('member_dob is invalid format')).otherwise(F.when((F.col("row23.loan_disbursal_date_flg") == F.lit(0)), F.lit('loan_disbursal_date is invalid format')).otherwise(F.lit(''))).alias('rejection_reason'),
    F.when((F.col("row23.member_dob_flg") == F.lit(0)), F.lit('member_dob_flg')).otherwise(F.when((F.col("row23.loan_disbursal_date_flg") == F.lit(0)), F.lit('loan_disbursal')).otherwise(F.lit(''))).alias('source_field'),
    F.col("__seq_out6_rejection_id").alias('rejection_id')
)
    # --- tMap tMap_1 (segregating_input)
    _m = df_row1.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row1')
    _m = _m.withColumn("__var_application_id_flg", F.when(ISNULL(F.col("row1.application_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_number_flg", F.when(ISNULL(F.col("row1.application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_id_msg", F.when((F.col("__var_application_id_flg") == F.lit(False)), F.lit('pivotal_appid')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_application_number_msg", F.when((F.col("__var_application_number_flg") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((F.col("__var_application_id_flg") == F.lit(True)) & (F.col("__var_application_number_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.when((F.col("__var_application_id_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_application_id_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_application_number_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_source_field", concat_java(F.when((F.col("__var_application_id_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_application_id_msg")), F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_application_number_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_out1 = _m.filter(F.col("__var_identifier")).select(
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.plan_id").alias('plan_id'),
    F.col("row1.name_of_the_product").alias('name_of_the_product'),
    F.col("row1.dm_rider").alias('dm_rider'),
    F.col("row1.product_desc").alias('product_desc'),
    F.col("row1.room_rent").alias('room_rent'),
    F.col("row1.product_genre").alias('product_genre'),
    F.col("row1.payment_frequency").alias('payment_frequency'),
    F.col("row1.policy_tenure").alias('policy_tenure'),
    F.col("row1.tiered_network_type").alias('tiered_network_type'),
    F.col("row1.ped_flag").alias('ped_flag'),
    F.col("row1.proposor_age").alias('proposor_age'),
    F.col("row1.si_mandate").alias('si_mandate'),
    F.col("row1.mandate_type").alias('mandate_type'),
    F.col("row1.eldest_member_age").alias('eldest_member_age'),
    F.col("row1.product_code").alias('product_code'),
    F.col("row1.individual_sum_insured").alias('individual_sum_insured'),
    F.col("row1.product_type").alias('productype'),
    F.col("row1.floater_sum_insured").alias('floater_sum_insured'),
    F.col("row1.policy_inception_date").alias('policy_start_date'),
    F.col("row1.mandate_flag").alias('mandate_flag'),
    F.col("row1.contract_description").alias('contract_description'),
    F.col("row1.contract_number").alias('contract_number'),
    F.col("row1.goldloanrs").alias('gold_loan_rs'),
    F.col("row1.goldloanschemecode").alias('gold_loan_schema_code'),
    F.col("row1.loanagreementnolosno").alias('loan_agreement_nolosno'),
    F.when((F.col("row1.loan_disbursal_date_flg") == F.lit(0)), F.lit(None)).otherwise(F.when(ISNULL(F.col("row1.loan_disbursal_date")), F.lit(None)).otherwise(parseDate('MM/dd/yyyy', F.col("row1.loan_disbursal_date")))).alias('loan_disbursal_date'),
    F.col("row1.remarks").alias('remarks'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row1.previous_policy_no").alias('previous_policy_no'),
    UPCASE(F.col("row1.source_application")).alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.gccsum_insured").alias('gccsum_insured'),
    F.col("row1.ghisum_insured").alias('ghisum_insured'),
    F.col("row1.gpasum_insured").alias('gpasum_insured')
)
    df_mandatory_rejection = _m.filter((~F.col("__var_identifier"))).select(
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_number").alias('application_number'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tPostgresqlOutput tDBOutput_5 (application_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("plan_id").alias("plan_id"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("dm_rider").alias("dm_rider"), F.col("product_desc").alias("product_desc"), F.col("room_rent").alias("room_rent"), F.col("product_genre").alias("product_genre"), F.col("payment_frequency").alias("payment_frequency"), F.col("policy_tenure").alias("policy_tenure"), F.col("tiered_network_type").alias("tiered_network_type"), F.col("ped_flag").alias("ped_flag"), F.col("proposor_age").alias("proposor_age"), F.col("si_mandate").alias("si_mandate"), F.col("mandate_type").alias("mandate_type"), F.col("eldest_member_age").alias("eldest_member_age"), F.col("product_code").alias("product_code"), F.col("individual_sum_insured").alias("individual_sum_insured"), F.col("productype").alias("productype"), F.col("floater_sum_insured").alias("floater_sum_insured"), F.col("policy_start_date").alias("policy_start_date"), F.col("mandate_flag").alias("mandate_flag"), F.col("contract_description").alias("contract_description"), F.col("contract_number").alias("contract_number"), F.col("gold_loan_rs").alias("gold_loan_rs"), F.col("gold_loan_schema_code").alias("gold_loan_schema_code"), F.col("loan_agreement_nolosno").alias("loan_agreement_nolosno"), F.col("loan_disbursal_date").alias("loan_disbursal_date"), F.col("remarks").alias("remarks"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("previous_policy_no").alias("previous_policy_no"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("gccsum_insured").alias("gccsum_insured"), F.col("ghisum_insured").alias("ghisum_insured"), F.col("gpasum_insured").alias("gpasum_insured")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row2 = write_json_field(df_mandatory_rejection, 'root', root_tag='rootTag', remove_root=True, elements=[('application_id', 'application_id', True), ('application_number', 'application_number', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    F.col("row2.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row2.source_field").alias('source_field'),
    F.col("row2.root").alias('rejected_record'),
    F.col("row2.rejection_reason").alias('rejection_reason'),
    F.lit('application_product_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_7 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out2.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row7 = write_json_field(df_out6, 'root', root_tag='rootTag', remove_root=True, elements=[('application_id', 'application_id', True), ('application_number', 'application_number', False), ('member_dob', 'member_dob', False), ('loan_disbursal_date', 'loan_disbursal_date', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_5
    _m = df_row7.alias('row7')
    df_copyOfout2 = _m.select(
    F.col("row7.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row7.source_field").alias('source_field'),
    F.col("row7.root").alias('rejected_record'),
    F.col("row7.rejection_reason").alias('rejection_reason'),
    F.lit('application_product_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_8 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout2.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBInput_12():
    """Talend subjob starting at tDBInput_12."""
    globalMap["__current_component"] = 'tDBInput_12'
    # --- tPostgresqlInput tDBInput_12 (application_product)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row3 = by_position(read_sql(f"""
/* select max(\"upd_datetime_src\") last_load_date2 from \"{context.sourcedbmainschema4}\".\"cypher_merged_tbl\" */
/* where \"member_relation\"='E'	*/
SELECT
  MAX(`upd_datetime_src`) AS last_load_date2
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  `source_application` LIKE 'CYPHER%'
"""), ['last_load_date2'])
    df_row3 = talend_schema(df_row3, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_8
    _rows_out = []
    for _r in df_row3.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row3 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_11 -> tDBInput_2
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_11 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_9_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_9_NB_LINE_UPDATED')

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_12()  # COMPONENT_OK tJava_5 -> tDBInput_12
    sj_tJava_12()  # SUBJOB_OK tJava_5 -> tJava_12

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row5 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
    _m = df_row5.alias('row5')
    df_copyOfout1 = _m.select(
    F.col("row5.moment").alias('moment'),
    F.col("row5.pid").alias('pid'),
    F.col("row5.root_pid").alias('root_pid'),
    F.col("row5.father_pid").alias('father_pid'),
    F.col("row5.project").alias('project'),
    F.col("row5.job").alias('job'),
    F.col("row5.context").alias('context'),
    F.col("row5.priority").alias('priority'),
    F.col("row5.type").alias('type'),
    F.col("row5.origin").alias('origin'),
    F.col("row5.message").alias('message'),
    F.col("row5.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row5.moment").alias('moment'),
    F.col("row5.job").alias('job_name'),
    F.col("row5.message").alias('message'),
    F.col("row5.root_pid").alias('root_pid')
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
    F.lit(context.source_system2).alias('sourcesystem'),
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_12
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tJavaRow tJavaRow_3
    row5 = single_row(df_row5)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row5['message']
        job_name = row5['job']
        error_time = row5['moment']
        root_pid = row5['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row17 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_4
    for _r in df_row17.collect():  # Talend sends one mail per incoming row
        row17 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (cypher_merged_tbl)
    df_row6 = by_position(read_sql(f"""
SELECT
  pivotal_appid AS application_id,
  application_number,
  plan_id AS plan_id,
  plan_description AS name_of_the_product,
  NULL AS dm_rider,
  NULL AS product_desc,
  NULL AS room_rent,
  NULL AS product_genre,
  NULL AS payment_frequency,
  loan_tenure AS policy_tenure,
  NULL AS tiered_network_type,
  NULL AS ped_flag,
  member_dob,
  CASE
    WHEN member_dob_flg = 0
    THEN NULL
    ELSE (
      CASE
        WHEN CAST(CURRENT_TIMESTAMP() - INTERVAL '1' DAY AS TIMESTAMP) >= CAST(member_dob AS TIMESTAMP)
        THEN YEAR(CAST(CURRENT_TIMESTAMP() - INTERVAL '1' DAY AS TIMESTAMP)) - YEAR(CAST(member_dob AS TIMESTAMP)) - CASE
          WHEN DATE_FORMAT(CAST(CURRENT_TIMESTAMP() - INTERVAL '1' DAY AS TIMESTAMP), 'MMddHHmmss') < DATE_FORMAT(CAST(member_dob AS TIMESTAMP), 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(CAST(member_dob AS TIMESTAMP)) - YEAR(CAST(CURRENT_TIMESTAMP() - INTERVAL '1' DAY AS TIMESTAMP)) - CASE
            WHEN DATE_FORMAT(CAST(member_dob AS TIMESTAMP), 'MMddHHmmss') < DATE_FORMAT(CAST(CURRENT_TIMESTAMP() - INTERVAL '1' DAY AS TIMESTAMP), 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    )
  END AS proposor_age,
  NULL AS si_mandate,
  is_renewalsignup AS mandate_type,
  NULL AS eldest_member_age,
  NULL AS product_code,
  NULL AS individual_sum_insured,
  product_type,
  NULL AS floater_sum_insured,
  policy_inception_date AS policy_inception_date,
  NULL AS mandate_flag,
  contract_description AS contract_description,
  CAST(contract_number AS INT) AS contract_number,
  goldloanrs AS goldloanrs,
  goldloanschemecode AS goldloanschemecode,
  loanagreementnolosno AS loanagreementnolosno, /* ,case when loan_disbursal_date_flg=0 then null else loan_disbursal_date end	loan_disbursal_date */
  loan_disbursal_date,
  remarks AS remarks,
  create_datetime_src AS create_datetime_src,
  upd_datetime_src AS upd_datetime_src,
  replicationdatetime AS replicationdatetime,
  NULL AS previous_policy_no,
  member_dob_flg,
  loan_disbursal_date_flg,
  source_application,
  gccsum_insured,
  ghisum_insured,
  gpasum_insured
FROM (
  SELECT
    pivotal_appid,
    application_number,
    plan_id,
    plan_description,
    loan_tenure,
    member_dob,
    product_type,
    policy_inception_date,
    contract_description,
    contract_number,
    CASE
      WHEN LENGTH(goldloanrs) < 1
      THEN NULL
      WHEN NOT REGEXP_LIKE(goldloanrs, '^-?([0-9]+[.]?[0-9]*|[.][0-9]+)$')
      THEN NULL
      ELSE goldloanrs
    END AS goldloanrs,
    goldloanschemecode,
    loanagreementnolosno,
    loan_disbursal_date,
    remarks,
    create_datetime_src,
    upd_datetime_src,
    replicationdatetime,
    is_renewalsignup,
    CASE
      WHEN member_dob LIKE '%-%'
      THEN 0
      WHEN LENGTH(member_dob) < 10
      THEN 0
      WHEN LENGTH(member_dob) > 10
      THEN 0
      WHEN CAST(LEFT(member_dob, LOCATE('/', member_dob) - 1) AS INT) > 12
      THEN 0
      ELSE 1
    END AS member_dob_flg,
    CASE
      WHEN loan_disbursal_date LIKE '%-%'
      THEN 0
      WHEN LENGTH(loan_disbursal_date) < 10
      THEN 0
      WHEN LENGTH(loan_disbursal_date) > 10
      THEN 0
      WHEN CAST(LEFT(loan_disbursal_date, LOCATE('/', loan_disbursal_date) - 1) AS INT) > 12
      THEN 0
      ELSE 1
    END AS loan_disbursal_date_flg,
    CASE
      WHEN CONCAT(COALESCE(partner_name, ''), COALESCE(schema_code, '')) IS NULL
      THEN 'Cypher NA'
      WHEN partner_name IS NULL
      THEN CONCAT('Cypher NA', COALESCE(schema_code, ''))
      WHEN schema_code IS NULL
      THEN CONCAT('Cypher', COALESCE(partner_name, ''), 'NA')
      ELSE CONCAT('Cypher', COALESCE(partner_name, ''), COALESCE(schema_code, ''))
    END AS source_application,
    ROW_NUMBER() OVER (
      PARTITION BY application_number, pivotal_appid
      ORDER BY create_datetime_src DESC NULLS FIRST
    ) AS rwn,
    CASE
      WHEN gccsum_insured IS NULL
      THEN NULL
      WHEN REGEXP_LIKE(gccsum_insured, '^[0-9]+(\\\\.[0-9]+)?$')
      THEN CAST(gccsum_insured AS DECIMAL)
      ELSE NULL
    END AS gccsum_insured,
    CASE
      WHEN ghisum_insured IS NULL
      THEN NULL
      WHEN REGEXP_LIKE(ghisum_insured, '^[0-9]+(\\\\.[0-9]+)?$')
      THEN CAST(ghisum_insured AS DECIMAL)
      ELSE NULL
    END AS ghisum_insured,
    CASE
      WHEN gpasum_insured IS NULL
      THEN NULL
      WHEN REGEXP_LIKE(gpasum_insured, '^[0-9]+(\\\\.[0-9]+)?$')
      THEN CAST(gpasum_insured AS DECIMAL)
      ELSE NULL
    END AS gpasum_insured
  FROM `nivabupa_{env}_cypher_catalog`.nivabupa_cypher_raw.cypher_merged_tbl
  WHERE
    member_relation = 'E'
    AND application_number NOT LIKE 'API%'
    AND TRIM(application_number) <> ''
    AND (
      `upd_datetime_src` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR `replicationdatetime` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR `creation_date_and_time` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
) AS ab
WHERE
  rwn = 1
"""), ['application_id', 'application_number', 'plan_id', 'name_of_the_product', 'dm_rider', 'product_desc', 'room_rent', 'product_genre', 'payment_frequency', 'policy_tenure', 'tiered_network_type', 'ped_flag', 'member_dob', 'proposor_age', 'si_mandate', 'mandate_type', 'eldest_member_age', 'product_code', 'individual_sum_insured', 'product_type', 'floater_sum_insured', 'policy_inception_date', 'mandate_flag', 'contract_description', 'contract_number', 'goldloanrs', 'goldloanschemecode', 'loanagreementnolosno', 'loan_disbursal_date', 'remarks', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'previous_policy_no', 'member_dob_flg', 'loan_disbursal_date_flg', 'source_application', 'gccsum_insured', 'ghisum_insured', 'gpasum_insured'])
    df_row6 = talend_schema(df_row6, [('application_id', 'String'), ('application_number', 'String'), ('plan_id', 'String'), ('name_of_the_product', 'String'), ('dm_rider', 'String'), ('product_desc', 'String'), ('room_rent', 'String'), ('product_genre', 'String'), ('payment_frequency', 'String'), ('policy_tenure', 'String'), ('tiered_network_type', 'String'), ('ped_flag', 'String'), ('member_dob', 'String'), ('proposor_age', 'Integer'), ('si_mandate', 'String'), ('mandate_type', 'String'), ('eldest_member_age', 'Integer'), ('product_code', 'String'), ('individual_sum_insured', 'BigDecimal'), ('product_type', 'String'), ('floater_sum_insured', 'BigDecimal'), ('policy_inception_date', 'Date'), ('mandate_flag', 'String'), ('contract_description', 'String'), ('contract_number', 'Integer'), ('goldloanrs', 'BigDecimal'), ('goldloanschemecode', 'String'), ('loanagreementnolosno', 'String'), ('loan_disbursal_date', 'String'), ('remarks', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('previous_policy_no', 'String'), ('member_dob_flg', 'Integer'), ('loan_disbursal_date_flg', 'Integer'), ('source_application', 'String'), ('gccsum_insured', 'BigDecimal'), ('ghisum_insured', 'BigDecimal'), ('gpasum_insured', 'BigDecimal')])
    globalMap["tDBInput_2_NB_LINE"] = df_row6.count()
    # --- tMap tMap_4
    _m = df_row6.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row6')
    _m = sequence_when(_m, "__seq_copyOfout6_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.lit(True)) & F.coalesce(((F.col("row6.member_dob_flg") == F.lit(0)) | (F.col("row6.loan_disbursal_date_flg") == F.lit(0))), F.lit(False)), F.lit(None))  # Numeric.sequence, row by row
    df_copyOfrow1 = _m.select(
    F.col("row6.application_id").alias('application_id'),
    F.col("row6.application_number").alias('application_number'),
    F.col("row6.plan_id").alias('plan_id'),
    F.col("row6.name_of_the_product").alias('name_of_the_product'),
    F.col("row6.dm_rider").alias('dm_rider'),
    F.col("row6.product_desc").alias('product_desc'),
    F.col("row6.room_rent").alias('room_rent'),
    F.col("row6.product_genre").alias('product_genre'),
    F.col("row6.payment_frequency").alias('payment_frequency'),
    F.col("row6.policy_tenure").alias('policy_tenure'),
    F.col("row6.tiered_network_type").alias('tiered_network_type'),
    F.col("row6.ped_flag").alias('ped_flag'),
    F.col("row6.member_dob").alias('member_dob'),
    F.col("row6.proposor_age").alias('proposor_age'),
    F.col("row6.si_mandate").alias('si_mandate'),
    F.col("row6.mandate_type").alias('mandate_type'),
    F.col("row6.eldest_member_age").alias('eldest_member_age'),
    F.col("row6.product_code").alias('product_code'),
    F.col("row6.individual_sum_insured").alias('individual_sum_insured'),
    F.col("row6.product_type").alias('product_type'),
    F.col("row6.floater_sum_insured").alias('floater_sum_insured'),
    F.col("row6.policy_inception_date").alias('policy_inception_date'),
    F.col("row6.mandate_flag").alias('mandate_flag'),
    F.col("row6.contract_description").alias('contract_description'),
    F.col("row6.contract_number").alias('contract_number'),
    F.col("row6.goldloanrs").alias('goldloanrs'),
    F.col("row6.goldloanschemecode").alias('goldloanschemecode'),
    F.col("row6.loanagreementnolosno").alias('loanagreementnolosno'),
    F.col("row6.loan_disbursal_date").alias('loan_disbursal_date'),
    F.col("row6.remarks").alias('remarks'),
    F.col("row6.create_datetime_src").alias('create_datetime_src'),
    F.col("row6.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row6.replicationdatetime").alias('replicationdatetime'),
    F.col("row6.previous_policy_no").alias('previous_policy_no'),
    F.col("row6.member_dob_flg").alias('member_dob_flg'),
    F.col("row6.loan_disbursal_date_flg").alias('loan_disbursal_date_flg'),
    F.col("row6.source_application").alias('source_application'),
    F.col("row6.gccsum_insured").alias('gccsum_insured'),
    F.col("row6.ghisum_insured").alias('ghisum_insured'),
    F.col("row6.gpasum_insured").alias('gpasum_insured')
)
    df_copyOfout6 = _m.filter(((F.col("row6.member_dob_flg") == F.lit(0)) | (F.col("row6.loan_disbursal_date_flg") == F.lit(0)))).select(
    F.col("row6.application_id").alias('application_id'),
    F.col("row6.application_number").alias('application_number'),
    F.col("row6.member_dob").alias('member_dob'),
    F.col("row6.loan_disbursal_date").alias('loan_disbursal_date'),
    F.when((F.col("row6.member_dob_flg") == F.lit(0)), F.lit('member_dob is invalid format')).otherwise(F.when((F.col("row6.loan_disbursal_date_flg") == F.lit(0)), F.lit('loan_disbursal_date is invalid format')).otherwise(F.lit(''))).alias('rejection_reason'),
    F.when((F.col("row6.member_dob_flg") == F.lit(0)), F.lit('member_dob_flg')).otherwise(F.when((F.col("row6.loan_disbursal_date_flg") == F.lit(0)), F.lit('loan_disbursal')).otherwise(F.lit(''))).alias('source_field'),
    F.col("__seq_copyOfout6_rejection_id").alias('rejection_id')
)
    # --- tMap tMap_7 (segregating_input)
    _m = df_copyOfrow1.withColumn("__flow_order", F.monotonically_increasing_id()).alias('copyOfrow1')
    _m = _m.withColumn("__var_application_id_flg", F.when(ISNULL(F.col("copyOfrow1.application_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_number_flg", F.when(ISNULL(F.col("copyOfrow1.application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_id_msg", F.when((F.col("__var_application_id_flg") == F.lit(False)), F.lit('pivotal_appid')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_application_number_msg", F.when((F.col("__var_application_number_flg") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((F.col("__var_application_id_flg") == F.lit(True)) & (F.col("__var_application_number_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.when((F.col("__var_application_id_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_application_id_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_application_number_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_source_field", concat_java(F.when((F.col("__var_application_id_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_application_id_msg")), F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_application_number_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_copyOfout1_0 = _m.filter(F.col("__var_identifier")).select(
    F.col("copyOfrow1.application_id").alias('application_id'),
    F.col("copyOfrow1.application_number").alias('application_number'),
    F.col("copyOfrow1.plan_id").alias('plan_id'),
    F.col("copyOfrow1.name_of_the_product").alias('name_of_the_product'),
    F.col("copyOfrow1.dm_rider").alias('dm_rider'),
    F.col("copyOfrow1.product_desc").alias('product_desc'),
    F.col("copyOfrow1.room_rent").alias('room_rent'),
    F.col("copyOfrow1.product_genre").alias('product_genre'),
    F.col("copyOfrow1.payment_frequency").alias('payment_frequency'),
    F.col("copyOfrow1.policy_tenure").alias('policy_tenure'),
    F.col("copyOfrow1.tiered_network_type").alias('tiered_network_type'),
    F.col("copyOfrow1.ped_flag").alias('ped_flag'),
    F.col("copyOfrow1.proposor_age").alias('proposor_age'),
    F.col("copyOfrow1.si_mandate").alias('si_mandate'),
    F.col("copyOfrow1.mandate_type").alias('mandate_type'),
    F.col("copyOfrow1.eldest_member_age").alias('eldest_member_age'),
    F.col("copyOfrow1.product_code").alias('product_code'),
    F.col("copyOfrow1.individual_sum_insured").alias('individual_sum_insured'),
    F.col("copyOfrow1.product_type").alias('productype'),
    F.col("copyOfrow1.floater_sum_insured").alias('floater_sum_insured'),
    F.col("copyOfrow1.policy_inception_date").alias('policy_start_date'),
    F.col("copyOfrow1.mandate_flag").alias('mandate_flag'),
    F.col("copyOfrow1.contract_description").alias('contract_description'),
    F.col("copyOfrow1.contract_number").alias('contract_number'),
    F.col("copyOfrow1.goldloanrs").alias('gold_loan_rs'),
    F.col("copyOfrow1.goldloanschemecode").alias('gold_loan_schema_code'),
    F.col("copyOfrow1.loanagreementnolosno").alias('loan_agreement_nolosno'),
    F.when((F.col("copyOfrow1.loan_disbursal_date_flg") == F.lit(0)), F.lit(None)).otherwise(F.when(ISNULL(F.col("copyOfrow1.loan_disbursal_date")), F.lit(None)).otherwise(parseDate('MM/dd/yyyy', F.col("copyOfrow1.loan_disbursal_date")))).alias('loan_disbursal_date'),
    F.col("copyOfrow1.remarks").alias('remarks'),
    F.col("copyOfrow1.create_datetime_src").alias('create_datetime_src'),
    F.col("copyOfrow1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("copyOfrow1.replicationdatetime").alias('replicationdatetime'),
    F.col("copyOfrow1.previous_policy_no").alias('previous_policy_no'),
    UPCASE(F.col("copyOfrow1.source_application")).alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("copyOfrow1.gccsum_insured").alias('gccsum_insured'),
    F.col("copyOfrow1.ghisum_insured").alias('ghisum_insured'),
    F.col("copyOfrow1.gpasum_insured").alias('gpasum_insured')
)
    df_copyOfmandatory_rejection = _m.filter((~F.col("__var_identifier"))).select(
    F.col("copyOfrow1.application_id").alias('application_id'),
    F.col("copyOfrow1.application_number").alias('application_number'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tWriteJSONField tWriteJSONField_3
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row9 = write_json_field(df_copyOfmandatory_rejection, 'root', root_tag='rootTag', remove_root=True, elements=[('application_id', 'application_id', True), ('application_number', 'application_number', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_8
    _m = df_row9.alias('row9')
    df_copyOfout2_0 = _m.select(
    F.col("row9.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row9.source_field").alias('source_field'),
    F.col("row9.root").alias('rejected_record'),
    F.col("row9.rejection_reason").alias('rejection_reason'),
    F.lit('application_product_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_10 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout2_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_4
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row13 = write_json_field(df_copyOfout6, 'root', root_tag='rootTag', remove_root=True, elements=[('application_id', 'application_id', True), ('application_number', 'application_number', False), ('member_dob', 'member_dob', False), ('loan_disbursal_date', 'loan_disbursal_date', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_9
    _m = df_row13.alias('row13')
    df_copyOfcopyOfout2 = _m.select(
    F.col("row13.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row13.source_field").alias('source_field'),
    F.col("row13.root").alias('rejected_record'),
    F.col("row13.rejection_reason").alias('rejection_reason'),
    F.lit('application_product_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_11 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfout2.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_9 (application_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1_0.select(F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("plan_id").alias("plan_id"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("dm_rider").alias("dm_rider"), F.col("product_desc").alias("product_desc"), F.col("room_rent").alias("room_rent"), F.col("product_genre").alias("product_genre"), F.col("payment_frequency").alias("payment_frequency"), F.col("policy_tenure").alias("policy_tenure"), F.col("tiered_network_type").alias("tiered_network_type"), F.col("ped_flag").alias("ped_flag"), F.col("proposor_age").alias("proposor_age"), F.col("si_mandate").alias("si_mandate"), F.col("mandate_type").alias("mandate_type"), F.col("eldest_member_age").alias("eldest_member_age"), F.col("product_code").alias("product_code"), F.col("individual_sum_insured").alias("individual_sum_insured"), F.col("productype").alias("productype"), F.col("floater_sum_insured").alias("floater_sum_insured"), F.col("policy_start_date").alias("policy_start_date"), F.col("mandate_flag").alias("mandate_flag"), F.col("contract_description").alias("contract_description"), F.col("contract_number").alias("contract_number"), F.col("gold_loan_rs").alias("gold_loan_rs"), F.col("gold_loan_schema_code").alias("gold_loan_schema_code"), F.col("loan_agreement_nolosno").alias("loan_agreement_nolosno"), F.col("loan_disbursal_date").alias("loan_disbursal_date"), F.col("remarks").alias("remarks"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("previous_policy_no").alias("previous_policy_no"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("gccsum_insured").alias("gccsum_insured"), F.col("ghisum_insured").alias("ghisum_insured"), F.col("gpasum_insured").alias("gpasum_insured")), _t, 'UPDATE_OR_INSERT', keys=['application_id', 'application_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, ):
        try:
            _sj()
        except Exception as _exc:
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
