# Databricks notebook source
# Translated from Talend job policy_member_master_maximus 3.15 (policy_member_master_maximus/process/policy_member_master_maximus_3.15.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_member_master_maximus'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_system2': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'dbdriver': 'String',
 'javaurl': 'String',
 'dbclass': 'String',
 'dbusername': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbport': 'String',
 'targetdbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'toemail': 'String',
 'max_rejection_id': 'Integer',
 'last_load_date': 'String',
 'last_load_date2': 'String',
 'sourcedbport': 'Integer',
 'sourcedbserver': 'String',
 'sourcejavaurl': 'String',
 'sourcedbusername': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'config_file_path': 'String',
 'incremental_end_datetime': 'String',
 'environment': 'String',
 'lookup_table1': 'String',
 'hist_table_name': 'String',
 'delta_table': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '1/1/1900 0:00',
 'source_system': 'MAXIMUS',
 'source_system2': 'PHOENIX',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': 'PHOENIX',
 'dbdriver': None,
 'javaurl': None,
 'dbclass': None,
 'dbusername': None,
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'policy_member_master',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'max_rejection_id': '0',
 'last_load_date': None,
 'last_load_date2': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'sourcedbusername': '@@REDACTED@@',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_policy_member_master_preprod.csv"',
 'incremental_end_datetime': None,
 'environment': 'Preprod',
 'lookup_table1': 'policy_member_master_maximus_lookup',
 'hist_table_name': 'policy_member_master_hist',
 'delta_table': 'policy_member_premium_eff_date_patch_hist'}  # non-secret values from the Talend context file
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
    context.source_table_name = 'policy_member_premium'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg_maximus)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # SUBJOB_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods_cur_sales)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # SUBJOB_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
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
    # --- tPostgresqlClose tDBClose_1
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_4 -> tJava_8
        sj_tJava_8()
    if context.incrementalload:  # RunIf tJava_4 -> tJava_9
        sj_tJava_9()
    sj_tJava_10()  # SUBJOB_OK tJava_4 -> tJava_10

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_6()  # COMPONENT_OK tJava_5 -> tDBInput_6
    sj_tJava_4()  # SUBJOB_OK tJava_5 -> tJava_4

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (log_db)
    df_row12 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
"""), ['max_id'])
    df_row12 = talend_schema(df_row12, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_1 (max_rejection_id)
    _rows_out = []
    for _r in df_row12.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row12 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_7()  # COMPONENT_OK tJava_6 -> tDBInput_7
    sj_tJava_7()  # SUBJOB_OK tJava_6 -> tJava_7

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (control_input)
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
) AS ab /* select '2025-01-25 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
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

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_7 -> tJava_5

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_13()  # COMPONENT_OK tJava_10 -> tDBInput_13
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tDBInput_13():
    """Talend subjob starting at tDBInput_13."""
    globalMap["__current_component"] = 'tDBInput_13'
    # --- tPostgresqlInput tDBInput_13 (policy_member_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row18 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`upd_date_src`), '1900-01-01 00:00:00') AS last_load_date2
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master
WHERE
  `source_application` = 'MAXIMUS'
"""), ['last_load_date2'])
    df_row18 = talend_schema(df_row18, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row18.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row18 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        else:
            context.last_load_date2 = '1900-01-01 00:00:00'
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_2
    sj_tJava_12()  # SUBJOB_OK tJava_11 -> tJava_12

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_12 -> tFixedFlowInput_3

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row19 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_8 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row19.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_2 -> tDBRow_1

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row20 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_9 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row20.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_1
    sj_tDBInput_17()  # SUBJOB_OK tJava_8 -> tDBInput_17

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row16 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_7
    _m = df_row16.alias('row16')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row16.moment").alias('moment'),
    F.col("row16.pid").alias('pid'),
    F.col("row16.root_pid").alias('root_pid'),
    F.col("row16.father_pid").alias('father_pid'),
    F.col("row16.project").alias('project'),
    F.col("row16.job").alias('job'),
    F.col("row16.context").alias('context'),
    F.col("row16.priority").alias('priority'),
    F.col("row16.type").alias('type'),
    F.col("row16.origin").alias('origin'),
    F.col("row16.message").alias('message'),
    F.col("row16.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row16.moment").alias('moment'),
    F.col("row16.job").alias('job_name'),
    F.col("row16.message").alias('message'),
    F.col("row16.root_pid").alias('root_pid')
)
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_10
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_11
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tJavaRow tJavaRow_4
    row16 = single_row(df_row16)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row16['message']
        job_name = row16['job']
        error_time = row16['moment']
        root_pid = row16['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row21 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row21.collect():  # Talend sends one mail per incoming row
        row21 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_11()  # COMPONENT_OK tJava_9 -> tDBInput_11
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_7_NB_LINE_UPDATED')

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_11 (MR_MEMBER)
    df_row17 = by_position(read_sql(f"""
SELECT DISTINCT
  CONCAT(COALESCE(`CONT_NO`, ''), COALESCE(`MBR_NO`, '')) AS `key1`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER
WHERE
  `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}' /* where concat(\"CONT_NO\",\"MBR_NO\")='503573000032093017' */
"""), ['key1'])
    df_row17 = talend_schema(df_row17, [('key1', 'String')])
    # --- tMap tMap_8
    _m = df_row17.alias('row17')
    df_out2 = _m.select(
    F.col("row17.key1").alias('key1'),
    getCurrentDate().alias('insert_datetime')
)
    # --- tPostgresqlOutput tDBOutput_12 (policy_member_master_phoenix_lookup)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.lookup_table1}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out2.select(F.col("key1").alias("key1"), F.col("insert_datetime").alias("insert_datetime")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    sj_tDBInput_15()  # SUBJOB_OK tDBInput_11 -> tDBInput_15

def sj_tDBInput_17():
    """Talend subjob starting at tDBInput_17."""
    globalMap["__current_component"] = 'tDBInput_17'
    # --- tPostgresqlInput tDBInput_10 (policy_member_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row15 = by_position(read_sql(f"""
SELECT
  `member_no`,
  `member_end_date`,
  `policy_number`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master
WHERE
  source_application = 'MAXIMUS'
"""), ['member_no', 'member_end_date', 'policy_number'])
    df_row15 = talend_schema(df_row15, [('member_no', 'String'), ('member_end_date', 'Date'), ('policy_number', 'String')])
    # --- tPostgresqlInput tDBInput_16 (MR_MEMBER)
    df_row7 = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  a.`MBR_NO`,
  a.`REG_DATE`,
  a.`STATUS`,
  a.`COI`,
  0 AS `GPA_SUM_INSURED`,
  0 AS `GCC_SUM_INSURED`,
  CAST(a.`GROUP_SUM_INSURED` AS DECIMAL(15, 0)) AS `GROUP_SUM_INSURED`,
  a.`SUM_INSURED`,
  a.`TERM_DATE`,
  CASE WHEN a.`MBR_PA_OPTED` LIKE 'Y%' THEN 1 ELSE 0 END AS `MBR_PA_OPTED`,
  a.`STAFF_NO`,
  a.`DOB`,
  NULL AS `MBR_TERM_REASON`,
  a.`PREV_MBRSHP_NO`,
  a.`PREV_MBR_NO`,
  b.`EDESC`,
  CONCAT(
    COALESCE(a.`FIRST_NAME`, ''),
    ' ',
    COALESCE(a.`MIDDLE_NAME`, ''),
    ' ',
    COALESCE(a.`LAST_NAME`, '')
  ) AS `NAME`,
  c.`EDESC` AS relationship_with_proposer,
  a.`SP_EXCL_DESC` AS policy_exclusion,
  a.`MBR_SPLIT_DATE` AS member_split_reissue_date,
  a.`MBR_TYPE`,
  a.`EFF_DATE` AS member_effective_date,
  a.`SPLIT_APP_NO_GEN_DATE` AS split_app_no_gen_date, /* ,a.SUBSTRING(LPAD(\"MBR_NO\", 10, '0') FROM 1 FOR 7) AS family_id */ /* CASE
       WHEN LENGTH(a.\"MBR_NO\") < 10 THEN cast (SUBSTRING(LPAD(a.\"MBR_NO\", 10, '0'), 1, 7) as varchar)
       ELSE cast (SUBSTRING(a.\"MBR_NO\", 1, 7) as varchar)
   END AS family_id, */
  a.`TERM_REINST_PROC_DATE` AS member_cancellation_date,
  a.`LOADING_PER_MEMBER` AS loading_per_member,
  a.`DATE_OF_JOINING` AS date_of_joining,
  a.`REFER_PREV_POLICY` AS previouspolicyindicator,
  CASE WHEN a.`MBR_CI_OPTED` = 'Y' THEN 1 ELSE 0 END AS mbr_ci_opted, /* a.\"INSURED_TYPE_CI\" as insured_type_ci, */ /* a.\"INSURED_TYPE_PA\" as insured_type_pa, */
  a.`MBR_HC_OPTED` AS health_coach_opted
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER AS a
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS b
  ON TRIM(b.`SYS_CODE`) = TRIM(a.`MBR_TYPE`) AND b.`SYS_TYPE` = 'MEMBER_TYPE'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS c
  ON TRIM(c.`SYS_CODE`) = TRIM(a.`PROPOSER_RELATION`)
  AND c.`SYS_TYPE` = 'PROPOSER_RELATION' /* where  a.\"CONT_NO\" in ('33069967') */ /* and a.\"MBR_NO\"   in  ('0023031015') */
"""), ['CONT_NO', 'MBR_NO', 'REG_DATE', 'STATUS', 'COI', 'GPA_SUM_INSURED', 'GCC_SUM_INSURED', 'GROUP_SUM_INSURED', 'SUM_INSURED', 'TERM_DATE', 'MBR_PA_OPTED', 'STAFF_NO', 'DOB', 'MBR_TERM_REASON', 'PREV_MBRSHP_NO', 'PREV_MBR_NO', 'EDESC', 'NAME', 'relationship_with_proposer', 'policy_exclusion', 'member_split_reissue_date', 'MBR_TYPE', 'member_effective_date', 'split_app_no_gen_date', 'member_cancellation_date', 'loading_per_member', 'date_of_joining', 'previouspolicyindicator', 'mbr_ci_opted', 'health_coach_opted'])
    df_row7 = talend_schema(df_row7, [('CONT_NO', 'String'), ('MBR_NO', 'String'), ('REG_DATE', 'Date'), ('STATUS', 'String'), ('COI', 'String'), ('GPA_SUM_INSURED', 'BigDecimal'), ('GCC_SUM_INSURED', 'BigDecimal'), ('GROUP_SUM_INSURED', 'BigDecimal'), ('SUM_INSURED', 'BigDecimal'), ('TERM_DATE', 'Date'), ('MBR_PA_OPTED', 'Integer'), ('STAFF_NO', 'String'), ('DOB', 'Date'), ('MBR_TERM_REASON', 'String'), ('PREV_MBRSHP_NO', 'String'), ('PREV_MBR_NO', 'String'), ('EDESC', 'String'), ('NAME', 'String'), ('relationship_with_proposer', 'String'), ('policy_exclusion', 'String'), ('member_split_reissue_date', 'Date'), ('MBR_TYPE', 'String'), ('member_effective_date', 'Date'), ('split_app_no_gen_date', 'Date'), ('member_cancellation_date', 'Date'), ('loading_per_member', 'BigDecimal'), ('date_of_joining', 'Date'), ('previouspolicyindicator', 'String'), ('mbr_ci_opted', 'BigDecimal'), ('health_coach_opted', 'String')])
    # --- tPostgresqlInput tDBInput_17 (policy_member_premium)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row4 = by_position(read_sql(f"""
WITH status_map AS (
  SELECT
    policy_no,
    member_no,
    CASE
      WHEN COUNT(*) FILTER(WHERE
        COALESCE(transaction_status, 'F') = 'F') > 0
      THEN 'F'
      ELSE MAX(transaction_status)
    END AS resolved_status
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    source_application = 'Maximus'
  /* and coalesce(deletion_status,'no') <> 'Y' */
  GROUP BY
    policy_no,
    member_no
), all_column_rwn AS (
  SELECT
    p.membership_id,
    p.transaction_id,
    p.member_no,
    p.mbr_risk_startdate,
    p.mbr_risk_enddate,
    p.policy_no,
    p.cont_no,
    p.cont_yymm,
    p.create_date_src,
    p.upd_date_src,
    p.replicationdatetime,
    p.last_upd_date,
    CASE
      WHEN LENGTH(p.member_no) < 10
      THEN CAST(SUBSTRING(LPAD(p.member_no, 10, '0'), 1, 7) AS STRING)
      ELSE CAST(SUBSTRING(p.member_no, 1, 7) AS STRING)
    END AS family_id, /* family_id logic */
    SUM(p.policy_gwp) OVER (PARTITION BY p.policy_no, p.member_no) AS net_premium, /* net premium */
    p.transaction_status,
    s.resolved_status AS transaction_status_upd,
    ROW_NUMBER() OVER (
      PARTITION BY p.policy_no, p.member_no
      ORDER BY p.create_date_src DESC NULLS FIRST, p.upd_date_src DESC NULLS FIRST, p.last_upd_date DESC NULLS FIRST
    ) AS rwn /* rank rows to keep only the latest */
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium AS p
  JOIN status_map AS s
    ON p.policy_no = s.policy_no
    AND p.member_no = s.member_no
    AND p.source_application = 'Maximus'
    AND COALESCE(p.deletion_status, 'no') <> 'Y'
    AND p.create_date_src >= TO_DATE('2025-01-01', 'yyyy-M-d')
)
/* final filter to get one row per policy_no + member_no */
SELECT
  *
FROM all_column_rwn
WHERE
  rwn = 1 /*

select * from (
SELECT   
\"membership_id\",\"transaction_id\"
,\"member_no\"
,\"mbr_risk_startdate\"
,\"mbr_risk_enddate\"
,\"policy_no\"
,\"cont_no\"
,\"cont_yymm\",
\"create_date_src\",
\"upd_date_src\",
\"replicationdatetime\", 
\"last_upd_date\", 

CASE
       WHEN LENGTH(\"member_no\") < 10 THEN cast (SUBSTRING(LPAD(\"member_no\", 10, '0'), 1, 7) as varchar)
       ELSE cast (SUBSTRING(\"member_no\", 1, 7) as varchar)
   END AS family_id,

sum(policy_gwp) over(partition by policy_no,member_no) as net_premium,
\"transaction_status\",
min(coalesce(\"transaction_status\",'F')) over(partition by \"policy_no\",\"member_no\") as transaction_status_upd,
row_number() over (partition by \"member_no\",\"policy_no\" order by \"create_date_src\" desc,\"upd_date_src\" desc) rwn	
FROM
\"{context.targetdbmainschema}\".\"policy_member_premium\" 

where \"source_application\"='Maximus'
and coalesce(deletion_status,'no') <> 'Y'
AND \"create_date_src\" >= TO_DATE('2025-01-01', 'YYYY-MM-DD')


--and \"policy_no\" in ('33069967202502','33075416202502','32334255202503')
--and \"cont_no\"='33069967'



) w where rwn=1

*/
"""), ['membership_id', 'transaction_id', 'member_no', 'mbr_risk_startdate', 'mbr_risk_enddate', 'policy_no', 'cont_no', 'cont_yymm', 'create_date_src', 'upd_date_src', 'replicationdatetime', 'last_upd_date', 'family_id', 'net_premium', 'transaction_status', 'transaction_status_upd'])
    df_row4 = talend_schema(df_row4, [('membership_id', 'String'), ('transaction_id', 'String'), ('member_no', 'String'), ('mbr_risk_startdate', 'Date'), ('mbr_risk_enddate', 'Date'), ('policy_no', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('create_date_src', 'Date'), ('upd_date_src', 'Date'), ('replicationdatetime', 'Date'), ('last_upd_date', 'Date'), ('family_id', 'String'), ('net_premium', 'BigDecimal'), ('transaction_status', 'String'), ('transaction_status_upd', 'String')])
    # --- tPostgresqlInput tDBInput_18 (LatestRecord_B)
    df_row2 = by_position(read_sql(f"""
SELECT
  `CONT_NO`,
  `CONT_YYMM`,
  `UPD_DATE`,
  `TOTAL_ACC_NCB_AMT`
FROM (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    `UPD_DATE`,
    `TOTAL_ACC_NCB_AMT`,
    ROW_NUMBER() OVER (PARTITION BY `CONT_NO`, `MBR_NO` ORDER BY `UPD_DATE` DESC NULLS FIRST) AS rn
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_NO_CLAIM_BONUS
  WHERE
    `MBR_NO` IS NULL
) AS A
WHERE
  A.rn = 1
"""), ['CONT_NO', 'CONT_YYMM', 'UPD_DATE', 'TOTAL_ACC_NCB_AMT'])
    df_row2 = talend_schema(df_row2, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('UPD_DATE', 'Date'), ('TOTAL_ACC_NCB_AMT', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_19 (LatestRecord_A)
    df_row1 = by_position(read_sql(f"""
SELECT
  `CONT_NO`,
  `CONT_YYMM`,
  `MBR_NO`,
  `UPD_DATE`,
  `TOTAL_ACC_NCB_AMT`
FROM (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    `MBR_NO`,
    `UPD_DATE`,
    `TOTAL_ACC_NCB_AMT`,
    ROW_NUMBER() OVER (PARTITION BY `CONT_NO`, `MBR_NO` ORDER BY `UPD_DATE` DESC NULLS FIRST) AS rn
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_NO_CLAIM_BONUS
  WHERE
    `MBR_NO` IS NOT NULL
) AS A
WHERE
  A.rn = 1
"""), ['CONT_NO', 'CONT_YYMM', 'MBR_NO', 'UPD_DATE', 'TOTAL_ACC_NCB_AMT'])
    df_row1 = talend_schema(df_row1, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('MBR_NO', 'String'), ('UPD_DATE', 'Date'), ('TOTAL_ACC_NCB_AMT', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_20 (MR_CONTRACT)
    df_row14 = by_position(read_sql(f"""
SELECT
  `APP_NO`,
  `RENEW_YEAR_NO`,
  `CONT_NO`,
  `CONT_YYMM`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT /* where   \"CONT_NO\" in ('33069967') */
"""), ['APP_NO', 'RENEW_YEAR_NO', 'CONT_NO', 'CONT_YYMM'])
    df_row14 = talend_schema(df_row14, [('APP_NO', 'String'), ('RENEW_YEAR_NO', 'String'), ('CONT_NO', 'String'), ('CONT_YYMM', 'String')])
    # --- tPostgresqlInput tDBInput_21 (BT_PLAN)
    df_row25 = by_position(read_sql(f"""
SELECT
  A.`CONT_NO`,
  A.`CONT_YYMM`,
  CASE
    WHEN B.`PLAN_LIMIT` IS NULL
    THEN 0
    WHEN B.`PLAN_LIMIT` >= 99999999.99
    THEN 0
    ELSE B.`PLAN_LIMIT`
  END AS `PLAN_LIMIT`,
  B.`PROD_TYPE`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN AS B
INNER JOIN (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    MAX(`PLAN_ID`) AS `PLAN_ID`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONT_CLS
  GROUP BY
    `CONT_NO`,
    `CONT_YYMM`
) AS A
  ON A.`PLAN_ID` = B.`PLAN_ID` /* where   A.\"CONT_NO\" in ('33069967') */
"""), ['CONT_NO', 'CONT_YYMM', 'PLAN_LIMIT', 'PROD_TYPE'])
    df_row25 = talend_schema(df_row25, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('PLAN_LIMIT', 'BigDecimal'), ('PROD_TYPE', 'String')])
    # --- tPostgresqlInput tDBInput_22 (MR_MBR_CLS_CHG_HIST)
    df_row26 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY policy_no, `MBR_NO` ORDER BY `PREV_CLS_EFF_DATE` DESC NULLS FIRST) AS rk
  FROM (
    SELECT
      a.`PREV_CLS_EFF_DATE`,
      policy_no,
      a.`MBR_NO` /* a.\"CONT_NO\", */
    FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MBR_CLS_CHG_HIST AS a
    INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_member_premium_eff_date_patch_hist AS b
      ON a.`CONT_NO` = b.cont_no AND a.`MBR_NO` = b.member_no
    LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS c
      ON b.cont_no = c.`CONT_NO` AND b.cont_yymm = c.`CONT_YYMM`
    WHERE
      a.`PREV_CLS_EFF_DATE` <= C.`EFF_DATE`
  ) AS ll
) AS kkk
WHERE
  rk = 1
"""), ['PREV_CLS_EFF_DATE', 'policy_no', 'MBR_NO'])
    df_row26 = talend_schema(df_row26, [('PREV_CLS_EFF_DATE', 'Date'), ('policy_no', 'String'), ('MBR_NO', 'String')])
    # --- tPostgresqlInput tDBInput_25 (GO_ACTIVE_PA_INSURED)
    df_row29 = by_position(read_sql(f"""
WITH CTE_GO_ACTIVE_PA_INSURED AS (
  SELECT
    `POLICY_NO`,
    `MBRSHP_NO`,
    CASE
      WHEN `PA_INSURED` = 'PI'
      THEN 'PRIMARY INSURED'
      WHEN `PA_INSURED` = 'PIS'
      THEN 'PRIMARY INSURED SPOUSE'
      ELSE 'NA'
    END AS `PA_INSURED`,
    ROW_NUMBER() OVER (PARTITION BY `POLICY_NO`, `MBRSHP_NO` ORDER BY `CRT_DATE` DESC NULLS FIRST) AS `RWN`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.GO_ACTIVE_PA_INSURED
  WHERE
    `PA_INSURED` IS NOT NULL
)
SELECT
  `POLICY_NO`,
  `MBRSHP_NO`,
  `PA_INSURED`
FROM CTE_GO_ACTIVE_PA_INSURED
WHERE
  `RWN` = 1
"""), ['POLICY_NO', 'MBRSHP_NO', 'PA_INSURED'])
    df_row29 = talend_schema(df_row29, [('POLICY_NO', 'String'), ('MBRSHP_NO', 'String'), ('PA_INSURED', 'String')])
    # --- tPostgresqlInput tDBInput_26 (CI_INSURED_POLICY_HOLDER)
    df_row30 = by_position(read_sql(f"""
WITH CTE_CI_INSURED_POLICY_HOLDER AS (
  SELECT
    `POLICY_NO`,
    `MBRSHP_NO`,
    CASE
      WHEN `CI_INSURED` = 'PI'
      THEN 'PRIMARY INSURED'
      WHEN `CI_INSURED` = 'PIS'
      THEN 'PRIMARY INSURED SPOUSE'
      ELSE 'NA'
    END AS `CI_INSURED`,
    ROW_NUMBER() OVER (PARTITION BY `POLICY_NO`, `MBRSHP_NO` ORDER BY `CRT_DATE` DESC NULLS FIRST) AS `RWN`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CI_INSURED_POLICY_HOLDER
  WHERE
    `CI_INSURED` IS NOT NULL
)
SELECT
  `POLICY_NO`,
  `MBRSHP_NO`,
  `CI_INSURED`
FROM CTE_CI_INSURED_POLICY_HOLDER
WHERE
  `RWN` = 1
"""), ['POLICY_NO', 'MBRSHP_NO', 'CI_INSURED'])
    df_row30 = talend_schema(df_row30, [('POLICY_NO', 'String'), ('MBRSHP_NO', 'String'), ('CI_INSURED', 'String')])
    # --- tMap tMap_10
    _m = df_row4.alias('row4')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'MBR_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.cont_no")).eqNullSafe(F.col("row7.CONT_NO")) & (F.col("row4.member_no")).eqNullSafe(F.col("row7.MBR_NO")), 'left')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.cont_no")).eqNullSafe(F.col("row2.CONT_NO")) & (F.col("row4.cont_yymm")).eqNullSafe(F.col("row2.CONT_YYMM")), 'left')
    _lk = df_row1.alias('row1')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM', 'MBR_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.cont_no")).eqNullSafe(F.col("row1.CONT_NO")) & (F.col("row4.cont_yymm")).eqNullSafe(F.col("row1.CONT_YYMM")) & (F.col("row4.member_no")).eqNullSafe(F.col("row1.MBR_NO")), 'left')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.cont_no")).eqNullSafe(F.col("row14.CONT_NO")) & (F.col("row4.cont_yymm")).eqNullSafe(F.col("row14.CONT_YYMM")), 'left')
    _lk = df_row25.alias('row25')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.cont_no")).eqNullSafe(F.col("row25.CONT_NO")) & (F.col("row4.cont_yymm")).eqNullSafe(F.col("row25.CONT_YYMM")), 'left')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['member_no', 'policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.member_no")).eqNullSafe(F.col("row15.member_no")) & (F.col("row4.policy_no")).eqNullSafe(F.col("row15.policy_number")), 'left')
    _lk = df_row26.alias('row26')
    _lk = dedupe_lookup(_lk, ['policy_no', 'MBR_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.policy_no")).eqNullSafe(F.col("row26.policy_no")) & (F.col("row4.member_no")).eqNullSafe(F.col("row26.MBR_NO")), 'left')
    _lk = df_row29.alias('row29')
    _lk = dedupe_lookup(_lk, ['POLICY_NO', 'MBRSHP_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.policy_no")).eqNullSafe(F.col("row29.POLICY_NO")) & (F.col("row4.membership_id")).eqNullSafe(F.col("row29.MBRSHP_NO")), 'left')
    _lk = df_row30.alias('row30')
    _lk = dedupe_lookup(_lk, ['POLICY_NO', 'MBRSHP_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.policy_no")).eqNullSafe(F.col("row30.POLICY_NO")) & (F.col("row4.membership_id")).eqNullSafe(F.col("row30.MBRSHP_NO")), 'left')
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("row4.transaction_status")), F.lit('F')).otherwise(F.col("row4.transaction_status")))
    df_real_outp = _m.select(
    F.col("row4.membership_id").alias('membership_id'),
    F.col("row4.member_no").alias('member_no'),
    F.col("row4.mbr_risk_startdate").alias('member_start_date'),
    F.col("row7.REG_DATE").alias('member_inception_date'),
    F.when((F.coalesce(F.col("__var_var1") == F.lit('F'), F.lit(False)) | (F.coalesce(F.col("__var_var1") == F.lit('U'), F.lit(False)) & (ISNULL(F.col("row15.policy_number")) | ISNULL(F.col("row15.member_no"))))), F.col("row4.mbr_risk_enddate")).otherwise(F.col("row15.member_end_date")).alias('member_end_date'),
    F.col("row25.PLAN_LIMIT").alias('member_si'),
    F.col("row7.EDESC").alias('member_type'),
    F.col("row7.STATUS").alias('member_status'),
    F.col("row4.policy_no").alias('policy_number'),
    F.col("row7.COI").alias('certificate_number'),
    F.col("row7.GPA_SUM_INSURED").alias('gpa_sum_insured'),
    F.col("row7.GCC_SUM_INSURED").alias('gcc_sum_insured'),
    F.col("row7.GROUP_SUM_INSURED").alias('group_sum_insured'),
    F.col("row7.SUM_INSURED").alias('sum_insured'),
    concat_java(concat_java(F.col("row4.cont_no"), LEFT(F.col("row4.cont_yymm"), 4)), F.col("row14.RENEW_YEAR_NO")).alias('master_policy_number'),
    F.col("row4.cont_no").alias('cont_no'),
    F.col("row14.APP_NO").alias('application_number'),
    F.col("row25.PROD_TYPE").alias('product_code'),
    F.col("row7.TERM_DATE").alias('term_date'),
    F.col("row7.MBR_PA_OPTED").alias('mbr_pa_opted'),
    F.col("row7.STAFF_NO").alias('corp_employee_code'),
    F.lit(None).alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row7.DOB").alias('dob'),
    F.when(((~ISNULL(F.col("row4.mbr_risk_startdate"))) & (~ISNULL(F.col("row7.DOB")))), diffDateFloor(F.col("row4.mbr_risk_startdate"), F.col("row7.DOB"), 'yyyy')).otherwise(F.lit(None)).alias('age'),
    F.col("row7.MBR_TERM_REASON").alias('cancellation_reason'),
    F.col("row4.create_date_src").alias('create_date_src'),
    F.col("row4.upd_date_src").alias('upd_date_src'),
    F.col("row7.PREV_MBRSHP_NO").alias('prev_membership_id'),
    F.col("row7.PREV_MBR_NO").alias('prev_member_no'),
    F.lit(None).alias('member_1st_inception_date'),
    F.col("row4.cont_yymm").alias('cont_yymm'),
    F.col("row7.NAME").alias('name'),
    F.col("row4.replicationdatetime").alias('replicationdatetime'),
    F.col("row7.relationship_with_proposer").alias('relationship_with_proposer'),
    F.col("row7.policy_exclusion").alias('policy_exclusion'),
    F.col("row7.member_split_reissue_date").alias('member_split_reissue_date'),
    F.when((~ISNULL(F.col("row1.TOTAL_ACC_NCB_AMT"))), F.col("row1.TOTAL_ACC_NCB_AMT")).otherwise(F.when((F.col("row7.MBR_TYPE").isNotNull() & (F.coalesce(F.lit('E') == F.col("row7.MBR_TYPE"), F.lit(False)) | F.coalesce(F.lit('A') == F.col("row7.MBR_TYPE"), F.lit(False)))), F.when((~ISNULL(F.col("row2.TOTAL_ACC_NCB_AMT"))), F.col("row2.TOTAL_ACC_NCB_AMT")).otherwise(F.lit(Decimal(0)))).otherwise(F.lit(Decimal(0)))).alias('cumulative_bonus'),
    F.col("row7.member_effective_date").alias('member_effective_date'),
    F.col("row4.cont_no").alias('family_id'),
    F.col("row7.split_app_no_gen_date").alias('split_app_no_gen_date'),
    F.col("row7.member_cancellation_date").alias('member_cancellation_date'),
    F.col("row4.net_premium").alias('net_premium'),
    F.col("row4.transaction_status_upd").alias('transaction_status'),
    F.col("row7.loading_per_member").alias('loading_per_member'),
    F.col("row7.date_of_joining").alias('date_of_joining'),
    F.col("row7.previouspolicyindicator").alias('previouspolicyindicator'),
    F.col("row30.CI_INSURED").alias('insured_type_ci'),
    F.col("row29.PA_INSURED").alias('insured_type_pa'),
    F.col("row7.mbr_ci_opted").alias('mbr_ci_opted'),
    F.col("row26.PREV_CLS_EFF_DATE").alias('prev_cls_eff_date'),
    F.col("row7.health_coach_opted").alias('health_coach_opted')
)
    # --- tPostgresqlOutput tDBOutput_1 (policy_member_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_real_outp.select(F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("member_start_date").alias("member_start_date"), F.col("member_inception_date").alias("member_inception_date"), F.col("member_end_date").alias("member_end_date"), F.col("member_si").alias("member_si"), F.col("member_type").alias("member_type"), F.col("member_status").alias("member_status"), F.col("policy_number").alias("policy_number"), F.col("certificate_number").alias("certificate_number"), F.col("gpa_sum_insured").alias("gpa_sum_insured"), F.col("gcc_sum_insured").alias("gcc_sum_insured"), F.col("group_sum_insured").alias("group_sum_insured"), F.col("sum_insured").alias("sum_insured"), F.col("master_policy_number").alias("master_policy_number"), F.col("cont_no").alias("cont_no"), F.col("application_number").alias("application_number"), F.col("product_code").alias("product_code"), F.col("term_date").alias("term_date"), F.col("mbr_pa_opted").alias("mbr_pa_opted"), F.col("corp_employee_code").alias("corp_employee_code"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("cancellation_reason").alias("cancellation_reason"), F.col("create_date_src").alias("create_date_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("prev_membership_id").alias("prev_membership_id"), F.col("prev_member_no").alias("prev_member_no"), F.col("member_1st_inception_date").alias("member_1st_inception_date"), F.col("cont_yymm").alias("cont_yymm"), F.col("name").alias("name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("policy_exclusion").alias("policy_exclusion"), F.col("member_split_reissue_date").alias("member_split_reissue_date"), F.col("cumulative_bonus").alias("cumulative_bonus"), F.col("member_effective_date").alias("member_effective_date"), F.col("family_id").alias("family_id"), F.col("split_app_no_gen_date").alias("split_app_no_gen_date"), F.col("member_cancellation_date").alias("member_cancellation_date"), F.col("net_premium").alias("net_premium"), F.col("transaction_status").alias("transaction_status"), F.col("loading_per_member").alias("loading_per_member"), F.col("date_of_joining").alias("date_of_joining"), F.col("previouspolicyindicator").alias("previouspolicyindicator"), F.col("insured_type_ci").alias("insured_type_ci"), F.col("insured_type_pa").alias("insured_type_pa"), F.col("mbr_ci_opted").alias("mbr_ci_opted"), F.col("prev_cls_eff_date").alias("prev_cls_eff_date"), F.col("health_coach_opted").alias("health_coach_opted")), _t, 'UPDATE_OR_INSERT', keys=['member_no', 'policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_1 (LatestRecord_A)
    df_row3 = by_position(read_sql(f"""
SELECT
  `CONT_NO`,
  `CONT_YYMM`,
  `MBR_NO`,
  `UPD_DATE`,
  `TOTAL_ACC_NCB_AMT`
FROM (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    `MBR_NO`,
    `UPD_DATE`,
    `TOTAL_ACC_NCB_AMT`,
    ROW_NUMBER() OVER (PARTITION BY `CONT_NO`, `MBR_NO` ORDER BY `UPD_DATE` DESC NULLS FIRST) AS rn
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_NO_CLAIM_BONUS
  WHERE
    `MBR_NO` IS NOT NULL
) AS A
WHERE
  A.rn = 1
"""), ['CONT_NO', 'CONT_YYMM', 'MBR_NO', 'UPD_DATE', 'TOTAL_ACC_NCB_AMT'])
    df_row3 = talend_schema(df_row3, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('MBR_NO', 'String'), ('UPD_DATE', 'Date'), ('TOTAL_ACC_NCB_AMT', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_12 (policy_member_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row23 = by_position(read_sql(f"""
SELECT
  `member_no`,
  `member_end_date`,
  `policy_number`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master
WHERE
  source_application = 'MAXIMUS'
"""), ['member_no', 'member_end_date', 'policy_number'])
    df_row23 = talend_schema(df_row23, [('member_no', 'String'), ('member_end_date', 'Date'), ('policy_number', 'String')])
    # --- tPostgresqlInput tDBInput_14 (MR_MBR_CLS_CHG_HIST)
    df_MR_MBR_CLS_CHG_HIST = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY policy_no, `MBR_NO` ORDER BY `PREV_CLS_EFF_DATE` DESC NULLS FIRST) AS rk
  FROM (
    SELECT
      a.`PREV_CLS_EFF_DATE`,
      policy_no,
      a.`MBR_NO` /* a.\"CONT_NO\", */
    FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MBR_CLS_CHG_HIST AS a
    INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_member_premium_eff_date_patch_hist AS b
      ON a.`CONT_NO` = b.cont_no AND a.`MBR_NO` = b.member_no
    LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS c
      ON b.cont_no = c.`CONT_NO` AND b.cont_yymm = c.`CONT_YYMM`
    WHERE
      a.`PREV_CLS_EFF_DATE` <= C.`EFF_DATE`
  ) AS ll
) AS kkk
WHERE
  rk = 1
"""), ['PREV_CLS_EFF_DATE', 'policy_no', 'MBR_NO'])
    df_MR_MBR_CLS_CHG_HIST = talend_schema(df_MR_MBR_CLS_CHG_HIST, [('PREV_CLS_EFF_DATE', 'Date'), ('policy_no', 'String'), ('MBR_NO', 'String')])
    # --- tPostgresqlInput tDBInput_2 (policy_member_premium)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row5 = by_position(read_sql(f"""
WITH status_map AS (
  SELECT
    policy_no,
    member_no,
    CASE
      WHEN COUNT(*) FILTER(WHERE
        COALESCE(transaction_status, 'F') = 'F') > 0
      THEN 'F'
      ELSE MAX(transaction_status)
    END AS resolved_status
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    source_application = 'Maximus'
  /* and coalesce(deletion_status,'no') <> 'Y' */
  GROUP BY
    policy_no,
    member_no
), all_column_rwn AS (
  SELECT
    p.membership_id,
    p.transaction_id,
    p.member_no,
    p.mbr_risk_startdate,
    p.mbr_risk_enddate,
    p.policy_no,
    p.cont_no,
    p.cont_yymm,
    p.create_date_src,
    p.upd_date_src,
    p.replicationdatetime,
    p.last_upd_date,
    CASE
      WHEN LENGTH(p.member_no) < 10
      THEN CAST(SUBSTRING(LPAD(p.member_no, 10, '0'), 1, 7) AS STRING)
      ELSE CAST(SUBSTRING(p.member_no, 1, 7) AS STRING)
    END AS family_id, /* family_id logic */
    SUM(p.policy_gwp) OVER (PARTITION BY p.policy_no, p.member_no) AS net_premium, /* net premium */
    p.transaction_status,
    s.resolved_status AS transaction_status_upd,
    ROW_NUMBER() OVER (
      PARTITION BY p.policy_no, p.member_no
      ORDER BY p.create_date_src DESC NULLS FIRST, p.upd_date_src DESC NULLS FIRST, p.last_upd_date DESC NULLS FIRST
    ) AS rwn /* rank rows to keep only the latest */
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium AS p
  JOIN status_map AS s
    ON p.policy_no = s.policy_no
    AND p.member_no = s.member_no
    AND p.source_application = 'Maximus'
    AND COALESCE(p.deletion_status, 'no') <> 'Y'
)
/* final filter to get one row per policy_no + member_no */
SELECT
  *
FROM all_column_rwn
WHERE
  rwn = 1
  AND (
    `upd_date_src` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `replicationdatetime` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `last_upd_date` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR CONCAT(COALESCE(cont_no, ''), COALESCE(member_no, '')) IN (
      SELECT
        key1
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.lookup_table1}`
    )
  )
"""), ['membership_id', 'transaction_id', 'member_no', 'mbr_risk_startdate', 'mbr_risk_enddate', 'policy_no', 'cont_no', 'cont_yymm', 'create_date_src', 'upd_date_src', 'replicationdatetime', 'last_upd_date', 'family_id', 'net_premium', 'transaction_status', 'transaction_status_upd'])
    df_row5 = talend_schema(df_row5, [('membership_id', 'String'), ('transaction_id', 'String'), ('member_no', 'String'), ('mbr_risk_startdate', 'Date'), ('mbr_risk_enddate', 'Date'), ('policy_no', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('create_date_src', 'Date'), ('upd_date_src', 'Date'), ('replicationdatetime', 'Date'), ('last_upd_date', 'Date'), ('family_id', 'String'), ('net_premium', 'BigDecimal'), ('transaction_status', 'String'), ('transaction_status_upd', 'String')])
    # --- tPostgresqlInput tDBInput_23 (GO_ACTIVE_PA_INSURED)
    df_row27 = by_position(read_sql(f"""
WITH CTE_GO_ACTIVE_PA_INSURED AS (
  SELECT
    `POLICY_NO`,
    `MBRSHP_NO`,
    CASE
      WHEN `PA_INSURED` = 'PI'
      THEN 'PRIMARY INSURED'
      WHEN `PA_INSURED` = 'PIS'
      THEN 'PRIMARY INSURED SPOUSE'
      ELSE 'NA'
    END AS `PA_INSURED`,
    ROW_NUMBER() OVER (PARTITION BY `POLICY_NO`, `MBRSHP_NO` ORDER BY `CRT_DATE` DESC NULLS FIRST) AS `RWN`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.GO_ACTIVE_PA_INSURED
  WHERE
    `PA_INSURED` IS NOT NULL
)
SELECT
  `POLICY_NO`,
  `MBRSHP_NO`,
  `PA_INSURED`
FROM CTE_GO_ACTIVE_PA_INSURED
WHERE
  `RWN` = 1
"""), ['POLICY_NO', 'MBRSHP_NO', 'PA_INSURED'])
    df_row27 = talend_schema(df_row27, [('POLICY_NO', 'String'), ('MBRSHP_NO', 'String'), ('PA_INSURED', 'String')])
    # --- tPostgresqlInput tDBInput_24 (CI_INSURED_POLICY_HOLDER)
    df_row28 = by_position(read_sql(f"""
WITH CTE_CI_INSURED_POLICY_HOLDER AS (
  SELECT
    `POLICY_NO`,
    `MBRSHP_NO`,
    CASE
      WHEN `CI_INSURED` = 'PI'
      THEN 'PRIMARY INSURED'
      WHEN `CI_INSURED` = 'PIS'
      THEN 'PRIMARY INSURED SPOUSE'
      ELSE 'NA'
    END AS `CI_INSURED`,
    ROW_NUMBER() OVER (PARTITION BY `POLICY_NO`, `MBRSHP_NO` ORDER BY `CRT_DATE` DESC NULLS FIRST) AS `RWN`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CI_INSURED_POLICY_HOLDER
  WHERE
    `CI_INSURED` IS NOT NULL
)
SELECT
  `POLICY_NO`,
  `MBRSHP_NO`,
  `CI_INSURED`
FROM CTE_CI_INSURED_POLICY_HOLDER
WHERE
  `RWN` = 1
"""), ['POLICY_NO', 'MBRSHP_NO', 'CI_INSURED'])
    df_row28 = talend_schema(df_row28, [('POLICY_NO', 'String'), ('MBRSHP_NO', 'String'), ('CI_INSURED', 'String')])
    # --- tPostgresqlInput tDBInput_3 (MR_MEMBER)
    df_row6 = by_position(read_sql(f"""
SELECT
  a.`CONT_NO`,
  a.`MBR_NO`,
  a.`REG_DATE`,
  a.`STATUS`,
  a.`COI`,
  0 AS `GPA_SUM_INSURED`,
  0 AS `GCC_SUM_INSURED`,
  CAST(a.`GROUP_SUM_INSURED` AS DECIMAL(15, 0)) AS `GROUP_SUM_INSURED`,
  a.`SUM_INSURED`,
  a.`TERM_DATE`,
  CASE WHEN a.`MBR_PA_OPTED` LIKE 'Y%' THEN 1 ELSE 0 END AS `MBR_PA_OPTED`,
  a.`STAFF_NO`,
  a.`DOB`,
  NULL AS `MBR_TERM_REASON`,
  a.`PREV_MBRSHP_NO`,
  a.`PREV_MBR_NO`,
  b.`EDESC`,
  CONCAT(
    COALESCE(a.`FIRST_NAME`, ''),
    ' ',
    COALESCE(a.`MIDDLE_NAME`, ''),
    ' ',
    COALESCE(a.`LAST_NAME`, '')
  ) AS `NAME`,
  c.`EDESC` AS relationship_with_proposer,
  a.`SP_EXCL_DESC` AS policy_exclusion,
  a.`MBR_SPLIT_DATE` AS member_split_reissue_date,
  a.`MBR_TYPE`,
  a.`EFF_DATE` AS member_effective_date,
  a.`SPLIT_APP_NO_GEN_DATE` AS split_app_no_gen_date, /* ,a.SUBSTRING(LPAD(\"MBR_NO\", 10, '0') FROM 1 FOR 7) */ /* CASE
       WHEN LENGTH(a.\"MBR_NO\") < 10 THEN cast (SUBSTRING(LPAD(a.\"MBR_NO\", 10, '0'), 1, 7) as varchar)
       ELSE cast (SUBSTRING(a.\"MBR_NO\", 1, 7) as varchar)
   END AS family_id, */
  a.`TERM_REINST_PROC_DATE` AS member_cancellation_date,
  a.`LOADING_PER_MEMBER` AS loading_per_member,
  a.`DATE_OF_JOINING` AS date_of_joining,
  a.`REFER_PREV_POLICY` AS previouspolicyindicator,
  CASE WHEN a.`MBR_CI_OPTED` = 'Y' THEN 1 ELSE 0 END AS mbr_ci_opted, /* a.\"INSURED_TYPE_CI\" as insured_type_ci, */ /* a.\"INSURED_TYPE_PA\" as insured_type_pa, */
  a.`MBR_HC_OPTED` AS health_coach_opted,
  a.`SEX` AS gender
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER AS a
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS b
  ON TRIM(b.`SYS_CODE`) = TRIM(a.`MBR_TYPE`) AND b.`SYS_TYPE` = 'MEMBER_TYPE'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS c
  ON TRIM(c.`SYS_CODE`) = TRIM(a.`PROPOSER_RELATION`)
  AND c.`SYS_TYPE` = 'PROPOSER_RELATION' /* where  a.\"CONT_NO\" in ('33069967') */ /* and a.\"MBR_NO\"   in  ('0023031015') */
"""), ['CONT_NO', 'MBR_NO', 'REG_DATE', 'STATUS', 'COI', 'GPA_SUM_INSURED', 'GCC_SUM_INSURED', 'GROUP_SUM_INSURED', 'SUM_INSURED', 'TERM_DATE', 'MBR_PA_OPTED', 'STAFF_NO', 'DOB', 'MBR_TERM_REASON', 'PREV_MBRSHP_NO', 'PREV_MBR_NO', 'EDESC', 'NAME', 'relationship_with_proposer', 'policy_exclusion', 'member_split_reissue_date', 'MBR_TYPE', 'member_effective_date', 'split_app_no_gen_date', 'member_cancellation_date', 'loading_per_member', 'date_of_joining', 'previouspolicyindicator', 'mbr_ci_opted', 'health_coach_opted', 'gender'])
    df_row6 = talend_schema(df_row6, [('CONT_NO', 'String'), ('MBR_NO', 'String'), ('REG_DATE', 'Date'), ('STATUS', 'String'), ('COI', 'String'), ('GPA_SUM_INSURED', 'BigDecimal'), ('GCC_SUM_INSURED', 'BigDecimal'), ('GROUP_SUM_INSURED', 'BigDecimal'), ('SUM_INSURED', 'BigDecimal'), ('TERM_DATE', 'Date'), ('MBR_PA_OPTED', 'Integer'), ('STAFF_NO', 'String'), ('DOB', 'Date'), ('MBR_TERM_REASON', 'String'), ('PREV_MBRSHP_NO', 'String'), ('PREV_MBR_NO', 'String'), ('EDESC', 'String'), ('NAME', 'String'), ('relationship_with_proposer', 'String'), ('policy_exclusion', 'String'), ('member_split_reissue_date', 'Date'), ('MBR_TYPE', 'String'), ('member_effective_date', 'Date'), ('split_app_no_gen_date', 'Date'), ('member_cancellation_date', 'Date'), ('loading_per_member', 'BigDecimal'), ('date_of_joining', 'Date'), ('previouspolicyindicator', 'String'), ('mbr_ci_opted', 'BigDecimal'), ('health_coach_opted', 'String'), ('gender', 'String')])
    # --- tPostgresqlInput tDBInput_4 (MR_CONTRACT)
    df_row9 = by_position(read_sql(f"""
SELECT
  `APP_NO`,
  `RENEW_YEAR_NO`,
  `CONT_NO`,
  `CONT_YYMM`,
  `EFF_DATE`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT /* where   \"CONT_NO\" in ('33069967') */
"""), ['APP_NO', 'RENEW_YEAR_NO', 'CONT_NO', 'CONT_YYMM', 'EFF_DATE'])
    df_row9 = talend_schema(df_row9, [('APP_NO', 'String'), ('RENEW_YEAR_NO', 'String'), ('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('EFF_DATE', 'Date')])
    # --- tPostgresqlInput tDBInput_5 (LatestRecord_B)
    df_row11 = by_position(read_sql(f"""
SELECT
  `CONT_NO`,
  `CONT_YYMM`,
  `UPD_DATE`,
  `TOTAL_ACC_NCB_AMT`
FROM (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    `UPD_DATE`,
    `TOTAL_ACC_NCB_AMT`,
    ROW_NUMBER() OVER (PARTITION BY `CONT_NO`, `MBR_NO` ORDER BY `UPD_DATE` DESC NULLS FIRST) AS rn
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_NO_CLAIM_BONUS
  WHERE
    `MBR_NO` IS NULL
) AS A
WHERE
  A.rn = 1
"""), ['CONT_NO', 'CONT_YYMM', 'UPD_DATE', 'TOTAL_ACC_NCB_AMT'])
    df_row11 = talend_schema(df_row11, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('UPD_DATE', 'Date'), ('TOTAL_ACC_NCB_AMT', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_8 (BT_PLAN)
    df_row13 = by_position(read_sql(f"""
SELECT
  A.`CONT_NO`,
  A.`CONT_YYMM`,
  CASE
    WHEN B.`PLAN_LIMIT` IS NULL
    THEN 0
    WHEN B.`PLAN_LIMIT` >= 99999999.99
    THEN 0
    ELSE B.`PLAN_LIMIT`
  END AS `PLAN_LIMIT`,
  B.`PROD_TYPE`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN AS B
INNER JOIN (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    MAX(`PLAN_ID`) AS `PLAN_ID`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONT_CLS
  GROUP BY
    `CONT_NO`,
    `CONT_YYMM`
) AS A
  ON A.`PLAN_ID` = B.`PLAN_ID` /* where   A.\"CONT_NO\" in ('33069967') */
"""), ['CONT_NO', 'CONT_YYMM', 'PLAN_LIMIT', 'PROD_TYPE'])
    df_row13 = talend_schema(df_row13, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('PLAN_LIMIT', 'BigDecimal'), ('PROD_TYPE', 'String')])
    # --- tMap tMap_1
    _m = df_row5.alias('row5')
    _lk = df_row6.alias('row6')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'MBR_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.cont_no")).eqNullSafe(F.col("row6.CONT_NO")) & (F.col("row5.member_no")).eqNullSafe(F.col("row6.MBR_NO")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.cont_no")).eqNullSafe(F.col("row11.CONT_NO")) & (F.col("row5.cont_yymm")).eqNullSafe(F.col("row11.CONT_YYMM")), 'left')
    _lk = df_row3.alias('row3')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM', 'MBR_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.cont_no")).eqNullSafe(F.col("row3.CONT_NO")) & (F.col("row5.cont_yymm")).eqNullSafe(F.col("row3.CONT_YYMM")) & (F.col("row5.member_no")).eqNullSafe(F.col("row3.MBR_NO")), 'left')
    _lk = df_row9.alias('row9')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.cont_no")).eqNullSafe(F.col("row9.CONT_NO")) & (F.col("row5.cont_yymm")).eqNullSafe(F.col("row9.CONT_YYMM")), 'left')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['CONT_NO', 'CONT_YYMM'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.cont_no")).eqNullSafe(F.col("row13.CONT_NO")) & (F.col("row5.cont_yymm")).eqNullSafe(F.col("row13.CONT_YYMM")), 'left')
    _lk = df_row23.alias('row23')
    _lk = dedupe_lookup(_lk, ['member_no', 'policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.member_no")).eqNullSafe(F.col("row23.member_no")) & (F.col("row5.policy_no")).eqNullSafe(F.col("row23.policy_number")), 'left')
    _lk = df_MR_MBR_CLS_CHG_HIST.alias('MR_MBR_CLS_CHG_HIST')
    _lk = dedupe_lookup(_lk, ['policy_no', 'MBR_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.policy_no")).eqNullSafe(F.col("MR_MBR_CLS_CHG_HIST.policy_no")) & (F.col("row5.member_no")).eqNullSafe(F.col("MR_MBR_CLS_CHG_HIST.MBR_NO")), 'left')
    _lk = df_row27.alias('row27')
    _lk = dedupe_lookup(_lk, ['POLICY_NO', 'MBRSHP_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.policy_no")).eqNullSafe(F.col("row27.POLICY_NO")) & (F.col("row5.membership_id")).eqNullSafe(F.col("row27.MBRSHP_NO")), 'left')
    _lk = df_row28.alias('row28')
    _lk = dedupe_lookup(_lk, ['POLICY_NO', 'MBRSHP_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.policy_no")).eqNullSafe(F.col("row28.POLICY_NO")) & (F.col("row5.membership_id")).eqNullSafe(F.col("row28.MBRSHP_NO")), 'left')
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("row5.transaction_status")), F.lit('F')).otherwise(F.col("row5.transaction_status")))
    df_copyOfreal_outp = _m.select(
    F.col("row5.membership_id").alias('membership_id'),
    F.col("row5.member_no").alias('member_no'),
    F.col("row5.mbr_risk_startdate").alias('member_start_date'),
    F.col("row6.REG_DATE").alias('member_inception_date'),
    F.when(F.coalesce(F.col("__var_var1") == F.lit('F'), F.lit(False)), F.col("row5.mbr_risk_enddate")).otherwise(F.col("row23.member_end_date")).alias('member_end_date'),
    F.col("row13.PLAN_LIMIT").alias('member_si'),
    F.col("row6.EDESC").alias('member_type'),
    F.col("row6.STATUS").alias('member_status'),
    F.col("row5.policy_no").alias('policy_number'),
    F.col("row6.COI").alias('certificate_number'),
    F.col("row6.GPA_SUM_INSURED").alias('gpa_sum_insured'),
    F.col("row6.GCC_SUM_INSURED").alias('gcc_sum_insured'),
    F.col("row6.GROUP_SUM_INSURED").alias('group_sum_insured'),
    F.col("row6.SUM_INSURED").alias('sum_insured'),
    concat_java(concat_java(F.col("row5.cont_no"), LEFT(F.col("row5.cont_yymm"), 4)), F.col("row9.RENEW_YEAR_NO")).alias('master_policy_number'),
    F.col("row5.cont_no").alias('cont_no'),
    F.col("row9.APP_NO").alias('application_number'),
    F.col("row13.PROD_TYPE").alias('product_code'),
    F.col("row6.TERM_DATE").alias('term_date'),
    F.col("row6.MBR_PA_OPTED").alias('mbr_pa_opted'),
    F.col("row6.STAFF_NO").alias('corp_employee_code'),
    F.lit(None).alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row6.DOB").alias('dob'),
    F.when(((~ISNULL(F.col("row5.mbr_risk_startdate"))) & (~ISNULL(F.col("row6.DOB")))), diffDateFloor(F.col("row5.mbr_risk_startdate"), F.col("row6.DOB"), 'yyyy')).otherwise(F.lit(None)).alias('age'),
    F.col("row6.MBR_TERM_REASON").alias('cancellation_reason'),
    F.col("row5.create_date_src").alias('create_date_src'),
    F.col("row5.upd_date_src").alias('upd_date_src'),
    F.col("row6.PREV_MBRSHP_NO").alias('prev_membership_id'),
    F.col("row6.PREV_MBR_NO").alias('prev_member_no'),
    F.lit(None).alias('member_1st_inception_date'),
    F.col("row5.cont_yymm").alias('cont_yymm'),
    F.col("row6.NAME").alias('name'),
    F.col("row5.replicationdatetime").alias('replicationdatetime'),
    F.col("row6.relationship_with_proposer").alias('relationship_with_proposer'),
    F.col("row6.policy_exclusion").alias('policy_exclusion'),
    F.col("row6.member_split_reissue_date").alias('member_split_reissue_date'),
    F.when((~ISNULL(F.col("row3.TOTAL_ACC_NCB_AMT"))), F.col("row3.TOTAL_ACC_NCB_AMT")).otherwise(F.when((F.col("row6.MBR_TYPE").isNotNull() & (F.coalesce(F.lit('E') == F.col("row6.MBR_TYPE"), F.lit(False)) | F.coalesce(F.lit('A') == F.col("row6.MBR_TYPE"), F.lit(False)))), F.when((~ISNULL(F.col("row11.TOTAL_ACC_NCB_AMT"))), F.col("row11.TOTAL_ACC_NCB_AMT")).otherwise(F.lit(Decimal(0)))).otherwise(F.lit(Decimal(0)))).alias('cumulative_bonus'),
    F.col("row6.member_effective_date").alias('member_effective_date'),
    F.col("row5.cont_no").alias('family_id'),
    F.col("row6.split_app_no_gen_date").alias('split_app_no_gen_date'),
    F.col("row6.member_cancellation_date").alias('member_cancellation_date'),
    F.col("row5.net_premium").alias('net_premium'),
    F.col("row5.transaction_status_upd").alias('transaction_status'),
    F.col("row6.loading_per_member").alias('loading_per_member'),
    F.col("row6.date_of_joining").alias('date_of_joining'),
    F.col("row6.previouspolicyindicator").alias('previouspolicyindicator'),
    F.col("row28.CI_INSURED").alias('insured_type_ci'),
    F.col("row27.PA_INSURED").alias('insured_type_pa'),
    F.col("row6.mbr_ci_opted").alias('mbr_ci_opted'),
    F.col("MR_MBR_CLS_CHG_HIST.PREV_CLS_EFF_DATE").alias('prev_cls_eff_date'),
    F.col("row6.health_coach_opted").alias('health_coach_opted'),
    F.col("row6.gender").alias('gender')
)
    df_out1 = _m.filter(ISNULL(F.col("row6.REG_DATE"))).select(
    F.col("row5.cont_no").alias('CONT_NO'),
    F.col("row5.member_no").alias('MBR_NO'),
    F.col("row6.REG_DATE").alias('REG_DATE'),
    F.col("row6.DOB").alias('DOB'),
    F.col("row5.replicationdatetime").alias('replicationdatetime'),
    getCurrentDate().alias('load_date')
)
    # --- tPostgresqlOutput tDBOutput_3 (policy_member_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfreal_outp.select(F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("member_start_date").alias("member_start_date"), F.col("member_inception_date").alias("member_inception_date"), F.col("member_end_date").alias("member_end_date"), F.col("member_si").alias("member_si"), F.col("member_type").alias("member_type"), F.col("member_status").alias("member_status"), F.col("policy_number").alias("policy_number"), F.col("certificate_number").alias("certificate_number"), F.col("gpa_sum_insured").alias("gpa_sum_insured"), F.col("gcc_sum_insured").alias("gcc_sum_insured"), F.col("group_sum_insured").alias("group_sum_insured"), F.col("sum_insured").alias("sum_insured"), F.col("master_policy_number").alias("master_policy_number"), F.col("cont_no").alias("cont_no"), F.col("application_number").alias("application_number"), F.col("product_code").alias("product_code"), F.col("term_date").alias("term_date"), F.col("mbr_pa_opted").alias("mbr_pa_opted"), F.col("corp_employee_code").alias("corp_employee_code"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("cancellation_reason").alias("cancellation_reason"), F.col("create_date_src").alias("create_date_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("prev_membership_id").alias("prev_membership_id"), F.col("prev_member_no").alias("prev_member_no"), F.col("member_1st_inception_date").alias("member_1st_inception_date"), F.col("cont_yymm").alias("cont_yymm"), F.col("name").alias("name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("policy_exclusion").alias("policy_exclusion"), F.col("member_split_reissue_date").alias("member_split_reissue_date"), F.col("cumulative_bonus").alias("cumulative_bonus"), F.col("member_effective_date").alias("member_effective_date"), F.col("family_id").alias("family_id"), F.col("split_app_no_gen_date").alias("split_app_no_gen_date"), F.col("member_cancellation_date").alias("member_cancellation_date"), F.col("net_premium").alias("net_premium"), F.col("transaction_status").alias("transaction_status"), F.col("loading_per_member").alias("loading_per_member"), F.col("date_of_joining").alias("date_of_joining"), F.col("previouspolicyindicator").alias("previouspolicyindicator"), F.col("insured_type_ci").alias("insured_type_ci"), F.col("insured_type_pa").alias("insured_type_pa"), F.col("mbr_ci_opted").alias("mbr_ci_opted"), F.col("prev_cls_eff_date").alias("prev_cls_eff_date"), F.col("health_coach_opted").alias("health_coach_opted"), F.col("gender").alias("gender")), _t, 'UPDATE_OR_INSERT', keys=['member_no', 'policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_5 (exception_table)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.policy_member_inception_exception"
    create_table_if_not_exists(df_out1.select(F.col("CONT_NO").alias("cont_no"), F.col("MBR_NO").alias("mbr_no"), F.col("REG_DATE").alias("reg_date"), F.col("DOB").alias("dob"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("load_date").alias("load_date")), _t)
    _res = write_delta(df_out1.select(F.col("CONT_NO").alias("cont_no"), F.col("MBR_NO").alias("mbr_no"), F.col("REG_DATE").alias("reg_date"), F.col("DOB").alias("dob"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("load_date").alias("load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBInput_9()  # SUBJOB_OK tDBInput_2 -> tDBInput_9

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_9 (policy_member_premium_deletion_status)
    df_row22 = by_position(read_sql(f"""
WITH dataset AS (
  SELECT DISTINCT
    policy_no,
    member_no
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    source_application = 'Maximus'
    AND (
      upd_date_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR last_upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
)
SELECT
  a.member_no,
  a.policy_no,
  COUNT(*) AS cn,
  COUNT(CASE WHEN a.deletion_status = 'Y' THEN 1 END) AS cn1
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium AS a
INNER JOIN dataset AS b
  ON a.policy_no = b.policy_no AND a.member_no = b.member_no
GROUP BY
  a.member_no,
  a.policy_no
HAVING
  COUNT(*) = COUNT(CASE WHEN a.deletion_status = 'Y' THEN 1 END)
"""), ['member_no', 'policy_no'])
    df_row22 = talend_schema(df_row22, [('member_no', 'String'), ('policy_no', 'String')])
    # --- tMap tMap_2
    _m = df_row22.alias('row22')
    df_out3 = _m.select(
    F.col("row22.member_no").alias('member_no'),
    F.col("row22.policy_no").alias('policy_number'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_4 (policy_member_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out3.select(F.col("member_no").alias("member_no"), F.col("policy_number").alias("policy_number"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['member_no', 'policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.hist_table_name}` (
  membership_id,
  member_no,
  member_start_date,
  member_inception_date,
  member_end_date,
  member_si,
  member_type,
  member_status,
  policy_number,
  certificate_number,
  gpa_sum_insured,
  gcc_sum_insured,
  group_sum_insured,
  sum_insured,
  master_policy_number,
  cont_no,
  application_number,
  product_code,
  term_date,
  mbr_pa_opted,
  corp_employee_code,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  dob,
  age,
  cancellation_reason,
  create_date_src,
  upd_date_src,
  member_1st_inception_date,
  prev_membership_id,
  prev_member_no,
  cont_yymm,
  name,
  replicationdatetime,
  relationship_with_proposer,
  policy_exclusion,
  member_split_reissue_date,
  cumulative_bonus,
  member_effective_date,
  family_id,
  split_app_no_gen_date,
  member_cancellation_date,
  net_premium,
  loading_per_member,
  date_of_joining,
  previouspolicyindicator,
  insured_type_ci,
  insured_type_pa,
  mbr_ci_opted,
  prev_cls_eff_date,
  health_coach_opted
)
SELECT
  membership_id,
  member_no,
  member_start_date,
  member_inception_date,
  member_end_date,
  member_si,
  member_type,
  member_status,
  policy_number,
  certificate_number,
  gpa_sum_insured,
  gcc_sum_insured,
  group_sum_insured,
  sum_insured,
  master_policy_number,
  cont_no,
  application_number,
  product_code,
  term_date,
  mbr_pa_opted,
  corp_employee_code,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  dob,
  age,
  cancellation_reason,
  create_date_src,
  upd_date_src,
  member_1st_inception_date,
  prev_membership_id,
  prev_member_no,
  cont_yymm,
  name,
  replicationdatetime,
  relationship_with_proposer,
  policy_exclusion,
  member_split_reissue_date,
  cumulative_bonus,
  member_effective_date,
  family_id,
  split_app_no_gen_date,
  member_cancellation_date,
  net_premium,
  loading_per_member,
  date_of_joining,
  previouspolicyindicator,
  insured_type_ci,
  insured_type_pa,
  mbr_ci_opted,
  prev_cls_eff_date,
  health_coach_opted
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}' AND source_application = '{context.source_system}'
""")

def sj_tDBInput_15():
    """Talend subjob starting at tDBInput_15."""
    globalMap["__current_component"] = 'tDBInput_15'
    # --- tPostgresqlInput tDBInput_15 (policy_member_premium)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row24 = by_position(read_sql(f"""
SELECT
  member_no,
  cont_no,
  cont_yymm,
  policy_no
FROM (
  SELECT
    member_no,
    cont_no,
    cont_yymm,
    policy_no,
    upd_date_src,
    last_upd_date,
    replicationdatetime,
    ROW_NUMBER() OVER (
      PARTITION BY policy_no, member_no
      ORDER BY `create_date_src` DESC NULLS FIRST, `upd_date_src` DESC NULLS FIRST, `last_upd_date` DESC NULLS FIRST
    ) AS rwn
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
  WHERE
    source_application = 'Maximus' /* 28603337 */
    AND COALESCE(deletion_status, 'no') <> 'Y'
) AS kk
WHERE
  rwn = 1
  AND (
    `upd_date_src` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `replicationdatetime` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `last_upd_date` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR CONCAT(COALESCE(cont_no, ''), COALESCE(member_no, '')) IN (
      SELECT
        key1
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.lookup_table1}`
    )
  )
"""), ['member_no', 'cont_no', 'cont_yymm', 'policy_no'])
    df_row24 = talend_schema(df_row24, [('member_no', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('policy_no', 'String')])
    # --- tPostgresqlOutput tDBOutput_6 (policy_member_premium_eff_date_patch_hist)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row24.select(F.col("member_no").alias("member_no"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("policy_no").alias("policy_no")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    sj_tDBInput_2()  # SUBJOB_OK tDBInput_15 -> tDBInput_2

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (postgre_stg_log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass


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
