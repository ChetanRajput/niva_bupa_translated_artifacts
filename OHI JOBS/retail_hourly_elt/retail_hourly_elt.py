# Databricks notebook source
# Translated from Talend job retail_hourly_elt 0.5 (OHI JOBS/retail_hourly_elt/process/retail_hourly_elt_0.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'retail_hourly_elt'
CONTEXT_TYPES = {'control_table': 'String',
 'endtime': 'Date',
 'error_logs_table': 'String',
 'logdbdatabase': 'String',
 'logdbport': 'String',
 'logdbschema': 'String',
 'logdbserver': 'String',
 'logdbusername': 'String',
 'logjavaurl': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'dayscount': 'Integer',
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
 'targetdbmainschema3': 'String',
 'targetdbmainschema2': 'String',
 'incremental_end_datetime': 'String',
 'config_file_path': 'String',
 'sourcedbmainschema3': 'String'}
CONTEXT_DEFAULTS = {'control_table': 'control_prod',
 'endtime': None,
 'error_logs_table': 'error_logs',
 'logdbdatabase': None,
 'logdbport': None,
 'logdbschema': None,
 'logdbserver': None,
 'logdbusername': None,
 'logjavaurl': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'source_system2': None,
 'sourcedbmainschema2': 'OTC',
 'dayscount': None,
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
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'last_load_date': None,
 'load_from_date': '01-01-1900 00:00',
 'source_system': 'WDMS',
 'source_table_name': 'W_NB_Prop_Details_Table',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'WDMS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'table_name': None,
 'target_table_name': 'retail_hourly_elt',
 'targetdbmainschema3': 'cur_sales',
 'targetdbmainschema2': 'cur_mdm_master',
 'incremental_end_datetime': None,
 'config_file_path': '"/home/nivanewbi/context_retail_hourly_elt.csv"',
 'sourcedbmainschema3': 'LIBRA'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.logdbpassword = get_secret(dbutils, 'logdbpassword', env)  # enable if a non-Delta source needs it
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
    context.source_table_name = 'W_NB_Prop_Details_Table'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    globalMap['tDBOutput_6_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_7_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_7_NB_LINE_INSERTED'] = int('0')
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_5()  # SUBJOB_OK tJava_1 -> tJava_5

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # COMPONENT_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_6()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_6

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_ods)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_3 -> tJava_4
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_2

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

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

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_5 -> tDBInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_5 -> tJava_6

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_1
    sj_tJava_7()  # SUBJOB_OK tJava_6 -> tJava_7

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_11
        sj_tJava_11()
    if context.incrementalload:  # RunIf tJava_7 -> tJava_13
        sj_tJava_13()
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tJava_10()  # SUBJOB_OK tJava_8 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3
    sj_tJava_9()  # SUBJOB_OK tJava_10 -> tJava_9

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row8 = by_position(read_sql(f"""
/* '2025-04-01 00:00:00' */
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

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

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
    globalMap['recordCount'] = globalMap.get('tDBOutput_6_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_6()  # SUBJOB_OK tDBClose_4 -> tDBClose_6

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_5()  # COMPONENT_OK tJava_12 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_5():
    """Talend subjob starting at tDBConnection_5."""
    globalMap["__current_component"] = 'tDBConnection_5'
    try:
        # --- tPostgresqlConnection tDBConnection_5 (postgre_ods)
        # tPostgresqlConnection tDBConnection_5: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_12()  # COMPONENT_ERROR tDBConnection_5 -> tJava_12
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_5 -> tDBConnection_3

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_4

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBClose_6():
    """Talend subjob starting at tDBClose_6."""
    globalMap["__current_component"] = 'tDBClose_6'
    # --- tPostgresqlClose tDBClose_6 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_6: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_7()  # COMPONENT_OK tJava_13 -> tDBInput_7
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_13 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_7_NB_LINE_UPDATED')

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_11 (agent_hierarchy)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_agent_hierarchy = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(agent_code)) AS agent_code,
  agent_supervisor
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_hierarchy /* limit 100 */
"""), ['agent_code', 'agent_supervisor'])
    df_agent_hierarchy = talend_schema(df_agent_hierarchy, [('agent_code', 'String'), ('agent_supervisor', 'String')])
    # --- tPostgresqlInput tDBInput_12 (agent_to_channel_temp)
    # schema cur_sales resolved at translation time from context.targetdbmainschema3
    df_agent_to_channel_temp = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(agent_code)) AS agent_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
WHERE
  logic IS NULL /* limit 100 */
"""), ['agent_code', 'sub_channel_id'])
    df_agent_to_channel_temp = talend_schema(df_agent_to_channel_temp, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_13 (employee_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_employee_master = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(employee_code)) AS employee_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master /* limit 100 */
"""), ['employee_code', 'sub_channel_id'])
    df_employee_master = talend_schema(df_employee_master, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_14 (channel_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_channel_master = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master /* limit 100 */
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_channel_master = talend_schema(df_channel_master, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_15 (channel_master2)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_channel_master2 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master /* limit 100 */
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_channel_master2 = talend_schema(df_channel_master2, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_18 (HDFC_COM_Client_Policy)
    # schema OTC resolved at translation time from context.sourcedbmainschema2
    df_HDFC_COM_Client_Policy = by_position(read_sql(f"""
SELECT
  `ApplicationNumber`,
  `CreatedBy`
FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Policy
WHERE
  `ApplicationNumber` IS NOT NULL /* limit 100 */
"""), ['ApplicationNumber', 'CreatedBy'])
    df_HDFC_COM_Client_Policy = talend_schema(df_HDFC_COM_Client_Policy, [('ApplicationNumber', 'String'), ('CreatedBy', 'String')])
    # --- tPostgresqlInput tDBInput_19 (BANCA_COM_Client_Policy)
    # schema OTC resolved at translation time from context.sourcedbmainschema2
    df_BANCA_COM_Client_Policy = by_position(read_sql(f"""
SELECT
  `ApplicationNumber`
FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy
WHERE
  `ApplicationNumber` IS NOT NULL /* limit 100 */
"""), ['ApplicationNumber'])
    df_BANCA_COM_Client_Policy = talend_schema(df_BANCA_COM_Client_Policy, [('ApplicationNumber', 'String')])
    # --- tPostgresqlInput tDBInput_20 (BANCA_COM_Portability_PreviousPolicyDetail)
    # schema OTC resolved at translation time from context.sourcedbmainschema2
    df_BANCA_COM_Portability_PreviousPolicyDetail = by_position(read_sql(f"""
SELECT
  `ApplicationNumber`,
  `prev_insurer_name`
FROM (
  SELECT
    `ApplicationNumber`,
    `InsurerName` AS prev_insurer_name,
    `CreatedOn`,
    ROW_NUMBER() OVER (
      PARTITION BY `ApplicationNumber`
      ORDER BY `ApplicationNumber` NULLS LAST, `CreatedOn` DESC NULLS FIRST
    ) AS rk
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Portability_PreviousPolicyDetail
) AS kk
WHERE
  `rk` = 1 /* and \"ApplicationNumber\" in ('910301084332','910301121263') */ /* limit 100; */
"""), ['ApplicationNumber', 'prev_insurer_name'])
    df_BANCA_COM_Portability_PreviousPolicyDetail = talend_schema(df_BANCA_COM_Portability_PreviousPolicyDetail, [('ApplicationNumber', 'String'), ('prev_insurer_name', 'String')])
    # --- tPostgresqlInput tDBInput_21 (W_NB_Member_Details_And_MedHistory)
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    df_W_NB_Member_Details_And_MedHistory = by_position(read_sql(f"""
SELECT DISTINCT
  `W_NB_WIName`,
  `policy_nol`,
  `dob`
FROM (
  SELECT
    `W_NB_WIName`,
    COUNT(`W_NB_Member_ID`) OVER (PARTITION BY `W_NB_WIName` ORDER BY `W_NB_WIName` NULLS LAST) AS policy_nol,
    CASE
      WHEN `W_NB_Is_Proposer` = 'Yes'
      THEN MAX(`W_NB_DOB_date`) OVER (PARTITION BY `W_NB_Is_Proposer`)
    END AS dob
  FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_Member_Details_And_MedHistory_Table
) AS bb
"""), ['W_NB_WIName', 'policy_nol', 'dob'])
    df_W_NB_Member_Details_And_MedHistory = talend_schema(df_W_NB_Member_Details_And_MedHistory, [('W_NB_WIName', 'String'), ('policy_nol', 'BigDecimal'), ('dob', 'Date')])
    # --- tPostgresqlInput tDBInput_22 (W_NB_Plan_Details_Table)
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    df_W_NB_Plan_Details_Table = by_position(read_sql(f"""
SELECT
  `W_NB_WIName`,
  `W_NB_ISSUED_DATE` AS policy_issuance_date,
  `W_NB_CONT_VARIANT` AS plan_variant
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_Plan_Details_Table
"""), ['W_NB_WIName', 'policy_issuance_date', 'plan_variant'])
    df_W_NB_Plan_Details_Table = talend_schema(df_W_NB_Plan_Details_Table, [('W_NB_WIName', 'String'), ('policy_issuance_date', 'Date'), ('plan_variant', 'String')])
    # --- tPostgresqlInput tDBInput_23 (W_NB_Payment_Details)
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    df_W_NB_Payment_Details = by_position(read_sql(f"""
SELECT
  `W_NB_WIName`,
  `W_NB_Account_NUMBER` AS bank_account_number
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_Payment_Details
"""), ['W_NB_WIName', 'bank_account_number'])
    df_W_NB_Payment_Details = talend_schema(df_W_NB_Payment_Details, [('W_NB_WIName', 'String'), ('bank_account_number', 'String')])
    # --- tPostgresqlInput tDBInput_24 (BANCA_COM_Client_Lead)
    # schema OTC resolved at translation time from context.sourcedbmainschema2
    df_BANCA_COM_Client_Lead = by_position(read_sql(f"""
SELECT
  `MaxAppNo`,
  `lead_created_by`,
  `bankleadid`,
  `lead_id`
FROM (
  SELECT
    `MaxAppNo`,
    `LEADOWNERID` AS lead_created_by,
    `BankLeadId` AS bankleadid,
    `LeadID` AS lead_id,
    ROW_NUMBER() OVER (
      PARTITION BY `MaxAppNo`
      ORDER BY `MaxAppNo` NULLS LAST, `CreatedDate` DESC NULLS FIRST
    ) AS rk
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Lead
  WHERE
    `MaxAppNo` IS NOT NULL
) AS kk
WHERE
  `rk` = 1
"""), ['MaxAppNo', 'lead_created_by', 'bankleadid', 'lead_id'])
    df_BANCA_COM_Client_Lead = talend_schema(df_BANCA_COM_Client_Lead, [('MaxAppNo', 'String'), ('lead_created_by', 'String'), ('bankleadid', 'String'), ('lead_id', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_25 (CRS_TR_COLLECTIONDETAIL)
    # schema LIBRA resolved at translation time from context.sourcedbmainschema3
    # schema LIBRA resolved at translation time from context.sourcedbmainschema3
    # schema LIBRA resolved at translation time from context.sourcedbmainschema3
    df_CRS_TR_COLLECTIONDETAIL = by_position(read_sql(f"""
/* a.collectionid, */
SELECT
  a.`APPLID`,
  b.mode_of_payment,
  b.transaction_ref_num,
  b.receipt_date
FROM (
  SELECT
    MIN(`COLLECTIONID`) OVER (PARTITION BY `APPLID`) AS collectionid,
    `APPLID`
  FROM `nivabupa_{env}_libra_catalog`.nivabupa_libra_raw.CRS_TR_COLLECTIONDETAIL
) AS a
LEFT JOIN (
  SELECT
    c.`COLLECTIONID`,
    p.`PAYMODENAME` AS mode_of_payment,
    c.`RECEIPT_REF` AS transaction_ref_num,
    CASE
      WHEN c.`INSTRUMENTDATE` IS NULL
      THEN c.`COLLECTIONDATE`
      ELSE c.`INSTRUMENTDATE`
    END AS receipt_date
  FROM `nivabupa_{env}_libra_catalog`.nivabupa_libra_raw.CRS_TR_COLLECTION AS c
  LEFT JOIN `nivabupa_{env}_libra_catalog`.nivabupa_libra_raw.CRS_MT_PAYMODE AS p
    ON c.`PAYMODEID` = p.`PAYMODEID`
) AS b
  ON a.collectionid = b.`COLLECTIONID`
"""), ['APPLID', 'mode_of_payment', 'transaction_ref_num', 'receipt_date'])
    df_CRS_TR_COLLECTIONDETAIL = talend_schema(df_CRS_TR_COLLECTIONDETAIL, [('APPLID', 'String'), ('mode_of_payment', 'String'), ('transaction_ref_num', 'String'), ('receipt_date', 'Date')])
    # --- tPostgresqlInput tDBInput_7 (W_NB_Prop_Details_Table)
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    df_row2 = by_position(read_sql(f"""
SELECT
  a.`W_NB_WIName` AS application_form_id,
  b.`W_NB_AppID` AS application_id,
  b.`W_NB_ApplicationNo` AS application_no,
  b.`W_NB_CaseLogging_DateTime` AS application_logged_date,
  b.`W_NB_Case_Type` AS business_type,
  b.`W_NB_PRODUCT` AS name_of_the_product,
  b.`W_NB_CurrWSName` AS application_status, /* a.\"W_NB_Agent_Code\" as application_status, */
  CASE
    WHEN b.`W_NB_Premium_Amt` IS NULL OR b.`W_NB_Premium_Amt` = 0
    THEN b.`w_nb_Premium_DE1`
    ELSE b.`W_NB_Premium_Amt`
  END AS gross_premium,
  CASE
    WHEN CAST(b.`W_NB_CaseLogging_DateTime` AS DATE) < '2025-09-22'
    THEN CASE
      WHEN b.`W_NB_Premium_Amt` IS NULL OR b.`W_NB_Premium_Amt` = 0
      THEN b.`w_nb_Premium_DE1` / 1.18
      ELSE b.`W_NB_Premium_Amt` / 1.18
    END
    ELSE CASE
      WHEN b.`W_NB_Premium_Amt` IS NULL OR b.`W_NB_Premium_Amt` = 0
      THEN b.`w_nb_Premium_DE1`
      ELSE b.`W_NB_Premium_Amt`
    END
  END AS net_premium, /* (case when b.\"W_NB_Premium_Amt\" IS NULL or b.\"W_NB_Premium_Amt\"=0 THEN b.\"w_nb_Premium_DE1\" */ /* else b.\"W_NB_Premium_Amt\" end)/1.18  as net_premium, */
  a.`W_NB_Create_DATETIME` AS create_datetime_src,
  a.`W_NB_Update_DATETIME` AS upd_datetime_src,
  a.`REPLICATIONDATETIME` AS replicationdatetime1,
  b.`REPLICATIONDATETIME` AS replicationdatetime2,
  'WDMS' AS source_application,
  TRIM(UPPER(a.`W_NB_Agent_Code`)) AS agent_code,
  a.`W_NB_AM_RM_CODE_LOOKUP` AS w_nb_am_rm_code_lookup, /* a.\"W_NB_AM_RM_LOOKUP\" as w_nb_am_rm_lookup, */
  a.`W_NB_DST_Code`,
  a.`W_NB_Telesales_Code`,
  a.`W_NB_AM_RM_Code`,
  a.`W_NB_MB_RM_CODE`,
  CASE
    WHEN TRIM(a.`W_NB_Channel`) IN ('Telesales', 'TeleSales', 'Internal employee')
    THEN 'Telesales'
    WHEN TRIM(a.`W_NB_Channel`) IN ('DST')
    THEN 'DST'
    ELSE a.`W_NB_Channel`
  END AS W_NB_Channel,
  a.`W_NB_SUB_CHANNEL`,
  a.`W_NB_BANCA_BRANCH_CODE` AS e_branch_code,
  a.`W_NB_LG_CODE` AS partner_fls,
  b.`W_NB_WICreation_Mode` AS source_system,
  a.`W_NB_Is_Portability` AS port_flag,
  a.`W_NB_SP_CODE`,
  b.`w_nb_policy_no` AS policy_number,
  b.`W_NB_Remarks` AS work_item_Remarks,
  b.`W_NB_ProposerName` AS proposor_name
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_Prop_Details_Table AS a
INNER JOIN `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_EXT_Table AS b
  ON a.`W_NB_WIName` = b.`W_NB_WIName`
/* and a.\"W_NB_Create_DATETIME\">='2024-12-01 00:00:00' */
WHERE
  (
    a.`W_NB_Update_DATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR b.`W_NB_Update_DATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR b.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  ) /* limit 2000 */
"""), ['application_form_id', 'application_id', 'application_no', 'application_logged_date', 'business_type', 'name_of_the_product', 'application_status', 'gross_premium', 'net_premium', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime1', 'replicationdatetime2', 'source_application', 'agent_code', 'w_nb_am_rm_code_lookup', 'W_NB_DST_Code', 'W_NB_Telesales_Code', 'W_NB_AM_RM_Code', 'W_NB_MB_RM_CODE', 'W_NB_Channel', 'W_NB_SUB_CHANNEL', 'e_branch_code', 'partner_fls', 'source_system', 'port_flag', 'W_NB_SP_CODE', 'policy_number', 'work_item_Remarks', 'proposor_name'])
    df_row2 = talend_schema(df_row2, [('application_form_id', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('application_logged_date', 'Date'), ('business_type', 'String'), ('name_of_the_product', 'String'), ('application_status', 'String'), ('gross_premium', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime1', 'Date'), ('replicationdatetime2', 'Date'), ('source_application', 'String'), ('agent_code', 'String'), ('w_nb_am_rm_code_lookup', 'String'), ('W_NB_DST_Code', 'String'), ('W_NB_Telesales_Code', 'String'), ('W_NB_AM_RM_Code', 'String'), ('W_NB_MB_RM_CODE', 'String'), ('W_NB_Channel', 'String'), ('W_NB_SUB_CHANNEL', 'String'), ('e_branch_code', 'String'), ('partner_fls', 'String'), ('source_system', 'String'), ('port_flag', 'String'), ('W_NB_SP_CODE', 'String'), ('policy_number', 'String'), ('work_item_Remarks', 'String'), ('proposor_name', 'String')])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    _lk = df_W_NB_Member_Details_And_MedHistory.alias('W_NB_Member_Details_And_MedHistory')
    _lk = dedupe_lookup(_lk, ['W_NB_WIName'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.application_form_id")).eqNullSafe(F.col("W_NB_Member_Details_And_MedHistory.W_NB_WIName")), 'left')
    _lk = df_W_NB_Plan_Details_Table.alias('W_NB_Plan_Details_Table')
    _lk = dedupe_lookup(_lk, ['W_NB_WIName'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.application_form_id")).eqNullSafe(F.col("W_NB_Plan_Details_Table.W_NB_WIName")), 'left')
    _lk = df_W_NB_Payment_Details.alias('W_NB_Payment_Details')
    _lk = dedupe_lookup(_lk, ['W_NB_WIName'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.application_form_id")).eqNullSafe(F.col("W_NB_Payment_Details.W_NB_WIName")), 'left')
    _lk = df_HDFC_COM_Client_Policy.alias('HDFC_COM_Client_Policy')
    _lk = dedupe_lookup(_lk, ['ApplicationNumber'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.application_no")).eqNullSafe(F.col("HDFC_COM_Client_Policy.ApplicationNumber")), 'left')
    _lk = df_BANCA_COM_Client_Policy.alias('BANCA_COM_Client_Policy')
    _lk = dedupe_lookup(_lk, ['ApplicationNumber'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.application_no")).eqNullSafe(F.col("BANCA_COM_Client_Policy.ApplicationNumber")), 'left')
    _lk = df_BANCA_COM_Portability_PreviousPolicyDetail.alias('BANCA_COM_Portability_PreviousPolicyDetail')
    _lk = dedupe_lookup(_lk, ['ApplicationNumber'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("BANCA_COM_Client_Policy.ApplicationNumber")).eqNullSafe(F.col("BANCA_COM_Portability_PreviousPolicyDetail.ApplicationNumber")), 'left')
    _lk = df_BANCA_COM_Client_Lead.alias('BANCA_COM_Client_Lead')
    _lk = dedupe_lookup(_lk, ['MaxAppNo'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.application_no")).eqNullSafe(F.col("BANCA_COM_Client_Lead.MaxAppNo")), 'left')
    _lk = df_CRS_TR_COLLECTIONDETAIL.alias('CRS_TR_COLLECTIONDETAIL')
    _lk = dedupe_lookup(_lk, ['APPLID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.application_id")).eqNullSafe(F.col("CRS_TR_COLLECTIONDETAIL.APPLID")), 'left')
    _lk = df_agent_hierarchy.alias('agent_hierarchy')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.agent_code")).eqNullSafe(F.col("agent_hierarchy.agent_code")), 'left')
    _lk = df_agent_to_channel_temp.alias('agent_to_channel_temp')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.agent_code")).eqNullSafe(F.col("agent_to_channel_temp.agent_code")), 'left')
    _lk = df_channel_master.alias('channel_master')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("agent_to_channel_temp.sub_channel_id")).eqNullSafe(F.col("channel_master.sub_channel_id")), 'left')
    _lk = df_employee_master.alias('employee_master')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (UPCASE(TRIM(F.when(F.when(ISNULL(F.col("row2.agent_code")), F.lit(False)).otherwise(((F.coalesce(F.col("row2.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row2.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & ((~ISNULL(F.col("row2.w_nb_am_rm_code_lookup"))) & (F.length(TRIM(F.col("row2.w_nb_am_rm_code_lookup"))) > F.lit(0))))), F.col("row2.w_nb_am_rm_code_lookup")).otherwise(F.when(F.when(ISNULL(F.col("row2.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row2.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row2.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & (ISNULL(F.col("row2.w_nb_am_rm_code_lookup")) | (F.length(TRIM(F.col("row2.w_nb_am_rm_code_lookup"))) == 0))) & ((~ISNULL(F.col("row2.W_NB_DST_Code"))) & (F.length(TRIM(F.col("row2.W_NB_DST_Code"))) > F.lit(0))))), F.col("row2.W_NB_DST_Code")).otherwise(F.when(F.when(ISNULL(F.col("row2.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row2.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row2.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & (ISNULL(F.col("row2.w_nb_am_rm_code_lookup")) | (F.length(TRIM(F.col("row2.w_nb_am_rm_code_lookup"))) == 0))) & ((~ISNULL(F.col("row2.W_NB_Telesales_Code"))) & (F.length(TRIM(F.col("row2.W_NB_Telesales_Code"))) > F.lit(0))))), F.col("row2.W_NB_Telesales_Code")).otherwise(F.when(F.when(ISNULL(F.col("row2.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row2.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row2.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & ISNULL(F.col("row2.w_nb_am_rm_code_lookup"))) & ((~ISNULL(F.col("row2.W_NB_AM_RM_Code"))) & (F.length(TRIM(F.col("row2.W_NB_AM_RM_Code"))) > F.lit(0))))), F.col("row2.W_NB_AM_RM_Code")).otherwise(F.when(((~ISNULL(F.col("agent_hierarchy.agent_supervisor"))) & (F.length(TRIM(F.col("agent_hierarchy.agent_supervisor"))) > F.lit(0))), F.col("agent_hierarchy.agent_supervisor")).otherwise(F.when((ISNULL(F.col("agent_hierarchy.agent_supervisor")) & ((~ISNULL(F.col("row2.W_NB_DST_Code"))) & (F.length(TRIM(F.col("row2.W_NB_DST_Code"))) > F.lit(0)))), F.col("row2.W_NB_DST_Code")).otherwise(F.when((ISNULL(F.col("agent_hierarchy.agent_supervisor")) & ((~ISNULL(F.col("row2.W_NB_Telesales_Code"))) & (F.length(TRIM(F.col("row2.W_NB_Telesales_Code"))) > F.lit(0)))), F.col("row2.W_NB_Telesales_Code")).otherwise(F.when((ISNULL(F.col("agent_hierarchy.agent_supervisor")) & ((~ISNULL(F.col("row2.W_NB_AM_RM_Code"))) & (F.length(TRIM(F.col("row2.W_NB_AM_RM_Code"))) > F.lit(0)))), F.col("row2.W_NB_AM_RM_Code")).otherwise(F.col("row2.W_NB_MB_RM_CODE")))))))))))).eqNullSafe(F.col("employee_master.employee_code")), 'left')
    _lk = df_channel_master2.alias('channel_master2')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("employee_master.sub_channel_id")).eqNullSafe(F.col("channel_master2.sub_channel_id")), 'left')
    _m = _m.withColumn("__var_emp_code", UPCASE(TRIM(F.when(F.when(ISNULL(F.col("row2.agent_code")), F.lit(False)).otherwise(((F.coalesce(F.col("row2.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row2.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & ((~ISNULL(F.col("row2.w_nb_am_rm_code_lookup"))) & (F.length(TRIM(F.col("row2.w_nb_am_rm_code_lookup"))) > F.lit(0))))), F.col("row2.w_nb_am_rm_code_lookup")).otherwise(F.when(F.when(ISNULL(F.col("row2.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row2.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row2.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & (ISNULL(F.col("row2.w_nb_am_rm_code_lookup")) | (F.length(TRIM(F.col("row2.w_nb_am_rm_code_lookup"))) == 0))) & ((~ISNULL(F.col("row2.W_NB_DST_Code"))) & (F.length(TRIM(F.col("row2.W_NB_DST_Code"))) > F.lit(0))))), F.col("row2.W_NB_DST_Code")).otherwise(F.when(F.when(ISNULL(F.col("row2.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row2.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row2.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & (ISNULL(F.col("row2.w_nb_am_rm_code_lookup")) | (F.length(TRIM(F.col("row2.w_nb_am_rm_code_lookup"))) == 0))) & ((~ISNULL(F.col("row2.W_NB_Telesales_Code"))) & (F.length(TRIM(F.col("row2.W_NB_Telesales_Code"))) > F.lit(0))))), F.col("row2.W_NB_Telesales_Code")).otherwise(F.when(F.when(ISNULL(F.col("row2.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row2.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row2.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & ISNULL(F.col("row2.w_nb_am_rm_code_lookup"))) & ((~ISNULL(F.col("row2.W_NB_AM_RM_Code"))) & (F.length(TRIM(F.col("row2.W_NB_AM_RM_Code"))) > F.lit(0))))), F.col("row2.W_NB_AM_RM_Code")).otherwise(F.when(((~ISNULL(F.col("agent_hierarchy.agent_supervisor"))) & (F.length(TRIM(F.col("agent_hierarchy.agent_supervisor"))) > F.lit(0))), F.col("agent_hierarchy.agent_supervisor")).otherwise(F.when((ISNULL(F.col("agent_hierarchy.agent_supervisor")) & ((~ISNULL(F.col("row2.W_NB_DST_Code"))) & (F.length(TRIM(F.col("row2.W_NB_DST_Code"))) > F.lit(0)))), F.col("row2.W_NB_DST_Code")).otherwise(F.when((ISNULL(F.col("agent_hierarchy.agent_supervisor")) & ((~ISNULL(F.col("row2.W_NB_Telesales_Code"))) & (F.length(TRIM(F.col("row2.W_NB_Telesales_Code"))) > F.lit(0)))), F.col("row2.W_NB_Telesales_Code")).otherwise(F.when((ISNULL(F.col("agent_hierarchy.agent_supervisor")) & ((~ISNULL(F.col("row2.W_NB_AM_RM_Code"))) & (F.length(TRIM(F.col("row2.W_NB_AM_RM_Code"))) > F.lit(0)))), F.col("row2.W_NB_AM_RM_Code")).otherwise(F.col("row2.W_NB_MB_RM_CODE"))))))))))))
    _m = _m.withColumn("__var_sub_channel_name", F.when(F.when(ISNULL(F.col("row2.W_NB_Channel")), F.lit(False)).otherwise(((F.coalesce(F.col("row2.W_NB_Channel") == F.lit('Telesales'), F.lit(False)) | F.coalesce(F.col("row2.W_NB_Channel") == F.lit('TeleSales'), F.lit(False))) | F.coalesce(F.col("row2.W_NB_Channel") == F.lit('Internal employee'), F.lit(False)))), F.lit('Telesales')).otherwise(F.when(F.when(ISNULL(F.col("row2.W_NB_Channel")), F.lit(False)).otherwise(F.coalesce(F.col("row2.W_NB_Channel") == F.lit('DST'), F.lit(False))), F.lit('DST')).otherwise(F.when(F.when(ISNULL(F.col("channel_master.sub_channel_name")), F.lit(False)).otherwise(((~ISNULL(F.col("channel_master.sub_channel_name"))) & (~(F.length(TRIM(F.col("channel_master.sub_channel_name"))) == 0)))), F.col("channel_master.sub_channel_name")).otherwise(F.when(F.when(ISNULL(F.col("channel_master2.sub_channel_name")), F.lit(False)).otherwise(((~ISNULL(F.col("channel_master2.sub_channel_name"))) & (~(F.length(TRIM(F.col("channel_master2.sub_channel_name"))) == 0)))), F.col("channel_master2.sub_channel_name")).otherwise(F.col("row2.W_NB_SUB_CHANNEL"))))))
    _m = _m.withColumn("__var_channel_name", F.when(F.when(ISNULL(F.col("row2.W_NB_Channel")), F.lit(False)).otherwise((((F.coalesce(F.col("row2.W_NB_Channel") == F.lit('Telesales'), F.lit(False)) | F.coalesce(F.col("row2.W_NB_Channel") == F.lit('TeleSales'), F.lit(False))) | F.coalesce(F.col("row2.W_NB_Channel") == F.lit('Internal employee'), F.lit(False))) | F.coalesce(F.col("row2.W_NB_Channel") == F.lit('DST'), F.lit(False)))), F.lit('SBU')).otherwise(F.when(((~ISNULL(F.col("channel_master.channel_name"))) & (~(F.length(TRIM(F.col("channel_master.channel_name"))) == 0))), F.col("channel_master.channel_name")).otherwise(F.when(((~ISNULL(F.col("channel_master2.channel_name"))) & (~(F.length(TRIM(F.col("channel_master2.channel_name"))) == 0))), F.col("channel_master2.channel_name")).otherwise(F.col("row2.W_NB_Channel")))))
    df_copyOfout1 = _m.select(
    F.col("row2.application_form_id").alias('application_form_id'),
    F.col("row2.application_id").alias('application_id'),
    F.col("row2.application_no").alias('application_no'),
    F.col("row2.application_logged_date").alias('application_logged_date'),
    F.col("row2.business_type").alias('business_type'),
    F.col("row2.name_of_the_product").alias('name_of_the_product'),
    F.col("row2.application_status").alias('application_status'),
    F.col("row2.gross_premium").alias('gross_premium'),
    F.col("row2.net_premium").alias('net_premium'),
    F.col("row2.create_datetime_src").alias('create_datetime_src'),
    F.col("row2.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row2.replicationdatetime1").alias('replicationdatetime1'),
    F.col("row2.replicationdatetime2").alias('replicationdatetime2'),
    F.col("row2.source_application").alias('source_application'),
    F.col("row2.agent_code").alias('agent_code'),
    F.col("__var_emp_code").alias('emp_code'),
    F.col("__var_channel_name").alias('channel_name'),
    F.col("__var_sub_channel_name").alias('sub_channel_name'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row2.w_nb_am_rm_code_lookup").alias('w_nb_am_rm_code_lookup'),
    F.col("row2.e_branch_code").alias('e_branch_code'),
    F.col("row2.partner_fls").alias('partner_fls'),
    F.col("row2.source_system").alias('source_system'),
    F.col("row2.port_flag").alias('port_flag'),
    F.col("BANCA_COM_Portability_PreviousPolicyDetail.prev_insurer_name").alias('prev_insurer_name'),
    F.when(F.when(ISNULL(F.col("row2.application_no")), F.lit(False)).otherwise((F.col("row2.application_no").startswith(F.lit('9106')) & ISNULL(F.col("HDFC_COM_Client_Policy.CreatedBy")))), F.col("row2.W_NB_SP_CODE")).otherwise(F.when(F.when(ISNULL(F.col("row2.application_no")), F.lit(False)).otherwise(((F.col("row2.application_no").startswith(F.lit('9106')) & (~ISNULL(F.col("HDFC_COM_Client_Policy.CreatedBy")))) & (F.length(TRIM(F.col("HDFC_COM_Client_Policy.CreatedBy"))) > F.lit(0)))), F.col("HDFC_COM_Client_Policy.CreatedBy")).otherwise(F.col("row2.W_NB_SP_CODE"))).alias('sp_code'),
    F.col("W_NB_Member_Details_And_MedHistory.policy_nol").alias('policy_nol'),
    F.col("W_NB_Member_Details_And_MedHistory.dob").alias('dob'),
    F.col("row2.policy_number").alias('policy_number'),
    F.col("row2.work_item_Remarks").alias('work_item_Remarks'),
    F.col("row2.proposor_name").alias('proposor_name'),
    F.col("W_NB_Plan_Details_Table.policy_issuance_date").alias('policy_issuance_date'),
    F.col("W_NB_Plan_Details_Table.plan_variant").alias('plan_variant'),
    F.col("BANCA_COM_Client_Lead.lead_created_by").alias('lead_created_by'),
    F.col("BANCA_COM_Client_Lead.bankleadid").alias('bankleadid'),
    F.col("BANCA_COM_Client_Lead.lead_id").alias('lead_id'),
    F.col("W_NB_Payment_Details.bank_account_number").alias('bank_account_number'),
    F.col("CRS_TR_COLLECTIONDETAIL.mode_of_payment").alias('mode_of_payment'),
    F.col("CRS_TR_COLLECTIONDETAIL.transaction_ref_num").alias('transaction_ref_num'),
    F.col("CRS_TR_COLLECTIONDETAIL.receipt_date").alias('receipt_date')
)
    # --- tPostgresqlOutput tDBOutput_7 (target_table)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1.select(F.col("application_form_id").alias("application_form_id"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("application_logged_date").alias("application_logged_date"), F.col("business_type").alias("business_type"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("application_status").alias("application_status"), F.col("gross_premium").alias("gross_premium"), F.col("net_premium").alias("net_premium"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime1").alias("replicationdatetime1"), F.col("replicationdatetime2").alias("replicationdatetime2"), F.col("source_application").alias("source_application"), F.col("agent_code").alias("agent_code"), F.col("emp_code").alias("emp_code"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("w_nb_am_rm_code_lookup").alias("w_nb_am_rm_code_lookup"), F.col("e_branch_code").alias("e_branch_code"), F.col("partner_fls").alias("partner_fls"), F.col("source_system").alias("source_system"), F.col("port_flag").alias("port_flag"), F.col("prev_insurer_name").alias("prev_insurer_name"), F.col("sp_code").alias("sp_code"), F.col("policy_nol").alias("policy_nol"), F.col("dob").alias("dob"), F.col("policy_number").alias("policy_number"), F.col("work_item_Remarks").alias("work_item_Remarks"), F.col("proposor_name").alias("proposor_name"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("plan_variant").alias("plan_variant"), F.col("lead_created_by").alias("lead_created_by"), F.col("bankleadid").alias("bankleadid"), F.col("lead_id").alias("lead_id"), F.col("bank_account_number").alias("bank_account_number"), F.col("mode_of_payment").alias("mode_of_payment"), F.col("transaction_ref_num").alias("transaction_ref_num"), F.col("receipt_date").alias("receipt_date")), _t, 'UPDATE_OR_INSERT', keys=['application_form_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_16()  # COMPONENT_OK tJava_9 -> tDBInput_16
    sj_tJava_14()  # SUBJOB_OK tJava_9 -> tJava_14

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_14 -> tFixedFlowInput_2
    sj_tJava_15()  # SUBJOB_OK tJava_14 -> tJava_15

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tDBInput_16():
    """Talend subjob starting at tDBInput_16."""
    globalMap["__current_component"] = 'tDBInput_16'
    # --- tPostgresqlInput tDBInput_16 (stg_tb_fl)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row9 = by_position(read_sql(f"""
SELECT
  MAX(`upd_datetime_src`) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
"""), ['last_load_date'])
    df_row9 = talend_schema(df_row9, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row9 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row12 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row12.alias('row12')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row12.moment").alias('moment'),
    F.col("row12.pid").alias('pid'),
    F.col("row12.root_pid").alias('root_pid'),
    F.col("row12.father_pid").alias('father_pid'),
    F.col("row12.project").alias('project'),
    F.col("row12.job").alias('job'),
    F.col("row12.context").alias('context'),
    F.col("row12.priority").alias('priority'),
    F.col("row12.type").alias('type'),
    F.col("row12.origin").alias('origin'),
    F.col("row12.message").alias('message'),
    F.col("row12.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row12.moment").alias('moment'),
    F.col("row12.job").alias('job_name'),
    F.col("row12.message").alias('message'),
    F.col("row12.root_pid").alias('root_pid')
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
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tJavaRow tJavaRow_1
    row12 = single_row(df_row12)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row12['message']
        job_name = row12['job']
        error_time = row12['moment']
        root_pid = row12['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row14 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_4
    for _r in df_row14.collect():  # Talend sends one mail per incoming row
        row14 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_6():
    """Talend subjob starting at tDBConnection_6."""
    globalMap["__current_component"] = 'tDBConnection_6'
    try:
        # --- tPostgresqlConnection tDBConnection_6 (postgre_stg)
        # tPostgresqlConnection tDBConnection_6: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_16()  # COMPONENT_ERROR tDBConnection_6 -> tJava_16
        raise
    sj_tDBConnection_7()  # SUBJOB_OK tDBConnection_6 -> tDBConnection_7

def sj_tJava_16():
    """Talend subjob starting at tJava_16."""
    globalMap["__current_component"] = 'tJava_16'
    # --- tJava tJava_16
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_6()  # COMPONENT_OK tJava_16 -> tSendMail_6

def sj_tSendMail_6():
    """Talend subjob starting at tSendMail_6."""
    globalMap["__current_component"] = 'tSendMail_6'
    # --- tSendMail tSendMail_6
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_7():
    """Talend subjob starting at tDBConnection_7."""
    globalMap["__current_component"] = 'tDBConnection_7'
    try:
        # --- tPostgresqlConnection tDBConnection_7 (postgre_stg)
        # tPostgresqlConnection tDBConnection_7: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_17()  # COMPONENT_ERROR tDBConnection_7 -> tJava_17
        raise
    sj_tDBConnection_5()  # SUBJOB_OK tDBConnection_7 -> tDBConnection_5

def sj_tJava_17():
    """Talend subjob starting at tJava_17."""
    globalMap["__current_component"] = 'tJava_17'
    # --- tJava tJava_17
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_7()  # COMPONENT_OK tJava_17 -> tSendMail_7

def sj_tSendMail_7():
    """Talend subjob starting at tSendMail_7."""
    globalMap["__current_component"] = 'tSendMail_7'
    # --- tSendMail tSendMail_7
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_10 (employee_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row24 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(employee_code)) AS employee_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master /* limit 100 */
"""), ['employee_code', 'sub_channel_id'])
    df_row24 = talend_schema(df_row24, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_17 (channel_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row25 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master /* limit 100 */
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row25 = talend_schema(df_row25, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_2 (W_NB_Prop_Details_Table)
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  a.`W_NB_WIName` AS application_form_id,
  b.`W_NB_AppID` AS application_id,
  b.`W_NB_ApplicationNo` AS application_no,
  b.`W_NB_CaseLogging_DateTime` AS application_logged_date,
  b.`W_NB_Case_Type` AS business_type,
  b.`W_NB_PRODUCT` AS name_of_the_product,
  b.`W_NB_CurrWSName` AS application_status, /* a.\"W_NB_Agent_Code\" as application_status, */
  CASE
    WHEN b.`W_NB_Premium_Amt` IS NULL OR b.`W_NB_Premium_Amt` = 0
    THEN b.`w_nb_Premium_DE1`
    ELSE b.`W_NB_Premium_Amt`
  END AS gross_premium,
  CASE
    WHEN CAST(b.`W_NB_CaseLogging_DateTime` AS DATE) < '2025-09-22'
    THEN CASE
      WHEN b.`W_NB_Premium_Amt` IS NULL OR b.`W_NB_Premium_Amt` = 0
      THEN b.`w_nb_Premium_DE1` / 1.18
      ELSE b.`W_NB_Premium_Amt` / 1.18
    END
    ELSE CASE
      WHEN b.`W_NB_Premium_Amt` IS NULL OR b.`W_NB_Premium_Amt` = 0
      THEN b.`w_nb_Premium_DE1`
      ELSE b.`W_NB_Premium_Amt`
    END
  END AS net_premium, /* (case when b.\"W_NB_Premium_Amt\" IS NULL or b.\"W_NB_Premium_Amt\"=0 THEN b.\"w_nb_Premium_DE1\" */ /* else b.\"W_NB_Premium_Amt\" end)/1.18  as net_premium, */
  a.`W_NB_Create_DATETIME` AS create_datetime_src,
  a.`W_NB_Update_DATETIME` AS upd_datetime_src,
  a.`REPLICATIONDATETIME` AS replicationdatetime1,
  b.`REPLICATIONDATETIME` AS replicationdatetime2,
  'WDMS' AS source_application,
  TRIM(UPPER(a.`W_NB_Agent_Code`)) AS agent_code,
  a.`W_NB_AM_RM_CODE_LOOKUP` AS w_nb_am_rm_code_lookup, /* a.\"W_NB_AM_RM_LOOKUP\" as w_nb_am_rm_lookup, */
  a.`W_NB_DST_Code`,
  a.`W_NB_Telesales_Code`,
  a.`W_NB_AM_RM_Code`,
  a.`W_NB_MB_RM_CODE`,
  CASE
    WHEN TRIM(a.`W_NB_Channel`) IN ('Telesales', 'TeleSales', 'Internal employee')
    THEN 'Telesales'
    WHEN TRIM(a.`W_NB_Channel`) IN ('DST')
    THEN 'DST'
    ELSE a.`W_NB_Channel`
  END AS W_NB_Channel,
  a.`W_NB_SUB_CHANNEL`,
  a.`W_NB_BANCA_BRANCH_CODE` AS e_branch_code,
  a.`W_NB_LG_CODE` AS partner_fls,
  b.`W_NB_WICreation_Mode` AS source_system,
  a.`W_NB_Is_Portability` AS port_flag,
  a.`W_NB_SP_CODE`,
  b.`w_nb_policy_no` AS policy_number,
  b.`W_NB_Remarks` AS work_item_Remarks,
  b.`W_NB_ProposerName` AS proposor_name
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_Prop_Details_Table AS a
INNER JOIN `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_EXT_Table AS b
  ON a.`W_NB_WIName` = b.`W_NB_WIName`
  AND a.`W_NB_Create_DATETIME` >= '2024-12-01 00:00:00'
"""), ['application_form_id', 'application_id', 'application_no', 'application_logged_date', 'business_type', 'name_of_the_product', 'application_status', 'gross_premium', 'net_premium', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime1', 'replicationdatetime2', 'source_application', 'agent_code', 'w_nb_am_rm_code_lookup', 'W_NB_DST_Code', 'W_NB_Telesales_Code', 'W_NB_AM_RM_Code', 'W_NB_MB_RM_CODE', 'W_NB_Channel', 'W_NB_SUB_CHANNEL', 'e_branch_code', 'partner_fls', 'source_system', 'port_flag', 'W_NB_SP_CODE', 'policy_number', 'work_item_Remarks', 'proposor_name'])
    df_row1 = talend_schema(df_row1, [('application_form_id', 'String'), ('application_id', 'String'), ('application_no', 'String'), ('application_logged_date', 'Date'), ('business_type', 'String'), ('name_of_the_product', 'String'), ('application_status', 'String'), ('gross_premium', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime1', 'Date'), ('replicationdatetime2', 'Date'), ('source_application', 'String'), ('agent_code', 'String'), ('w_nb_am_rm_code_lookup', 'String'), ('W_NB_DST_Code', 'String'), ('W_NB_Telesales_Code', 'String'), ('W_NB_AM_RM_Code', 'String'), ('W_NB_MB_RM_CODE', 'String'), ('W_NB_Channel', 'String'), ('W_NB_SUB_CHANNEL', 'String'), ('e_branch_code', 'String'), ('partner_fls', 'String'), ('source_system', 'String'), ('port_flag', 'String'), ('W_NB_SP_CODE', 'String'), ('policy_number', 'String'), ('work_item_Remarks', 'String'), ('proposor_name', 'String')])
    # --- tPostgresqlInput tDBInput_26 (channel_master2)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row26 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id,
  channel_name,
  sub_channel_name
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master /* limit 100 */
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row26 = talend_schema(df_row26, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_27 (row27)
    # schema LIBRA resolved at translation time from context.sourcedbmainschema3
    # schema LIBRA resolved at translation time from context.sourcedbmainschema3
    # schema LIBRA resolved at translation time from context.sourcedbmainschema3
    df_row27 = by_position(read_sql(f"""
/* a.collectionid, */
SELECT
  a.`APPLID`,
  b.mode_of_payment,
  b.transaction_ref_num,
  b.receipt_date
FROM (
  SELECT
    MIN(`COLLECTIONID`) OVER (PARTITION BY `APPLID`) AS collectionid,
    `APPLID`
  FROM `nivabupa_{env}_libra_catalog`.nivabupa_libra_raw.CRS_TR_COLLECTIONDETAIL
) AS a
LEFT JOIN (
  SELECT
    c.`COLLECTIONID`,
    p.`PAYMODENAME` AS mode_of_payment,
    c.`RECEIPT_REF` AS transaction_ref_num,
    CASE
      WHEN c.`INSTRUMENTDATE` IS NULL
      THEN c.`COLLECTIONDATE`
      ELSE c.`INSTRUMENTDATE`
    END AS receipt_date
  FROM `nivabupa_{env}_libra_catalog`.nivabupa_libra_raw.CRS_TR_COLLECTION AS c
  LEFT JOIN `nivabupa_{env}_libra_catalog`.nivabupa_libra_raw.CRS_MT_PAYMODE AS p
    ON c.`PAYMODEID` = p.`PAYMODEID`
) AS b
  ON a.collectionid = b.`COLLECTIONID`
"""), ['APPLID', 'mode_of_payment', 'transaction_ref_num', 'receipt_date'])
    df_row27 = talend_schema(df_row27, [('APPLID', 'String'), ('mode_of_payment', 'String'), ('transaction_ref_num', 'String'), ('receipt_date', 'Date')])
    # --- tPostgresqlInput tDBInput_28 (row28)
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    df_row28 = by_position(read_sql(f"""
SELECT
  `W_NB_WIName`,
  `W_NB_Account_NUMBER` AS bank_account_number
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_Payment_Details
"""), ['W_NB_WIName', 'bank_account_number'])
    df_row28 = talend_schema(df_row28, [('W_NB_WIName', 'String'), ('bank_account_number', 'String')])
    # --- tPostgresqlInput tDBInput_29 (row29)
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    df_row29 = by_position(read_sql(f"""
SELECT DISTINCT
  `W_NB_WIName`,
  `policy_nol`,
  `dob`
FROM (
  SELECT
    `W_NB_WIName`,
    COUNT(`W_NB_Member_ID`) OVER (PARTITION BY `W_NB_WIName` ORDER BY `W_NB_WIName` NULLS LAST) AS policy_nol,
    CASE
      WHEN `W_NB_Is_Proposer` = 'Yes'
      THEN MAX(`W_NB_DOB_date`) OVER (PARTITION BY `W_NB_Is_Proposer`)
    END AS dob
  FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_Member_Details_And_MedHistory_Table
) AS bb
"""), ['W_NB_WIName', 'policy_nol', 'dob'])
    df_row29 = talend_schema(df_row29, [('W_NB_WIName', 'String'), ('policy_nol', 'BigDecimal'), ('dob', 'Date')])
    # --- tPostgresqlInput tDBInput_3 (HDFC_COM_Client_Policy)
    # schema OTC resolved at translation time from context.sourcedbmainschema2
    df_row18 = by_position(read_sql(f"""
SELECT
  `ApplicationNumber`,
  `CreatedBy`
FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.HDFC_COM_Client_Policy
WHERE
  `ApplicationNumber` IS NOT NULL /* limit 100 */
"""), ['ApplicationNumber', 'CreatedBy'])
    df_row18 = talend_schema(df_row18, [('ApplicationNumber', 'String'), ('CreatedBy', 'String')])
    # --- tPostgresqlInput tDBInput_30 (row30)
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    df_row30 = by_position(read_sql(f"""
SELECT
  `W_NB_WIName`,
  `W_NB_ISSUED_DATE` AS policy_issuance_date,
  `W_NB_CONT_VARIANT` AS plan_variant
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_Plan_Details_Table
"""), ['W_NB_WIName', 'policy_issuance_date', 'plan_variant'])
    df_row30 = talend_schema(df_row30, [('W_NB_WIName', 'String'), ('policy_issuance_date', 'Date'), ('plan_variant', 'String')])
    # --- tPostgresqlInput tDBInput_4 (BANCA_COM_Client_Policy)
    # schema OTC resolved at translation time from context.sourcedbmainschema2
    df_row19 = by_position(read_sql(f"""
SELECT
  `ApplicationNumber`
FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Client_Policy
WHERE
  `ApplicationNumber` IS NOT NULL /* limit 100 */
"""), ['ApplicationNumber'])
    df_row19 = talend_schema(df_row19, [('ApplicationNumber', 'String')])
    # --- tPostgresqlInput tDBInput_5 (BANCA_COM_Portability_PreviousPolicyDetail)
    # schema OTC resolved at translation time from context.sourcedbmainschema2
    df_row20 = by_position(read_sql(f"""
SELECT
  `ApplicationNumber`,
  `prev_insurer_name`
FROM (
  SELECT
    `ApplicationNumber`,
    `InsurerName` AS prev_insurer_name,
    `CreatedOn`,
    ROW_NUMBER() OVER (
      PARTITION BY `ApplicationNumber`
      ORDER BY `ApplicationNumber` NULLS LAST, `CreatedOn` DESC NULLS FIRST
    ) AS rk
  FROM `nivabupa_{env}_otc_catalog`.nivabupa_otc_raw.BANCA_COM_Portability_PreviousPolicyDetail
) AS kk
WHERE
  `rk` = 1 /* and \"ApplicationNumber\" in ('910301084332','910301121263') */ /* limit 100; */
"""), ['ApplicationNumber', 'prev_insurer_name'])
    df_row20 = talend_schema(df_row20, [('ApplicationNumber', 'String'), ('prev_insurer_name', 'String')])
    # --- tPostgresqlInput tDBInput_6 (row21)
    # @@STUB:S270b8f7e08@@ sql: sql parse: Expecting ). Line 7, Col: 11.
    raise NotImplementedError("S270b8f7e08: tPostgresqlInput tDBInput_6, see todo.json")
    # --- tPostgresqlInput tDBInput_8 (agent_hierarchy)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row22 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(agent_code)) AS agent_code,
  agent_supervisor
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_hierarchy /* limit 100 */
"""), ['agent_code', 'agent_supervisor'])
    df_row22 = talend_schema(df_row22, [('agent_code', 'String'), ('agent_supervisor', 'String')])
    # --- tPostgresqlInput tDBInput_9 (agent_to_channel_temp)
    # schema cur_sales resolved at translation time from context.targetdbmainschema3
    df_row23 = by_position(read_sql(f"""
SELECT
  TRIM(UPPER(agent_code)) AS agent_code,
  TRIM(UPPER(sub_channel_id)) AS sub_channel_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
WHERE
  logic IS NULL /* limit 100 */
"""), ['agent_code', 'sub_channel_id'])
    df_row23 = talend_schema(df_row23, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    _lk = df_row29.alias('row29')
    _lk = dedupe_lookup(_lk, ['W_NB_WIName'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_form_id")).eqNullSafe(F.col("row29.W_NB_WIName")), 'left')
    _lk = df_row30.alias('row30')
    _lk = dedupe_lookup(_lk, ['W_NB_WIName'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_form_id")).eqNullSafe(F.col("row30.W_NB_WIName")), 'left')
    _lk = df_row28.alias('row28')
    _lk = dedupe_lookup(_lk, ['W_NB_WIName'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_form_id")).eqNullSafe(F.col("row28.W_NB_WIName")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['ApplicationNumber'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_no")).eqNullSafe(F.col("row18.ApplicationNumber")), 'left')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['ApplicationNumber'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_no")).eqNullSafe(F.col("row19.ApplicationNumber")), 'left')
    _lk = df_row20.alias('row20')
    _lk = dedupe_lookup(_lk, ['ApplicationNumber'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row19.ApplicationNumber")).eqNullSafe(F.col("row20.ApplicationNumber")), 'left')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['MaxAppNo'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_no")).eqNullSafe(F.col("row21.MaxAppNo")), 'left')
    _lk = df_row27.alias('row27')
    _lk = dedupe_lookup(_lk, ['APPLID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_id")).eqNullSafe(F.col("row27.APPLID")), 'left')
    _lk = df_row22.alias('row22')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.agent_code")).eqNullSafe(F.col("row22.agent_code")), 'left')
    _lk = df_row23.alias('row23')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.agent_code")).eqNullSafe(F.col("row23.agent_code")), 'left')
    _lk = df_row25.alias('row25')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row23.sub_channel_id")).eqNullSafe(F.col("row25.sub_channel_id")), 'left')
    _lk = df_row24.alias('row24')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (UPCASE(TRIM(F.when(F.when(ISNULL(F.col("row1.agent_code")), F.lit(False)).otherwise(((F.coalesce(F.col("row1.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row1.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & ((~ISNULL(F.col("row1.w_nb_am_rm_code_lookup"))) & (F.length(TRIM(F.col("row1.w_nb_am_rm_code_lookup"))) > F.lit(0))))), F.col("row1.w_nb_am_rm_code_lookup")).otherwise(F.when(F.when(ISNULL(F.col("row1.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row1.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row1.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & (ISNULL(F.col("row1.w_nb_am_rm_code_lookup")) | (F.length(TRIM(F.col("row1.w_nb_am_rm_code_lookup"))) == 0))) & ((~ISNULL(F.col("row1.W_NB_DST_Code"))) & (F.length(TRIM(F.col("row1.W_NB_DST_Code"))) > F.lit(0))))), F.col("row1.W_NB_DST_Code")).otherwise(F.when(F.when(ISNULL(F.col("row1.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row1.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row1.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & (ISNULL(F.col("row1.w_nb_am_rm_code_lookup")) | (F.length(TRIM(F.col("row1.w_nb_am_rm_code_lookup"))) == 0))) & ((~ISNULL(F.col("row1.W_NB_Telesales_Code"))) & (F.length(TRIM(F.col("row1.W_NB_Telesales_Code"))) > F.lit(0))))), F.col("row1.W_NB_Telesales_Code")).otherwise(F.when(F.when(ISNULL(F.col("row1.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row1.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row1.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & ISNULL(F.col("row1.w_nb_am_rm_code_lookup"))) & ((~ISNULL(F.col("row1.W_NB_AM_RM_Code"))) & (F.length(TRIM(F.col("row1.W_NB_AM_RM_Code"))) > F.lit(0))))), F.col("row1.W_NB_AM_RM_Code")).otherwise(F.when(((~ISNULL(F.col("row22.agent_supervisor"))) & (F.length(TRIM(F.col("row22.agent_supervisor"))) > F.lit(0))), F.col("row22.agent_supervisor")).otherwise(F.when((ISNULL(F.col("row22.agent_supervisor")) & ((~ISNULL(F.col("row1.W_NB_DST_Code"))) & (F.length(TRIM(F.col("row1.W_NB_DST_Code"))) > F.lit(0)))), F.col("row1.W_NB_DST_Code")).otherwise(F.when((ISNULL(F.col("row22.agent_supervisor")) & ((~ISNULL(F.col("row1.W_NB_Telesales_Code"))) & (F.length(TRIM(F.col("row1.W_NB_Telesales_Code"))) > F.lit(0)))), F.col("row1.W_NB_Telesales_Code")).otherwise(F.when((ISNULL(F.col("row22.agent_supervisor")) & ((~ISNULL(F.col("row1.W_NB_AM_RM_Code"))) & (F.length(TRIM(F.col("row1.W_NB_AM_RM_Code"))) > F.lit(0)))), F.col("row1.W_NB_AM_RM_Code")).otherwise(F.col("row1.W_NB_MB_RM_CODE")))))))))))).eqNullSafe(F.col("row24.employee_code")), 'left')
    _lk = df_row26.alias('row26')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row24.sub_channel_id")).eqNullSafe(F.col("row26.sub_channel_id")), 'left')
    _m = _m.withColumn("__var_emp_code", UPCASE(TRIM(F.when(F.when(ISNULL(F.col("row1.agent_code")), F.lit(False)).otherwise(((F.coalesce(F.col("row1.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row1.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & ((~ISNULL(F.col("row1.w_nb_am_rm_code_lookup"))) & (F.length(TRIM(F.col("row1.w_nb_am_rm_code_lookup"))) > F.lit(0))))), F.col("row1.w_nb_am_rm_code_lookup")).otherwise(F.when(F.when(ISNULL(F.col("row1.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row1.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row1.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & (ISNULL(F.col("row1.w_nb_am_rm_code_lookup")) | (F.length(TRIM(F.col("row1.w_nb_am_rm_code_lookup"))) == 0))) & ((~ISNULL(F.col("row1.W_NB_DST_Code"))) & (F.length(TRIM(F.col("row1.W_NB_DST_Code"))) > F.lit(0))))), F.col("row1.W_NB_DST_Code")).otherwise(F.when(F.when(ISNULL(F.col("row1.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row1.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row1.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & (ISNULL(F.col("row1.w_nb_am_rm_code_lookup")) | (F.length(TRIM(F.col("row1.w_nb_am_rm_code_lookup"))) == 0))) & ((~ISNULL(F.col("row1.W_NB_Telesales_Code"))) & (F.length(TRIM(F.col("row1.W_NB_Telesales_Code"))) > F.lit(0))))), F.col("row1.W_NB_Telesales_Code")).otherwise(F.when(F.when(ISNULL(F.col("row1.agent_code")), F.lit(False)).otherwise((((F.coalesce(F.col("row1.agent_code") == F.lit('DRFOS00001'), F.lit(False)) | F.coalesce(F.col("row1.agent_code") == F.lit('DRACEAGENT'), F.lit(False))) & ISNULL(F.col("row1.w_nb_am_rm_code_lookup"))) & ((~ISNULL(F.col("row1.W_NB_AM_RM_Code"))) & (F.length(TRIM(F.col("row1.W_NB_AM_RM_Code"))) > F.lit(0))))), F.col("row1.W_NB_AM_RM_Code")).otherwise(F.when(((~ISNULL(F.col("row22.agent_supervisor"))) & (F.length(TRIM(F.col("row22.agent_supervisor"))) > F.lit(0))), F.col("row22.agent_supervisor")).otherwise(F.when((ISNULL(F.col("row22.agent_supervisor")) & ((~ISNULL(F.col("row1.W_NB_DST_Code"))) & (F.length(TRIM(F.col("row1.W_NB_DST_Code"))) > F.lit(0)))), F.col("row1.W_NB_DST_Code")).otherwise(F.when((ISNULL(F.col("row22.agent_supervisor")) & ((~ISNULL(F.col("row1.W_NB_Telesales_Code"))) & (F.length(TRIM(F.col("row1.W_NB_Telesales_Code"))) > F.lit(0)))), F.col("row1.W_NB_Telesales_Code")).otherwise(F.when((ISNULL(F.col("row22.agent_supervisor")) & ((~ISNULL(F.col("row1.W_NB_AM_RM_Code"))) & (F.length(TRIM(F.col("row1.W_NB_AM_RM_Code"))) > F.lit(0)))), F.col("row1.W_NB_AM_RM_Code")).otherwise(F.col("row1.W_NB_MB_RM_CODE"))))))))))))
    _m = _m.withColumn("__var_sub_channel_name", F.when(F.when(ISNULL(F.col("row1.W_NB_Channel")), F.lit(False)).otherwise(((F.coalesce(F.col("row1.W_NB_Channel") == F.lit('Telesales'), F.lit(False)) | F.coalesce(F.col("row1.W_NB_Channel") == F.lit('TeleSales'), F.lit(False))) | F.coalesce(F.col("row1.W_NB_Channel") == F.lit('Internal employee'), F.lit(False)))), F.lit('Telesales')).otherwise(F.when(F.when(ISNULL(F.col("row1.W_NB_Channel")), F.lit(False)).otherwise(F.coalesce(F.col("row1.W_NB_Channel") == F.lit('DST'), F.lit(False))), F.lit('DST')).otherwise(F.when(F.when(ISNULL(F.col("row25.sub_channel_name")), F.lit(False)).otherwise(((~ISNULL(F.col("row25.sub_channel_name"))) & (~(F.length(TRIM(F.col("row25.sub_channel_name"))) == 0)))), F.col("row25.sub_channel_name")).otherwise(F.when(F.when(ISNULL(F.col("row26.sub_channel_name")), F.lit(False)).otherwise(((~ISNULL(F.col("row26.sub_channel_name"))) & (~(F.length(TRIM(F.col("row26.sub_channel_name"))) == 0)))), F.col("row26.sub_channel_name")).otherwise(F.col("row1.W_NB_SUB_CHANNEL"))))))
    _m = _m.withColumn("__var_channel_name", F.when(F.when(ISNULL(F.col("row1.W_NB_Channel")), F.lit(False)).otherwise((((F.coalesce(F.col("row1.W_NB_Channel") == F.lit('Telesales'), F.lit(False)) | F.coalesce(F.col("row1.W_NB_Channel") == F.lit('TeleSales'), F.lit(False))) | F.coalesce(F.col("row1.W_NB_Channel") == F.lit('Internal employee'), F.lit(False))) | F.coalesce(F.col("row1.W_NB_Channel") == F.lit('DST'), F.lit(False)))), F.lit('SBU')).otherwise(F.when(((~ISNULL(F.col("row25.channel_name"))) & (~(F.length(TRIM(F.col("row25.channel_name"))) == 0))), F.col("row25.channel_name")).otherwise(F.when(((~ISNULL(F.col("row26.channel_name"))) & (~(F.length(TRIM(F.col("row26.channel_name"))) == 0))), F.col("row26.channel_name")).otherwise(F.col("row1.W_NB_Channel")))))
    df_copyOfcopyOfout1_0 = _m.select(
    F.col("row1.application_form_id").alias('application_form_id'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_no").alias('application_no'),
    F.col("row1.application_logged_date").alias('application_logged_date'),
    F.col("row1.business_type").alias('business_type'),
    F.col("row1.name_of_the_product").alias('name_of_the_product'),
    F.col("row1.application_status").alias('application_status'),
    F.col("row1.gross_premium").alias('gross_premium'),
    F.col("row1.net_premium").alias('net_premium'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime1").alias('replicationdatetime1'),
    F.col("row1.replicationdatetime2").alias('replicationdatetime2'),
    F.col("row1.source_application").alias('source_application'),
    F.col("row1.agent_code").alias('agent_code'),
    F.col("__var_emp_code").alias('emp_code'),
    F.col("__var_channel_name").alias('channel_name'),
    F.col("__var_sub_channel_name").alias('sub_channel_name'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.w_nb_am_rm_code_lookup").alias('w_nb_am_rm_code_lookup'),
    F.col("row1.e_branch_code").alias('e_branch_code'),
    F.col("row1.partner_fls").alias('partner_fls'),
    F.col("row1.source_system").alias('source_system'),
    F.col("row1.port_flag").alias('port_flag'),
    F.col("row20.prev_insurer_name").alias('prev_insurer_name'),
    F.when(F.when(ISNULL(F.col("row1.application_no")), F.lit(False)).otherwise((F.col("row1.application_no").startswith(F.lit('9106')) & ISNULL(F.col("row18.CreatedBy")))), F.col("row1.W_NB_SP_CODE")).otherwise(F.when(F.when(ISNULL(F.col("row1.application_no")), F.lit(False)).otherwise(((F.col("row1.application_no").startswith(F.lit('9106')) & (~ISNULL(F.col("row18.CreatedBy")))) & (F.length(TRIM(F.col("row18.CreatedBy"))) > F.lit(0)))), F.col("row18.CreatedBy")).otherwise(F.col("row1.W_NB_SP_CODE"))).alias('sp_code'),
    F.col("row29.policy_nol").alias('policy_nol'),
    F.col("row29.dob").alias('dob'),
    F.col("row1.policy_number").alias('policy_number'),
    F.col("row1.work_item_Remarks").alias('work_item_Remarks'),
    F.col("row1.proposor_name").alias('proposor_name'),
    F.col("row30.policy_issuance_date").alias('policy_issuance_date'),
    F.col("row30.plan_variant").alias('plan_variant'),
    F.col("row21.lead_created_by").alias('lead_created_by'),
    F.col("row21.bankleadid").alias('bankleadid'),
    F.col("row21.lead_id").alias('lead_id'),
    F.col("row28.bank_account_number").alias('bank_account_number'),
    F.col("row27.mode_of_payment").alias('mode_of_payment'),
    F.col("row27.transaction_ref_num").alias('transaction_ref_num'),
    F.col("row27.receipt_date").alias('receipt_date')
)
    # --- tPostgresqlOutput tDBOutput_6 (target_table)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfcopyOfout1_0.select(F.col("application_form_id").alias("application_form_id"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("application_logged_date").alias("application_logged_date"), F.col("business_type").alias("business_type"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("application_status").alias("application_status"), F.col("gross_premium").alias("gross_premium"), F.col("net_premium").alias("net_premium"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime1").alias("replicationdatetime1"), F.col("replicationdatetime2").alias("replicationdatetime2"), F.col("source_application").alias("source_application"), F.col("agent_code").alias("agent_code"), F.col("emp_code").alias("emp_code"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("w_nb_am_rm_code_lookup").alias("w_nb_am_rm_code_lookup"), F.col("e_branch_code").alias("e_branch_code"), F.col("partner_fls").alias("partner_fls"), F.col("source_system").alias("source_system"), F.col("port_flag").alias("port_flag"), F.col("prev_insurer_name").alias("prev_insurer_name"), F.col("sp_code").alias("sp_code"), F.col("policy_nol").alias("policy_nol"), F.col("dob").alias("dob"), F.col("policy_number").alias("policy_number"), F.col("work_item_Remarks").alias("work_item_Remarks"), F.col("proposor_name").alias("proposor_name"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("plan_variant").alias("plan_variant"), F.col("lead_created_by").alias("lead_created_by"), F.col("bankleadid").alias("bankleadid"), F.col("lead_id").alias("lead_id"), F.col("bank_account_number").alias("bank_account_number"), F.col("mode_of_payment").alias("mode_of_payment"), F.col("transaction_ref_num").alias("transaction_ref_num"), F.col("receipt_date").alias("receipt_date")), _t, 'INSERT', keys=['application_form_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v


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
