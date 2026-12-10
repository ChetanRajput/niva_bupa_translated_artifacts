# Databricks notebook source
# Translated from Talend job workflow_sms_2nd_ingestion 0.5 (application_workflow_sms/process/workflow_sms_2nd_ingestion_0.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'workflow_sms_2nd_ingestion'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'sourcedbport': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'sourcedbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'secretkey': 'String',
 'saltkey': 'String',
 'dbserver': 'String',
 'dbport': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'insert_count': 'Integer',
 'update_count': 'Integer',
 'last_load_date': 'String',
 'config_file_path': 'String',
 'target_table_name': 'String',
 'source_table_name': 'String',
 'source_system': 'String',
 'load_from_date': 'String',
 'targetetlerrorlogschema': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'table_name': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema4': 'String',
 'sourcedbmainschema3': 'String',
 'last_load_date_control_main': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'incremental_end_datetime': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'sourcedbport': '5432',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'sourcedbserver': '172.23.119.185',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_operations',
 'targetdblogschema': 'log_db',
 'secretkey': None,
 'saltkey': None,
 'dbserver': None,
 'dbport': None,
 'dbdatabase': None,
 'dbschema': None,
 'dbservicename': None,
 'insert_count': None,
 'update_count': None,
 'last_load_date': None,
 'config_file_path': None,
 'target_table_name': None,
 'source_table_name': None,
 'source_system': 'WDMS',
 'load_from_date': '2025-04-01 00:00:00',
 'targetetlerrorlogschema': None,
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'table_name': None,
 'source_system2': None,
 'sourcedbmainschema2': 'File_Staging',
 'endtime': None,
 'sourcedbmainschema': 'WDMS',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema4': 'MAXIMUS',
 'sourcedbmainschema3': 'HUMS',
 'last_load_date_control_main': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'incremental_end_datetime': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (SY_SMS_TXN)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema4
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema4
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema4
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema4
    df_row4 = by_position(read_sql(f"""
SELECT
  mr.`PIVOTAL_APP_ID` AS application_id,
  mr.`APP_NO` AS application_no,
  'NA' AS application_form_id,
  CONCAT(
    COALESCE(CONCAT(COALESCE(mr.`CONT_NO`, ''), COALESCE(LEFT(mr.`CONT_YYMM`, 4), '')), ''),
    COALESCE(mr.`RENEW_YEAR_NO`, '')
  ) AS policy_number,
  MIN(t1.`CRT_DATE`) AS wrok_item_entry_date,
  MIN(t1.`UPD_DATE`) AS sms_sent_date,
  MIN(t2.`SETTLE_DATE`) AS policy_issuance_date,
  'Maximus-SMS' AS source_application,
  0 AS work_item_sequence
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SMS_TXN AS t1
INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_SETTLEMENT AS t2
  ON t1.`CONT_NO` = t2.`CONT_NO`
INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_TXN AS t3
  ON t3.`DOC_NO` = t2.`SETTLED_DOC_NO`
INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS mr
  ON t2.`CONT_NO` = mr.`CONT_NO` AND t2.`CONT_YYMM` = mr.`CONT_YYMM`
WHERE
  t1.`MSG_ID` = 'S0034'
  AND t1.`UPD_DATE` >= t2.`SETTLE_DATE`
  AND t1.`CONT_NO` IS NOT NULL
  AND t1.`CONT_NO` LIKE '3%'
  AND mr.`RENEW_YEAR_NO` <> '00'
  AND t3.`DOC_TYPE` = 'IV'
  AND t3.`DOC_STATUS` = 'F'
  AND t1.`CRT_DATE` > '{context.last_load_date}'
GROUP BY
  mr.`CONT_NO`,
  mr.`CONT_YYMM`,
  mr.`PIVOTAL_APP_ID`,
  mr.`APP_NO`
"""), ['application_id', 'application_no', 'application_form_id', 'policy_number', 'wrok_item_entry_date', 'sms_sent_date', 'policy_issuance_date', 'source_application', 'work_item_sequence'])
    df_row4 = talend_schema(df_row4, [('application_id', 'String'), ('application_no', 'String'), ('application_form_id', 'String'), ('policy_number', 'String'), ('wrok_item_entry_date', 'Date'), ('sms_sent_date', 'Date'), ('policy_issuance_date', 'Date'), ('source_application', 'String'), ('work_item_sequence', 'Integer')])
    # --- tMap tMap_4
    _m = df_row4.alias('row4')
    df_full_Load = _m.select(
    F.col("row4.work_item_sequence").alias('work_item_sequence'),
    F.col("row4.application_id").alias('application_id'),
    F.col("row4.application_no").alias('application_no'),
    F.col("row4.application_form_id").alias('application_form_id'),
    F.lit(None).alias('customer_id'),
    F.col("row4.policy_number").alias('policy_number'),
    F.lit(None).alias('application_status'),
    F.lit(None).alias('previous_application_status'),
    F.lit(None).alias('category'),
    F.lit(None).alias('sub_category'),
    F.col("row4.wrok_item_entry_date").alias('wrok_item_entry_date'),
    F.lit(None).alias('wrok_item_exit_date'),
    F.lit(None).alias('user_id'),
    F.lit(None).alias('work_item_remarks'),
    F.lit(None).alias('is_cancelled'),
    F.lit(None).alias('cancellation_reason'),
    F.col("row4.sms_sent_date").alias('sms_sent_date'),
    F.col("row4.policy_issuance_date").alias('policy_issuance_date'),
    F.col("row4.source_application").alias('source_application'),
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_5 (application_workflow)
    _t = f"nivabupa_{env}_operations_catalog.nivabupa_operations_curated.{context.target_table_name}"
    _res = write_delta(df_full_Load.select(F.col("work_item_sequence").alias("work_item_sequence"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("application_form_id").alias("application_form_id"), F.col("customer_id").alias("customer_id"), F.col("policy_number").alias("policy_number"), F.col("application_status").alias("application_status"), F.col("previous_application_status").alias("previous_application_status"), F.col("category").alias("category"), F.col("sub_category").alias("sub_category"), F.col("wrok_item_entry_date").alias("wrok_item_entry_date"), F.col("wrok_item_exit_date").alias("wrok_item_exit_date"), F.col("user_id").alias("user_id"), F.col("work_item_remarks").alias("work_item_remarks"), F.col("is_cancelled").alias("is_cancelled"), F.col("cancellation_reason").alias("cancellation_reason"), F.col("sms_sent_date").alias("sms_sent_date"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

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
    context.incrementalload = True
    globalMap['tDBOutput_5_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_INSERTED'] = int('0')
    context.source_table_name = 'SY_SMS_TXN'
    context.target_table_name = 'application_workflow'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_1 -> tJava_3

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
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_2 -> tJava_4
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_13()  # SUBJOB_OK tJava_3 -> tJava_13

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row2 = by_position(read_sql(f"""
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
    df_row2 = talend_schema(df_row2, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row2.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row2 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_5()  # COMPONENT_OK tJavaRow_1 -> tJava_5

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_4 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1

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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_6 -> tJava_8
        sj_tJava_8()
    sj_tJava_9()  # SUBJOB_OK tJava_6 -> tJava_9

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_7 -> tDBInput_4
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_8 -> tDBInput_3
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = (globalMap.get('tDBOutput_8_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_UPDATED'))

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_2
    sj_tJava_11()  # SUBJOB_OK tJava_9 -> tJava_11

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_8_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row3.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_3
    sj_tJava_12()  # SUBJOB_OK tJava_11 -> tJava_12

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date_control_main),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row1 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_out10 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.pid").alias('pid'),
    F.col("row1.root_pid").alias('root_pid'),
    F.col("row1.father_pid").alias('father_pid'),
    F.col("row1.project").alias('project'),
    F.col("row1.job").alias('job'),
    F.col("row1.context").alias('context'),
    F.col("row1.priority").alias('priority'),
    F.col("row1.type").alias('type'),
    F.col("row1.origin").alias('origin'),
    F.col("row1.message").alias('message'),
    F.col("row1.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.job").alias('job_name'),
    F.col("row1.message").alias('message'),
    F.col("row1.root_pid").alias('root_pid')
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
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_out10.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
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
    row1 = single_row(df_row1)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row1['message']
        job_name = row1['job']
        error_time = row1['moment']
        root_pid = row1['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tPostjob_2():
    """Talend subjob starting at tPostjob_2."""
    globalMap["__current_component"] = 'tPostjob_2'
    # --- tPostjob tPostjob_2
    # tPostjob tPostjob_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # COMPONENT_OK tPostjob_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_5()  # SUBJOB_OK tDBClose_4 -> tDBClose_5

def sj_tDBClose_5():
    """Talend subjob starting at tDBClose_5."""
    globalMap["__current_component"] = 'tDBClose_5'
    # --- tPostgresqlClose tDBClose_5 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_5: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (SY_SMS_TXN)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema4
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema4
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema4
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema4
    df_Maximus = by_position(read_sql(f"""
SELECT
  mr.`PIVOTAL_APP_ID` AS application_id,
  mr.`APP_NO` AS application_no,
  'NA' AS application_form_id,
  CONCAT(
    COALESCE(CONCAT(COALESCE(mr.`CONT_NO`, ''), COALESCE(LEFT(mr.`CONT_YYMM`, 4), '')), ''),
    COALESCE(mr.`RENEW_YEAR_NO`, '')
  ) AS policy_number,
  MIN(t1.`CRT_DATE`) AS wrok_item_entry_date,
  MIN(t1.`UPD_DATE`) AS sms_sent_date,
  MIN(t2.`SETTLE_DATE`) AS policy_issuance_date,
  'Maximus-SMS' AS source_application,
  0 AS work_item_sequence
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SMS_TXN AS t1
INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_SETTLEMENT AS t2
  ON t1.`CONT_NO` = t2.`CONT_NO`
INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_TXN AS t3
  ON t3.`DOC_NO` = t2.`SETTLED_DOC_NO`
INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS mr
  ON t2.`CONT_NO` = mr.`CONT_NO` AND t2.`CONT_YYMM` = mr.`CONT_YYMM`
WHERE
  t1.`MSG_ID` = 'S0034'
  AND t1.`UPD_DATE` >= t2.`SETTLE_DATE`
  AND t1.`CONT_NO` IS NOT NULL
  AND t1.`CONT_NO` LIKE '3%'
  AND mr.`RENEW_YEAR_NO` <> '00'
  AND t3.`DOC_TYPE` = 'IV'
  AND t3.`DOC_STATUS` = 'F'
  AND (
    t1.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR t1.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
GROUP BY
  mr.`CONT_NO`,
  mr.`CONT_YYMM`,
  mr.`PIVOTAL_APP_ID`,
  mr.`APP_NO`
"""), ['application_id', 'application_no', 'application_form_id', 'policy_number', 'wrok_item_entry_date', 'sms_sent_date', 'policy_issuance_date', 'source_application', 'work_item_sequence'])
    df_Maximus = talend_schema(df_Maximus, [('application_id', 'String'), ('application_no', 'String'), ('application_form_id', 'String'), ('policy_number', 'String'), ('wrok_item_entry_date', 'Date'), ('sms_sent_date', 'Date'), ('policy_issuance_date', 'Date'), ('source_application', 'String'), ('work_item_sequence', 'Integer')])
    # --- tMap tMap_2
    _m = df_Maximus.alias('Maximus')
    df_out11 = _m.select(
    F.col("Maximus.work_item_sequence").alias('work_item_sequence'),
    F.col("Maximus.application_id").alias('application_id'),
    F.col("Maximus.application_no").alias('application_no'),
    F.col("Maximus.application_form_id").alias('application_form_id'),
    F.lit(None).alias('customer_id'),
    F.col("Maximus.policy_number").alias('policy_number'),
    F.lit(None).alias('application_status'),
    F.lit(None).alias('previous_application_status'),
    F.lit(None).alias('category'),
    F.lit(None).alias('sub_category'),
    F.col("Maximus.wrok_item_entry_date").alias('wrok_item_entry_date'),
    F.lit(None).alias('wrok_item_exit_date'),
    F.lit(None).alias('user_id'),
    F.lit(None).alias('work_item_remarks'),
    F.lit(None).alias('is_cancelled'),
    F.lit(None).alias('cancellation_reason'),
    F.col("Maximus.sms_sent_date").alias('sms_sent_date'),
    F.col("Maximus.policy_issuance_date").alias('policy_issuance_date'),
    F.col("Maximus.source_application").alias('source_application'),
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_8 (application_workflow)
    _t = f"nivabupa_{env}_operations_catalog.nivabupa_operations_curated.{context.target_table_name}"
    _res = write_delta(df_out11.select(F.col("work_item_sequence").alias("work_item_sequence"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("application_form_id").alias("application_form_id"), F.col("customer_id").alias("customer_id"), F.col("policy_number").alias("policy_number"), F.col("application_status").alias("application_status"), F.col("previous_application_status").alias("previous_application_status"), F.col("category").alias("category"), F.col("sub_category").alias("sub_category"), F.col("wrok_item_entry_date").alias("wrok_item_entry_date"), F.col("wrok_item_exit_date").alias("wrok_item_exit_date"), F.col("user_id").alias("user_id"), F.col("work_item_remarks").alias("work_item_remarks"), F.col("is_cancelled").alias("is_cancelled"), F.col("cancellation_reason").alias("cancellation_reason"), F.col("sms_sent_date").alias("sms_sent_date"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE_OR_INSERT', keys=['work_item_sequence', 'application_form_id', 'policy_number', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_5()  # COMPONENT_OK tJava_13 -> tDBInput_5
    sj_tJava_6()  # SUBJOB_OK tJava_13 -> tJava_6

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (SY_SMS_TXN)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema4
    df_row13 = by_position(read_sql(f"""
SELECT
  MAX(`UPD_DATE`) AS last_load_date
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SMS_TXN
"""), ['last_load_date'])
    df_row13 = talend_schema(df_row13, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row13.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row13 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date_control_main = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date_control_main = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))


# COMMAND ----------

def main():
    try:
        sj_tPrejob_1()
    except Exception as _exc:
        sj_tLogCatcher_1(_exc)
        raise
    finally:
        sj_tPostjob_2()


run_job(main)
