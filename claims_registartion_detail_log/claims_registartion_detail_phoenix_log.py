# Databricks notebook source
# Translated from Talend job claims_registartion_detail_phoenix_log 1.8 (claims_registartion_detail_log/process/claims_registartion_detail_phoenix_log_1.8.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'claims_registartion_detail_phoenix_log'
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
 'proceed_flag': 'Boolean',
 'last_load_date_control_lookup': 'String',
 'last_load_date_control_main': 'String',
 'where': 'String',
 'lookup_table_data_change': 'Boolean',
 'endloop': 'Boolean',
 'endtime': 'Date',
 'limit': 'Integer',
 'offset': 'Long',
 'source_system1': 'String',
 'sourcedbmainschema1': 'String',
 'max_rejection_id': 'Integer',
 'targetdbmainschema2': 'String',
 'targetdbmainschema3': 'String',
 'targetdbmainschema4': 'String',
 'targetjavaurl1': 'String',
 'targetdbserver1': 'String',
 'targetdbport1': 'String',
 'targetdbdatabase1': 'String',
 'targetdbmainschema1': 'String',
 'targetdbusername1': 'String',
 'targetdblogschema1': 'String',
 'control_table': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'error_logs_table': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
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
 'config_file_path': 'String',
 'last_load_date2': 'String',
 'incremental_end_datetime': 'String',
 'target_table_name_log': 'String',
 'hist_table_name_log': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'MAXIMUS',
 'source_table_name': None,
 'table_name': None,
 'target_table_name': 'claims_registration_details',
 'context_file_path': None,
 'dbclass': None,
 'dbdriver': None,
 'dbusername': None,
 'javaurl': None,
 'last_load_date': None,
 'saltkey': None,
 'secretkey': None,
 'proceed_flag': None,
 'last_load_date_control_lookup': None,
 'last_load_date_control_main': None,
 'where': None,
 'lookup_table_data_change': None,
 'endloop': None,
 'endtime': None,
 'limit': None,
 'offset': None,
 'source_system1': 'PHOENIX',
 'sourcedbmainschema1': 'PHOENIX',
 'max_rejection_id': None,
 'targetdbmainschema2': None,
 'targetdbmainschema3': None,
 'targetdbmainschema4': None,
 'targetjavaurl1': None,
 'targetdbserver1': None,
 'targetdbport1': None,
 'targetdbdatabase1': None,
 'targetdbmainschema1': None,
 'targetdbusername1': None,
 'targetdblogschema1': None,
 'control_table': 'control_prod',
 'dayscount': None,
 'enddateload': None,
 'error_logs_table': 'error_logs',
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'source_system2': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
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
 'config_file_path': None,
 'last_load_date2': None,
 'incremental_end_datetime': None,
 'target_table_name_log': 'claims_registration_details_log',
 'hist_table_name_log': 'claims_registration_details_log_hist'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword1 = get_secret(dbutils, 'targetdbpassword1', env)  # enable if a non-Delta source needs it

# COMMAND ----------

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
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system1).alias('sourcesystem'),
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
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

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    globalMap['tDBOutput_10_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_UPDATED'] = int('0')
    sj_tDBConnection_1()  # COMPONENT_OK tJava_10 -> tDBConnection_1
    sj_tJava_2()  # SUBJOB_OK tJava_10 -> tJava_2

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
    sj_tDBConnection_4()  # COMPONENT_OK tDBConnection_3 -> tDBConnection_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (log_db)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_3()  # COMPONENT_ERROR tDBConnection_4 -> tDie_3
        raise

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
    sj_tDBClose_3()  # COMPONENT_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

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

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema1
    df_row7 = by_position(read_sql(f"""
SELECT
  `VOU_NO`,
  `LINE_NO`,
  `SERIAL_NO`,
  `BEN_HEAD`,
  `DIAG_CODE`,
  `PROC_CODE`,
  `DIAG_DESC`,
  `PROC_DESC`,
  `SERV_CODE`,
  `SERV_DESC`,
  `SERV_TYPE`,
  `QTY`,
  `REJ_QTY`,
  `REJ_AMT`,
  `REJ_REASON`,
  `REJ_DESC`,
  `REPLICATIONDATETIME`,
  `CRT_DATE`,
  `UPD_DATE`,
  `STATUS`,
  `UPD_USER`,
  `PRESENT_AMT`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CL_CLM_TXN_LINE
"""), ['VOU_NO', 'LINE_NO', 'SERIAL_NO', 'BEN_HEAD', 'DIAG_CODE', 'PROC_CODE', 'DIAG_DESC', 'PROC_DESC', 'SERV_CODE', 'SERV_DESC', 'SERV_TYPE', 'QTY', 'REJ_QTY', 'REJ_AMT', 'REJ_REASON', 'REJ_DESC', 'REPLICATIONDATETIME', 'CRT_DATE', 'UPD_DATE', 'STATUS', 'UPD_USER', 'PRESENT_AMT'])
    df_row7 = talend_schema(df_row7, [('VOU_NO', 'String'), ('LINE_NO', 'Short'), ('SERIAL_NO', 'Short'), ('BEN_HEAD', 'String'), ('DIAG_CODE', 'String'), ('PROC_CODE', 'String'), ('DIAG_DESC', 'String'), ('PROC_DESC', 'String'), ('SERV_CODE', 'String'), ('SERV_DESC', 'String'), ('SERV_TYPE', 'String'), ('QTY', 'Short'), ('REJ_QTY', 'Short'), ('REJ_AMT', 'BigDecimal'), ('REJ_REASON', 'String'), ('REJ_DESC', 'String'), ('REPLICATIONDATETIME', 'Date'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('STATUS', 'String'), ('UPD_USER', 'String'), ('PRESENT_AMT', 'Integer')])
    # --- tMap tMap_1
    _m = df_row7.alias('row7')
    df_target = _m.select(
    F.col("row7.VOU_NO").alias('claim_id'),
    F.col("row7.LINE_NO").cast("decimal(38,10)").alias('line_no'),
    F.col("row7.SERIAL_NO").alias('serial_no'),
    F.col("row7.BEN_HEAD").alias('benefit_head'),
    F.col("row7.DIAG_CODE").alias('diagnosis_code'),
    F.col("row7.PROC_CODE").alias('precedure_code'),
    F.col("row7.DIAG_DESC").alias('diagnosis_desc'),
    F.col("row7.PROC_DESC").alias('precedure_desc'),
    F.col("row7.SERV_CODE").alias('service_code'),
    F.col("row7.SERV_DESC").alias('service_description'),
    F.col("row7.SERV_TYPE").alias('service_type'),
    F.when((~ISNULL(F.col("row7.QTY"))), F.col("row7.QTY").cast("decimal(38,10)")).otherwise(F.lit(None)).alias('quantity'),
    F.when((~ISNULL(F.col("row7.REJ_QTY"))), F.col("row7.REJ_QTY").cast("decimal(38,10)")).otherwise(F.lit(None)).alias('reject_quantity'),
    F.col("row7.REJ_AMT").alias('reject_amount'),
    F.col("row7.REJ_REASON").alias('reject_reason'),
    F.col("row7.REJ_DESC").alias('reject_description'),
    F.col("row7.DIAG_CODE").alias('primary_disease_condition_code_icd'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('N').alias('deletion_status'),
    F.col("row7.REPLICATIONDATETIME").alias('replicationdatetime'),
    F.col("row7.CRT_DATE").alias('create_datetime_src'),
    F.col("row7.UPD_DATE").alias('upd_datetime_src'),
    F.lit(context.source_system1).alias('source_application'),
    F.col("row7.STATUS").alias('cashless_reimbursement_status'),
    F.col("row7.UPD_USER").alias('claim_decision_user'),
    F.col("row7.PRESENT_AMT").alias('billed_amount')
)
    # --- tPostgresqlOutput tDBOutput_10
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name_log}"
    _res = write_delta(df_target.select(F.col("claim_id").alias("claim_id"), F.col("line_no").alias("line_no"), F.col("serial_no").alias("serial_no"), F.col("benefit_head").alias("benefit_head"), F.col("diagnosis_code").alias("diagnosis_code"), F.col("precedure_code").alias("precedure_code"), F.col("diagnosis_desc").alias("diagnosis_desc"), F.col("precedure_desc").alias("precedure_desc"), F.col("service_code").alias("service_code"), F.col("service_description").alias("service_description"), F.col("service_type").alias("service_type"), F.col("quantity").alias("quantity"), F.col("reject_quantity").alias("reject_quantity"), F.col("reject_amount").alias("reject_amount"), F.col("reject_reason").alias("reject_reason"), F.col("reject_description").alias("reject_description"), F.col("primary_disease_condition_code_icd").alias("primary_disease_condition_code_icd"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("source_application").alias("source_application"), F.col("cashless_reimbursement_status").alias("cashless_reimbursement_status"), F.col("claim_decision_user").alias("claim_decision_user"), F.col("billed_amount").alias("billed_amount")), _t, 'INSERT', keys=['claim_id', 'line_no', 'serial_no', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_2 -> tDBInput_1
    sj_tJava_4()  # SUBJOB_OK tJava_2 -> tJava_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_4 -> tJava_6

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_16
        sj_tJava_16()
    if context.incrementalload:  # RunIf tJava_6 -> tJava_17
        sj_tJava_17()
    sj_tJava_8()  # SUBJOB_OK tJava_6 -> tJava_8

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_8 -> tDBInput_2
    sj_tJava_14()  # SUBJOB_OK tJava_8 -> tJava_14

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    sj_tFixedFlowInput_5()  # COMPONENT_OK tJava_14 -> tFixedFlowInput_5
    sj_tJava_15()  # SUBJOB_OK tJava_14 -> tJava_15

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    sj_tFixedFlowInput_4()  # COMPONENT_OK tJava_15 -> tFixedFlowInput_4

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row8 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}'
  AND `status` = 'success' /* select cast('2024-08-23 00:00:00.000' as timestamp) as last_load_date */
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
    df_row4 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system1, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row4.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_16():
    """Talend subjob starting at tJava_16."""
    globalMap["__current_component"] = 'tJava_16'
    # --- tJava tJava_16
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_16 -> tDBInput_4
    sj_tSetGlobalVar_3()  # SUBJOB_OK tJava_16 -> tSetGlobalVar_3

def sj_tSetGlobalVar_3():
    """Talend subjob starting at tSetGlobalVar_3."""
    globalMap["__current_component"] = 'tSetGlobalVar_3'
    # --- tSetGlobalVar tSetGlobalVar_3
    globalMap['recordCount'] = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_17():
    """Talend subjob starting at tJava_17."""
    globalMap["__current_component"] = 'tJava_17'
    # --- tJava tJava_17
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_17 -> tDBInput_3
    sj_tSetGlobalVar_4()  # SUBJOB_OK tJava_17 -> tSetGlobalVar_4

def sj_tSetGlobalVar_4():
    """Talend subjob starting at tSetGlobalVar_4."""
    globalMap["__current_component"] = 'tSetGlobalVar_4'
    # --- tSetGlobalVar tSetGlobalVar_4
    globalMap['recordCount'] = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_3_NB_LINE_UPDATED')

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (claims_registration_detail)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    df_row14 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`upd_datetime_src`), '1900-01-01 00:00:00') AS last_load_date2
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name_log}`
WHERE
  UPPER(`source_application`) = 'PHOENIX'
"""), ['last_load_date2'])
    df_row14 = talend_schema(df_row14, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row14.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row14 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tFixedFlowInput_4():
    """Talend subjob starting at tFixedFlowInput_4."""
    globalMap["__current_component"] = 'tFixedFlowInput_4'
    # --- tFixedFlowInput tFixedFlowInput_4
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system1, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_12 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_4 -> tDBRow_1

def sj_tFixedFlowInput_5():
    """Talend subjob starting at tFixedFlowInput_5."""
    globalMap["__current_component"] = 'tFixedFlowInput_5'
    # --- tFixedFlowInput tFixedFlowInput_5
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_11 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema1
    df_row5 = by_position(read_sql(f"""
SELECT
  `VOU_NO`,
  `LINE_NO`,
  `SERIAL_NO`,
  `BEN_HEAD`,
  `DIAG_CODE`,
  `PROC_CODE`,
  `DIAG_DESC`,
  `PROC_DESC`,
  `SERV_CODE`,
  `SERV_DESC`,
  `SERV_TYPE`,
  `QTY`,
  `REJ_QTY`,
  `REJ_AMT`,
  `REJ_REASON`,
  `REJ_DESC`,
  `REPLICATIONDATETIME`,
  `CRT_DATE`,
  `UPD_DATE`,
  `STATUS`,
  `UPD_USER`,
  `PRESENT_AMT`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CL_CLM_TXN_LINE
WHERE
  (
    `UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['VOU_NO', 'LINE_NO', 'SERIAL_NO', 'BEN_HEAD', 'DIAG_CODE', 'PROC_CODE', 'DIAG_DESC', 'PROC_DESC', 'SERV_CODE', 'SERV_DESC', 'SERV_TYPE', 'QTY', 'REJ_QTY', 'REJ_AMT', 'REJ_REASON', 'REJ_DESC', 'REPLICATIONDATETIME', 'CRT_DATE', 'UPD_DATE', 'STATUS', 'UPD_USER', 'PRESENT_AMT'])
    df_row5 = talend_schema(df_row5, [('VOU_NO', 'String'), ('LINE_NO', 'Short'), ('SERIAL_NO', 'Short'), ('BEN_HEAD', 'String'), ('DIAG_CODE', 'String'), ('PROC_CODE', 'String'), ('DIAG_DESC', 'String'), ('PROC_DESC', 'String'), ('SERV_CODE', 'String'), ('SERV_DESC', 'String'), ('SERV_TYPE', 'String'), ('QTY', 'Short'), ('REJ_QTY', 'Short'), ('REJ_AMT', 'BigDecimal'), ('REJ_REASON', 'String'), ('REJ_DESC', 'String'), ('REPLICATIONDATETIME', 'Date'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('STATUS', 'String'), ('UPD_USER', 'String'), ('PRESENT_AMT', 'Integer')])
    # --- tMap tMap_3
    _m = df_row5.alias('row5')
    df_copyOftarget = _m.select(
    F.col("row5.VOU_NO").alias('claim_id'),
    F.col("row5.LINE_NO").cast("decimal(38,10)").alias('line_no'),
    F.col("row5.SERIAL_NO").alias('serial_no'),
    F.col("row5.BEN_HEAD").alias('benefit_head'),
    F.col("row5.DIAG_CODE").alias('diagnosis_code'),
    F.col("row5.PROC_CODE").alias('precedure_code'),
    F.col("row5.DIAG_DESC").alias('diagnosis_desc'),
    F.col("row5.PROC_DESC").alias('precedure_desc'),
    F.col("row5.SERV_CODE").alias('service_code'),
    F.col("row5.SERV_DESC").alias('service_description'),
    F.col("row5.SERV_TYPE").alias('service_type'),
    F.when((~ISNULL(F.col("row5.QTY"))), F.col("row5.QTY").cast("decimal(38,10)")).otherwise(F.lit(None)).alias('quantity'),
    F.when((~ISNULL(F.col("row5.REJ_QTY"))), F.col("row5.REJ_QTY").cast("decimal(38,10)")).otherwise(F.lit(None)).alias('reject_quantity'),
    F.col("row5.REJ_AMT").alias('reject_amount'),
    F.col("row5.REJ_REASON").alias('reject_reason'),
    F.col("row5.REJ_DESC").alias('reject_description'),
    F.col("row5.DIAG_CODE").alias('primary_disease_condition_code_icd'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('N').alias('deletion_status'),
    F.col("row5.REPLICATIONDATETIME").alias('replicationdatetime'),
    F.col("row5.CRT_DATE").alias('create_datetime_src'),
    F.col("row5.UPD_DATE").alias('upd_datetime_src'),
    F.lit(context.source_system1).alias('source_application'),
    F.col("row5.STATUS").alias('cashless_reimbursement_status'),
    F.col("row5.UPD_USER").alias('claim_decision_user'),
    F.col("row5.PRESENT_AMT").alias('billed_amount')
)
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name_log}"
    _res = write_delta(df_copyOftarget.select(F.col("claim_id").alias("claim_id"), F.col("line_no").alias("line_no"), F.col("serial_no").alias("serial_no"), F.col("benefit_head").alias("benefit_head"), F.col("diagnosis_code").alias("diagnosis_code"), F.col("precedure_code").alias("precedure_code"), F.col("diagnosis_desc").alias("diagnosis_desc"), F.col("precedure_desc").alias("precedure_desc"), F.col("service_code").alias("service_code"), F.col("service_description").alias("service_description"), F.col("service_type").alias("service_type"), F.col("quantity").alias("quantity"), F.col("reject_quantity").alias("reject_quantity"), F.col("reject_amount").alias("reject_amount"), F.col("reject_reason").alias("reject_reason"), F.col("reject_description").alias("reject_description"), F.col("primary_disease_condition_code_icd").alias("primary_disease_condition_code_icd"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("source_application").alias("source_application"), F.col("cashless_reimbursement_status").alias("cashless_reimbursement_status"), F.col("claim_decision_user").alias("claim_decision_user"), F.col("billed_amount").alias("billed_amount")), _t, 'UPDATE_OR_INSERT', keys=['claim_id', 'line_no', 'serial_no', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    sj_tDBInput_5()  # SUBJOB_OK tDBInput_3 -> tDBInput_5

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
    # --- tPostgresqlInput tDBInput_5 (target)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    df_row18 = by_position(read_sql(f"""
SELECT
  `claim_id`,
  `line_no`,
  `serial_no`
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name_log}`
WHERE
  UPPER(source_application) = 'PHOENIX' AND deletion_status = 'N'
"""), ['claim_id', 'line_no', 'serial_no'])
    df_row18 = talend_schema(df_row18, [('claim_id', 'String'), ('line_no', 'Short'), ('serial_no', 'Short')])
    # --- tPostgresqlInput tDBInput_6 (CL_CLM_TXN_LINE)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema1
    df_row19 = by_position(read_sql(f"""
SELECT DISTINCT
  PD.`VOU_NO`,
  PD.`LINE_NO`,
  PD.`SERIAL_NO`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CL_CLM_TXN_LINE AS PD
"""), ['VOU_NO', 'LINE_NO', 'SERIAL_NO'])
    df_row19 = talend_schema(df_row19, [('VOU_NO', 'String'), ('LINE_NO', 'Short'), ('SERIAL_NO', 'Short')])
    # --- tMap tMap_4
    _m = df_row18.alias('row18')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['VOU_NO', 'LINE_NO', 'SERIAL_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row18.claim_id")).eqNullSafe(F.col("row19.VOU_NO")) & (F.col("row18.line_no")).eqNullSafe(F.col("row19.LINE_NO")) & (F.col("row18.serial_no")).eqNullSafe(F.col("row19.SERIAL_NO")), 'left')
    df_copyOfout3 = _m.filter(((F.col("row19.VOU_NO").isNull() & (F.col("row19.SERIAL_NO") == F.lit(0))) & (F.col("row19.LINE_NO") == F.lit(0)))).select(
    F.col("row18.claim_id").alias('claim_id'),
    F.col("row18.line_no").alias('line_no'),
    F.col("row18.serial_no").alias('serial_no'),
    F.lit(context.source_system1).alias('source_application'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name_log}"
    _res = write_delta(df_copyOfout3.select(F.col("claim_id").alias("claim_id"), F.col("line_no").alias("line_no"), F.col("serial_no").alias("serial_no"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['claim_id', 'line_no', 'serial_no', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (claims_registration_details_log_hist)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.hist_table_name_log}` (
  claim_id,
  line_no,
  benefit_head,
  diagnosis_code,
  precedure_code,
  diagnosis_desc,
  precedure_desc,
  service_code,
  service_description,
  service_type,
  quantity,
  reject_quantity,
  reject_amount,
  reject_reason,
  reject_description,
  primary_disease_condition_code_icd,
  creation_date_and_time,
  last_updated_date_and_time,
  deletion_status,
  replicationdatetime,
  create_datetime_src,
  upd_datetime_src,
  source_application,
  cashless_reimbursement_status,
  deduction_reasons,
  claim_decision_user,
  billed_amount,
  serial_no
)
SELECT
  claim_id,
  line_no,
  benefit_head,
  diagnosis_code,
  precedure_code,
  diagnosis_desc,
  precedure_desc,
  service_code,
  service_description,
  service_type,
  quantity,
  reject_quantity,
  reject_amount,
  reject_reason,
  reject_description,
  primary_disease_condition_code_icd,
  creation_date_and_time,
  last_updated_date_and_time,
  deletion_status,
  replicationdatetime,
  create_datetime_src,
  upd_datetime_src,
  source_application,
  cashless_reimbursement_status,
  deduction_reasons,
  claim_decision_user,
  billed_amount,
  serial_no
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name_log}`
WHERE
  UPPER(source_application) = 'PHOENIX' AND last_updated_date_and_time > '{context.last_load_date}'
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
