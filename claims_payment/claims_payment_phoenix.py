# Databricks notebook source
# Translated from Talend job claims_payment_phoenix 0.3 (claims_payment/process/claims_payment_phoenix_0.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'claims_payment_phoenix'
CONTEXT_TYPES = {'context_file_path': 'String',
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
 'last_load_date2': 'String',
 'sourcedbmainschema2': 'String',
 'source_system2': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'incremental_end_datetime': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'context_file_path': None,
 'dayscount': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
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
 'last_load_date': None,
 'load_from_date': '1/1/1900 0:00',
 'source_system': 'MAXIMUS',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'table_name': None,
 'target_table_name': 'claims_payment',
 'last_load_date2': None,
 'sourcedbmainschema2': 'PHOENIX',
 'source_system2': 'PHOENIX',
 'config_file_path': '"/home/nivanewbi/context_claims_payment.csv"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'incremental_end_datetime': None,
 'hist_table_name': 'claims_payment_hist'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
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
    context.source_table_name = 'CL_PAY_DTL'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_4()  # SUBJOB_OK tJava_1 -> tJava_4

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
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_2 -> tJava_3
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

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_4 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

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
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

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
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_6
        sj_tJava_6()
    if context.incrementalload:  # RunIf tJava_7 -> tJava_11
        sj_tJava_11()
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (CL_PAY_DTL)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row1 = by_position(read_sql(f"""
SELECT
  PD.`PAY_AMT`,
  PD.`PAY_DATE`,
  PD.`VOU_NO`,
  PD.`CHQ_NO`,
  PD.`SEQ_NO`,
  PD.`PAY_DESC`,
  PD.`BATCH_ID`,
  CASE
    WHEN UPPER(TRIM(PD.`SUBMIT_BY`)) = 'P'
    THEN 'Hospital'
    WHEN UPPER(TRIM(PD.`SUBMIT_BY`)) = 'M'
    THEN 'Member'
    ELSE NULL
  END AS `CLAIM_TYPE`,
  PD.`REPLICATIONDATETIME`,
  PD.`CRT_DATE`,
  PD.`UPD_DATE`,
  SC1.`EDESC` AS `PAYMENT_METHOD`,
  SC2.`EDESC` AS `PAYMENT_TYPE`,
  PS.`CLM_BANK_HOLDER_NAME`,
  PS.`CLM_PAY_METHOD`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CL_PAY_DTL AS PD
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS SC1
  ON PD.`PAY_METHOD` = SC1.`SYS_CODE` AND SC1.`SYS_TYPE` = 'PAY_METHOD'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS SC2
  ON PD.`PAY_TYPE` = SC2.`SYS_CODE` AND SC2.`SYS_TYPE` = 'PAY_TYPE'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CL_CLM_PAYMENT_SETTING AS PS
  ON PD.`VOU_NO` = PS.`VOU_NO`
/* WHERE PD.\"SEQ_NO\" IN (61,62,63,81,82,83) */
WHERE
  CAST(PD.`CRT_DATE` AS DATE) < CAST(CURRENT_TIMESTAMP() AS DATE)
"""), ['PAY_AMT', 'PAY_DATE', 'VOU_NO', 'CHQ_NO', 'SEQ_NO', 'PAY_DESC', 'BATCH_ID', 'CLAIM_TYPE', 'REPLICATIONDATETIME', 'CRT_DATE', 'UPD_DATE', 'PAYMENT_METHOD', 'PAYMENT_TYPE', 'CLM_BANK_HOLDER_NAME', 'CLM_PAY_METHOD'])
    df_row1 = talend_schema(df_row1, [('PAY_AMT', 'BigDecimal'), ('PAY_DATE', 'Date'), ('VOU_NO', 'String'), ('CHQ_NO', 'String'), ('SEQ_NO', 'Long'), ('PAY_DESC', 'String'), ('BATCH_ID', 'Long'), ('CLAIM_TYPE', 'String'), ('REPLICATIONDATETIME', 'Date'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('PAYMENT_METHOD', 'String'), ('PAYMENT_TYPE', 'String'), ('CLM_BANK_HOLDER_NAME', 'String'), ('CLM_PAY_METHOD', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    F.col("row1.VOU_NO").alias('claim_id'),
    F.col("row1.SEQ_NO").alias('payment_sequence_no'),
    F.col("row1.PAY_AMT").alias('final_payment'),
    F.col("row1.CLM_PAY_METHOD").alias('payment_mode'),
    F.col("row1.CLM_BANK_HOLDER_NAME").alias('payer_name'),
    F.col("row1.PAY_DATE").alias('payment_date'),
    F.col("row1.CHQ_NO").alias('reference_id'),
    F.col("row1.PAYMENT_METHOD").alias('payment_method'),
    F.col("row1.PAY_DESC").alias('payment_description'),
    F.col("row1.BATCH_ID").alias('payment_batch_id'),
    F.col("row1.PAYMENT_TYPE").alias('payment_type'),
    F.col("row1.CLAIM_TYPE").alias('claim_type'),
    F.col("row1.REPLICATIONDATETIME").alias('replicationdatetime'),
    F.col("row1.CRT_DATE").alias('create_datetime_src'),
    F.col("row1.UPD_DATE").alias('upd_datetime_src'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('NO').alias('deletion_status'),
    F.lit(context.source_system2).alias('source_application'),
    getCurrentDate().alias('creation_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_2 (claims_payment)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("claim_id").alias("claim_id"), F.col("payment_sequence_no").alias("payment_sequence_no"), F.col("final_payment").alias("final_payment"), F.col("payment_mode").alias("payment_mode"), F.col("payer_name").alias("payer_name"), F.col("payment_date").alias("payment_date"), F.col("reference_id").alias("reference_id"), F.col("payment_method").alias("payment_method"), F.col("payment_description").alias("payment_description"), F.col("payment_batch_id").alias("payment_batch_id"), F.col("payment_type").alias("payment_type"), F.col("claim_type").alias("claim_type"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_8 -> tDBInput_3
    sj_tJava_9()  # SUBJOB_OK tJava_8 -> tJava_9

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (claims_payment)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    df_row9 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`replicationdatetime`), '1900-01-01 00:00:00') AS last_load_date2
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_payment
WHERE
  `source_application` = 'PHOENIX'
"""), ['last_load_date2'])
    df_row9 = talend_schema(df_row9, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row9 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_2
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_2 -> tDBRow_1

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
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_11 -> tDBInput_4
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_11 -> tSetGlobalVar_2

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (CL_PAY_DTL)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row2 = by_position(read_sql(f"""
SELECT
  PD.`PAY_AMT`,
  PD.`PAY_DATE`,
  PD.`VOU_NO`,
  PD.`CHQ_NO`,
  PD.`SEQ_NO`,
  PD.`PAY_DESC`,
  PD.`BATCH_ID`,
  CASE
    WHEN UPPER(TRIM(PD.`SUBMIT_BY`)) = 'P'
    THEN 'Hospital'
    WHEN UPPER(TRIM(PD.`SUBMIT_BY`)) = 'M'
    THEN 'Member'
    ELSE NULL
  END AS `CLAIM_TYPE`,
  PD.`REPLICATIONDATETIME`,
  PD.`CRT_DATE`,
  PD.`UPD_DATE`,
  SC1.`EDESC` AS `PAYMENT_METHOD`,
  SC2.`EDESC` AS `PAYMENT_TYPE`,
  PS.`CLM_BANK_HOLDER_NAME`,
  PS.`CLM_PAY_METHOD`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CL_PAY_DTL AS PD
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS SC1
  ON PD.`PAY_METHOD` = SC1.`SYS_CODE` AND SC1.`SYS_TYPE` = 'PAY_METHOD'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.SY_SYS_CODE AS SC2
  ON PD.`PAY_TYPE` = SC2.`SYS_CODE` AND SC2.`SYS_TYPE` = 'PAY_TYPE'
LEFT JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CL_CLM_PAYMENT_SETTING AS PS
  ON PD.`VOU_NO` = PS.`VOU_NO`
/* WHERE PD.\"SEQ_NO\" IN (61,62,63,81,82,83) */
WHERE
  (
    PD.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR PD.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['PAY_AMT', 'PAY_DATE', 'VOU_NO', 'CHQ_NO', 'SEQ_NO', 'PAY_DESC', 'BATCH_ID', 'CLAIM_TYPE', 'REPLICATIONDATETIME', 'CRT_DATE', 'UPD_DATE', 'PAYMENT_METHOD', 'PAYMENT_TYPE', 'CLM_BANK_HOLDER_NAME', 'CLM_PAY_METHOD'])
    df_row2 = talend_schema(df_row2, [('PAY_AMT', 'BigDecimal'), ('PAY_DATE', 'Date'), ('VOU_NO', 'String'), ('CHQ_NO', 'String'), ('SEQ_NO', 'Long'), ('PAY_DESC', 'String'), ('BATCH_ID', 'Long'), ('CLAIM_TYPE', 'String'), ('REPLICATIONDATETIME', 'Date'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('PAYMENT_METHOD', 'String'), ('PAYMENT_TYPE', 'String'), ('CLM_BANK_HOLDER_NAME', 'String'), ('CLM_PAY_METHOD', 'String')])
    # --- tMap tMap_2
    _m = df_row2.alias('row2')
    df_copyOfout1 = _m.select(
    F.col("row2.VOU_NO").alias('claim_id'),
    F.col("row2.SEQ_NO").alias('payment_sequence_no'),
    F.col("row2.PAY_AMT").alias('final_payment'),
    F.col("row2.CLM_PAY_METHOD").alias('payment_mode'),
    F.col("row2.CLM_BANK_HOLDER_NAME").alias('payer_name'),
    F.col("row2.PAY_DATE").alias('payment_date'),
    F.col("row2.CHQ_NO").alias('reference_id'),
    F.col("row2.PAYMENT_METHOD").alias('payment_method'),
    F.col("row2.PAY_DESC").alias('payment_description'),
    F.col("row2.BATCH_ID").alias('payment_batch_id'),
    F.col("row2.PAYMENT_TYPE").alias('payment_type'),
    F.col("row2.CLAIM_TYPE").alias('claim_type'),
    F.col("row2.REPLICATIONDATETIME").alias('replicationdatetime'),
    F.col("row2.CRT_DATE").alias('create_datetime_src'),
    F.col("row2.UPD_DATE").alias('upd_datetime_src'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('deletion_status'),
    F.lit(context.source_system2).alias('source_application')
)
    # --- tPostgresqlOutput tDBOutput_5 (claims_payment)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1.select(F.col("claim_id").alias("claim_id"), F.col("payment_sequence_no").alias("payment_sequence_no"), F.col("final_payment").alias("final_payment"), F.col("payment_mode").alias("payment_mode"), F.col("payer_name").alias("payer_name"), F.col("payment_date").alias("payment_date"), F.col("reference_id").alias("reference_id"), F.col("payment_method").alias("payment_method"), F.col("payment_description").alias("payment_description"), F.col("payment_batch_id").alias("payment_batch_id"), F.col("payment_type").alias("payment_type"), F.col("claim_type").alias("claim_type"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application")), _t, 'UPDATE_OR_INSERT', keys=['payment_sequence_no', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBInput_5()  # SUBJOB_OK tDBInput_4 -> tDBInput_5

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_5_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_5_NB_LINE_UPDATED')

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row17 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_3
    _m = df_row17.alias('row17')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row17.moment").alias('moment'),
    F.col("row17.pid").alias('pid'),
    F.col("row17.root_pid").alias('root_pid'),
    F.col("row17.father_pid").alias('father_pid'),
    F.col("row17.project").alias('project'),
    F.col("row17.job").alias('job'),
    F.col("row17.context").alias('context'),
    F.col("row17.priority").alias('priority'),
    F.col("row17.type").alias('type'),
    F.col("row17.origin").alias('origin'),
    F.col("row17.message").alias('message'),
    F.col("row17.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row17.moment").alias('moment'),
    F.col("row17.job").alias('job_name'),
    F.col("row17.message").alias('message'),
    F.col("row17.root_pid").alias('root_pid')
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
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tJavaRow tJavaRow_3
    row17 = single_row(df_row17)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row17['message']
        job_name = row17['job']
        error_time = row17['moment']
        root_pid = row17['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row18 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row18.collect():  # Talend sends one mail per incoming row
        row18 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (CL_PAY_DTL_history)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row3 = by_position(read_sql(f"""
SELECT
  PD.`SEQ_NO`
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CL_PAY_DTL_history AS PD
WHERE
  header_change_oper = 'D'
  AND (
    PD.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR PD.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['SEQ_NO'])
    df_row3 = talend_schema(df_row3, [('SEQ_NO', 'Long')])
    # --- tMap tMap_4
    _m = df_row3.alias('row3')
    df_out3 = _m.select(
    F.col("row3.SEQ_NO").alias('payment_sequence_no'),
    F.lit(context.source_system2).alias('source_application'),
    F.lit('YES').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_8 (claims_payment)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_out3.select(F.col("payment_sequence_no").alias("payment_sequence_no"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['payment_sequence_no', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (target_table_hist)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.hist_table_name}` (
  claim_id,
  payment_sequence_no,
  final_payment,
  payment_mode,
  payer_name,
  payment_date,
  reference_id,
  payment_method,
  payment_description,
  payment_batch_id,
  payment_type,
  claim_type,
  replicationdatetime,
  create_datetime_src,
  upd_datetime_src,
  last_updated_date_and_time,
  deletion_status,
  source_application,
  creation_date_and_time
)
SELECT
  claim_id,
  payment_sequence_no,
  final_payment,
  payment_mode,
  payer_name,
  payment_date,
  reference_id,
  payment_method,
  payment_description,
  payment_batch_id,
  payment_type,
  claim_type,
  replicationdatetime,
  create_datetime_src,
  upd_datetime_src,
  last_updated_date_and_time,
  deletion_status,
  source_application,
  creation_date_and_time
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}' AND LOWER(source_application) = 'phoenix'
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
