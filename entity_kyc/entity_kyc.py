# Databricks notebook source
# Translated from Talend job entity_kyc 2.7 (entity_kyc/process/entity_kyc_2.7.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'entity_kyc'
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
 'sourcedbserver': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'toemail': 'String',
 'max_rejection_id': 'Integer',
 'last_load_date': 'String',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'loop_count': 'Integer',
 'last_load_date2': 'String',
 'rejected_records_table': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'entity_kyc_hist': 'String',
 'file_path': 'String',
 'environment': 'String',
 'incremental_end_datetime': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '01-01-1900 00:00',
 'source_system': 'MAXIMUS',
 'source_system2': 'PHOENIX',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': 'PHOENIX',
 'sourcedbserver': '172.23.119.185',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'entity_kyc',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'toemail': None,
 'max_rejection_id': None,
 'last_load_date': None,
 'rejection_reason': None,
 'rejected_count': None,
 'loop_count': None,
 'last_load_date2': None,
 'rejected_records_table': 'rejected_records',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'entity_kyc_hist': 'entity_kyc_hist',
 'file_path': '"/home/nivanewbi/context_entity_kyc_preprod.csv"',
 'environment': 'Prod',
 'incremental_end_datetime': None}  # non-secret values from the Talend context file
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
    context.incrementalload = False
    context.source_table_name = 'MR_CUSTOMER_TBL'
    context.max_rejection_id = 0
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_3()  # COMPONENT_OK tJava_1 -> tDBConnection_3
    sj_tJava_8()  # SUBJOB_OK tJava_1 -> tJava_8

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_ods_cur_mdm_master)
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
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    # --- tPostgresqlConnection tDBConnection_2 (log_db)
    # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_stg_maximus)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # SUBJOB_ERROR tDBConnection_3 -> tJava_3
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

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
    # --- tPostgresqlClose tDBClose_1 (postgre_stg_maximus)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_1 -> tDBClose_4

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (postgre_ods_cur_mdm_master)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (MR_CUSTOMER_TBL)
    df_row1 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    `PIVOTAL_ID`,
    `CKYC_NUMBER`,
    CAST(`CONT_NO` AS DECIMAL(15, 0)) AS CONT_NO,
    CASE WHEN `PROP_NOT_INS` = 'N' THEN 'Y' ELSE 'N' END AS `PROP_NOT_INS`,
    `GSTIN_NO`,
    `KYC_IDENTITY_RECORD_NUMBER`,
    `KYC_ADDRESS_RECORD_NUMBER`,
    `KYC_DONE`,
    `PAN_NO`,
    `AADHAR_NO`,
    `KYC_IDENTITY_MASTER` AS ckyc_id_shortcode,
    `KYC_ADDRESS_MASTER` AS ckyc_address_shortcode,
    CASE WHEN `KYC_DONE` = 'Y' OR `CKYC_NUMBER` IS NOT NULL THEN 1 ELSE 0 END AS FLG,
    ROW_NUMBER() OVER (PARTITION BY `PIVOTAL_ID`, `CONT_NO` ORDER BY `CRT_DATE` DESC NULLS FIRST) AS RWN,
    COALESCE(`KYC_IDENTITY_MASTER`, '') AS `KYC_IDENTITY_MASTER`,
    COALESCE(`KYC_ADDRESS_MASTER`, '') AS `KYC_ADDRESS_MASTER`,
    `CRT_DATE` AS create_datetime_src,
    `UPD_DATE` AS upd_datetime_src,
    `REPLICATIONDATETIME` AS replicationdatetime
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL
) AS Z
WHERE
  RWN = 1 /* and CONT_NO='32326637' */ /* WHERE \"KYC_DONE\"!='Y' */ /* AND \"CKYC_NUMBER\" IS   NULL */ /* AND \"PIVOTAL_ID\"='2002489859' */ /* LIMIT 1000 */
"""), ['PIVOTAL_ID', 'CKYC_NUMBER', 'CONT_NO', 'PROP_NOT_INS', 'GSTIN_NO', 'KYC_IDENTITY_RECORD_NUMBER', 'KYC_ADDRESS_RECORD_NUMBER', 'KYC_DONE', 'PAN_NO', 'AADHAR_NO', 'ckyc_id_shortcode', 'ckyc_address_shortcode', 'FLG', 'RWN', 'KYC_IDENTITY_MASTER', 'KYC_ADDRESS_MASTER', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime'])
    df_row1 = talend_schema(df_row1, [('PIVOTAL_ID', 'String'), ('CKYC_NUMBER', 'String'), ('CONT_NO', 'Long'), ('PROP_NOT_INS', 'String'), ('GSTIN_NO', 'String'), ('KYC_IDENTITY_RECORD_NUMBER', 'String'), ('KYC_ADDRESS_RECORD_NUMBER', 'String'), ('KYC_DONE', 'String'), ('PAN_NO', 'String'), ('AADHAR_NO', 'String'), ('ckyc_id_shortcode', 'String'), ('ckyc_address_shortcode', 'String'), ('FLG', 'Integer'), ('RWN', 'Integer'), ('KYC_IDENTITY_MASTER', 'String'), ('KYC_ADDRESS_MASTER', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date')])
    globalMap["tDBInput_1_NB_LINE"] = df_row1.count()
    # --- tPostgresqlInput tDBInput_11 (parameter)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row21 = by_position(read_sql(f"""
SELECT DISTINCT
  `parameter`,
  `name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  `key` = 'KYC' AND `lookup` = 'Identity' AND `parameter` IS NOT NULL
"""), ['parameter', 'name'])
    df_row21 = talend_schema(df_row21, [('parameter', 'String'), ('name', 'String')])
    # --- tPostgresqlInput tDBInput_12 (parameter)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row22 = by_position(read_sql(f"""
SELECT DISTINCT
  `parameter`,
  `name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  `key` = 'KYC' AND `lookup` = 'Address' AND `parameter` IS NOT NULL
"""), ['parameter', 'name'])
    df_row22 = talend_schema(df_row22, [('parameter', 'String'), ('name', 'String')])
    # --- tMap tMap_1
    _m = df_row1.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row1')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.KYC_IDENTITY_MASTER")).eqNullSafe(F.col("row21.parameter")), 'left')
    _lk = df_row22.alias('row22')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.KYC_ADDRESS_MASTER")).eqNullSafe(F.col("row22.parameter")), 'left')
    _m = _m.withColumn("__var_customer_id_flg", F.when(ISNULL(F.col("row1.PIVOTAL_ID")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_cont_no_flg", F.when(ISNULL(F.col("row1.CONT_NO")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_aadhar_no_numeric_Flg", F.when(ISNULL(F.col("row1.AADHAR_NO")), F.lit(True)).otherwise(F.when((F.when(F.col("row1.AADHAR_NO").rlike("^[0-9]+$"), F.lit(1)).otherwise(F.lit(0)) == F.lit(1)), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_aadhar_no_msg", F.when((F.col("__var_aadhar_no_numeric_Flg") == F.lit(False)), F.lit('AADHAR_NO')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_customer_msg", F.when((F.col("__var_customer_id_flg") == F.lit(False)), F.lit('PIVOTAL_ID')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_cont_no_msg", F.when((F.col("__var_cont_no_flg") == F.lit(False)), F.lit('CONT_NO')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((F.col("__var_cont_no_flg") == F.lit(True)) & (F.col("__var_customer_id_flg") == F.lit(True))) & (F.col("__var_aadhar_no_numeric_Flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_identifier2", F.when((F.col("row1.FLG") == F.lit(1)), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(F.when((F.col("__var_identifier2") == F.lit(True)), F.lit('')).otherwise(F.lit(jconcat("KYC_DONE is 'N' and CKYC_NUMBER is null", ' ; '))), F.when((F.col("__var_customer_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_customer_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_cont_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_cont_no_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_aadhar_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_aadhar_no_msg"), F.lit(' invalid format')))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(F.when((F.col("__var_identifier2") == F.lit(True)), F.lit('')).otherwise(F.lit('KYC_DONE ; CKYC_NUMBER')), F.when((F.col("__var_customer_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_customer_msg"))), F.when((F.col("__var_cont_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_cont_no_msg")))), F.when((F.col("__var_aadhar_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_aadhar_no_msg")))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, ((F.col("__var_identifier") == F.lit(False)) | (F.col("__var_identifier2") == F.lit(False))), F.lit(0))  # Numeric.sequence, row by row
    df_out1 = _m.select(
    F.col("row1.PIVOTAL_ID").alias('customer_id'),
    F.col("row1.CKYC_NUMBER").alias('ckyc_no'),
    F.col("row1.CONT_NO").alias('cont_no'),
    F.lit('Y').alias('is_proposor'),
    F.col("row1.PROP_NOT_INS").alias('is_proposor_insured'),
    F.col("row1.GSTIN_NO").alias('gst_no'),
    F.col("row21.name").alias('kyc_id_type'),
    F.col("row22.name").alias('address_id_type'),
    F.col("row1.KYC_IDENTITY_RECORD_NUMBER").alias('kyc_id_number'),
    F.col("row1.KYC_ADDRESS_RECORD_NUMBER").alias('address_id_number'),
    F.col("row1.KYC_DONE").alias('kyc_status'),
    F.lit('Individual').alias('entity_type'),
    F.col("row1.PAN_NO").alias('pan_number'),
    F.lit(None).alias('pan_issued_date'),
    F.col("row1.AADHAR_NO").alias('adhaar_no'),
    F.lit(None).alias('name_as_per_adhaar'),
    F.lit(None).alias('adhaar_issued_date'),
    F.lit(None).alias('name_as_per_gst'),
    F.lit(None).alias('gst_issued_date'),
    F.lit(None).alias('driving_license_no'),
    F.lit(None).alias('name_as_per_dl'),
    F.lit(None).alias('driving_license_issued_date'),
    F.lit(None).alias('driving_license_validity_to'),
    F.lit(None).alias('voter_id'),
    F.lit(None).alias('namer_as_per_voter_id'),
    F.lit(None).alias('passport_no'),
    F.lit(None).alias('name_as_per_passport'),
    F.lit(None).alias('passport_issued_date'),
    F.lit(None).alias('passport_validity_to'),
    F.lit(None).alias('ekyc_no'),
    F.lit(None).alias('abha_no'),
    F.lit(None).alias('abha_address'),
    F.lit(None).alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.ckyc_id_shortcode").alias('ckyc_id_shortcode'),
    F.col("row1.ckyc_address_shortcode").alias('ckyc_address_shortcode'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime')
)
    df_mandatory_rejected = _m.filter((((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True))) | (~F.col("__var_identifier2")))).select(
    F.col("row1.PIVOTAL_ID").alias('PIVOTAL_ID'),
    F.col("row1.CONT_NO").alias('CONT_NO'),
    F.col("row1.AADHAR_NO").alias('AADHAR_NO'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_invalid_rejected = _m.filter((((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False))) | (~F.col("__var_identifier2")))).select(
    F.col("row1.PIVOTAL_ID").alias('PIVOTAL_ID'),
    F.col("row1.CONT_NO").alias('CONT_NO'),
    F.col("row1.AADHAR_NO").alias('AADHAR_NO'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tPostgresqlOutput tDBOutput_2 (entity_kyc)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("customer_id").alias("customer_id"), F.col("ckyc_no").alias("ckyc_no"), F.col("cont_no").alias("cont_no"), F.col("is_proposor").alias("is_proposor"), F.col("is_proposor_insured").alias("is_proposor_insured"), F.col("gst_no").alias("gst_no"), F.col("kyc_id_type").alias("kyc_id_type"), F.col("address_id_type").alias("address_id_type"), F.col("kyc_id_number").alias("kyc_id_number"), F.col("address_id_number").alias("address_id_number"), F.col("kyc_status").alias("kyc_status"), F.col("entity_type").alias("entity_type"), F.col("pan_number").alias("pan_number"), F.col("pan_issued_date").alias("pan_issued_date"), F.col("adhaar_no").alias("adhaar_no"), F.col("name_as_per_adhaar").alias("name_as_per_adhaar"), F.col("adhaar_issued_date").alias("adhaar_issued_date"), F.col("name_as_per_gst").alias("name_as_per_gst"), F.col("gst_issued_date").alias("gst_issued_date"), F.col("driving_license_no").alias("driving_license_no"), F.col("name_as_per_dl").alias("name_as_per_dl"), F.col("driving_license_issued_date").alias("driving_license_issued_date"), F.col("driving_license_validity_to").alias("driving_license_validity_to"), F.col("voter_id").alias("voter_id"), F.col("namer_as_per_voter_id").alias("namer_as_per_voter_id"), F.col("passport_no").alias("passport_no"), F.col("name_as_per_passport").alias("name_as_per_passport"), F.col("passport_issued_date").alias("passport_issued_date"), F.col("passport_validity_to").alias("passport_validity_to"), F.col("ekyc_no").alias("ekyc_no"), F.col("abha_no").alias("abha_no"), F.col("abha_address").alias("abha_address"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("ckyc_id_shortcode").alias("ckyc_id_shortcode"), F.col("ckyc_address_shortcode").alias("ckyc_address_shortcode"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row3 = write_json_field(df_mandatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('PIVOTAL_ID', 'PIVOTAL_ID', True), ('CONT_NO', 'CONT_NO', False), ('AADHAR_NO', 'AADHAR_NO', False)], groups=[('source_field', 'source_field'), ('rejection_reason', 'rejection_reason'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_3
    _m = df_row3.alias('row3')
    df_out8 = _m.select(
    F.col("row3.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row3.source_field").alias('source_field'),
    F.col("row3.root").alias('rejected_record'),
    F.col("row3.rejection_reason").alias('rejection_reason'),
    F.lit('entity_kyc_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_3 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out8.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row2 = write_json_field(df_invalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('PIVOTAL_ID', 'PIVOTAL_ID', True), ('CONT_NO', 'CONT_NO', False), ('AADHAR_NO', 'AADHAR_NO', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_2
    _m = df_row2.alias('row2')
    df_out2 = _m.filter(F.col("row2.rejection_reason").contains(F.lit('invalid'))).select(
    F.col("row2.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row2.source_field").alias('source_field'),
    F.col("row2.root").alias('rejected_record'),
    F.col("row2.rejection_reason").alias('rejection_reason'),
    F.lit('entity_kyc_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_4 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out2.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_4 -> tJava_6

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
    sj_tJava_5()  # COMPONENT_OK tDBOutput_1 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_5 -> tDBInput_2

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row12 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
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
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_12
        sj_tJava_12()
    if context.incrementalload:  # RunIf tJava_6 -> tJava_13
        sj_tJava_13()
    sj_tJava_10()  # SUBJOB_OK tJava_6 -> tJava_10

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_8 -> tDBInput_3
    sj_tJava_4()  # SUBJOB_OK tJava_8 -> tJava_4

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (control_input)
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
    sj_tJava_9()  # COMPONENT_OK tJavaRow_2 -> tJava_9

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (MR_CUSTOMER_TBL)
    df_row9 = by_position(read_sql(f"""
SELECT
  MAX(`UPD_DATE`) AS last_load_date2
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL
"""), ['last_load_date2'])
    df_row9 = talend_schema(df_row9, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row9 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        else:
            context.last_load_date2 = '1900-01-01 00:00:00'
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_2
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_3
    sj_tJava_7()  # SUBJOB_OK tJava_11 -> tJava_7

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row4 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_7_NB_LINE_INSERTED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row4.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_12 -> tDBInput_1
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_12 -> tSetGlobalVar_2

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_10 (entity_kyc)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row19 = by_position(read_sql(f"""
SELECT
  `customer_id`,
  `ckyc_no`,
  `cont_no`,
  `is_proposor`,
  `is_proposor_insured`,
  `gst_no`,
  `kyc_id_type`,
  `address_id_type`,
  `kyc_id_number`,
  `address_id_number`,
  `kyc_status`,
  `entity_type`,
  `pan_number`,
  `pan_issued_date`,
  `adhaar_no`,
  `name_as_per_adhaar`,
  `adhaar_issued_date`,
  `name_as_per_gst`,
  `gst_issued_date`,
  `driving_license_no`,
  `name_as_per_dl`,
  `driving_license_issued_date`,
  `driving_license_validity_to`,
  `voter_id`,
  `namer_as_per_voter_id`,
  `passport_no`,
  `name_as_per_passport`,
  `passport_issued_date`,
  `passport_validity_to`,
  `ekyc_no`,
  `abha_no`,
  `abha_address`,
  `deletion_status`,
  `source_application`,
  `creation_date_and_time`,
  `last_updated_date_and_time`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.target_table_name}`
"""), ['customer_id', 'ckyc_no', 'cont_no', 'is_proposor', 'is_proposor_insured', 'gst_no', 'kyc_id_type', 'address_id_type', 'kyc_id_number', 'address_id_number', 'kyc_status', 'entity_type', 'pan_number', 'pan_issued_date', 'adhaar_no', 'name_as_per_adhaar', 'adhaar_issued_date', 'name_as_per_gst', 'gst_issued_date', 'driving_license_no', 'name_as_per_dl', 'driving_license_issued_date', 'driving_license_validity_to', 'voter_id', 'namer_as_per_voter_id', 'passport_no', 'name_as_per_passport', 'passport_issued_date', 'passport_validity_to', 'ekyc_no', 'abha_no', 'abha_address', 'deletion_status', 'source_application', 'creation_date_and_time', 'last_updated_date_and_time'])
    df_row19 = talend_schema(df_row19, [('customer_id', 'String'), ('ckyc_no', 'String'), ('cont_no', 'Long'), ('is_proposor', 'String'), ('is_proposor_insured', 'String'), ('gst_no', 'String'), ('kyc_id_type', 'String'), ('address_id_type', 'String'), ('kyc_id_number', 'String'), ('address_id_number', 'String'), ('kyc_status', 'String'), ('entity_type', 'String'), ('pan_number', 'String'), ('pan_issued_date', 'Date'), ('adhaar_no', 'String'), ('name_as_per_adhaar', 'String'), ('adhaar_issued_date', 'Date'), ('name_as_per_gst', 'String'), ('gst_issued_date', 'Date'), ('driving_license_no', 'String'), ('name_as_per_dl', 'String'), ('driving_license_issued_date', 'Date'), ('driving_license_validity_to', 'Date'), ('voter_id', 'String'), ('namer_as_per_voter_id', 'String'), ('passport_no', 'String'), ('name_as_per_passport', 'String'), ('passport_issued_date', 'Date'), ('passport_validity_to', 'Date'), ('ekyc_no', 'String'), ('abha_no', 'String'), ('abha_address', 'String'), ('deletion_status', 'String'), ('source_application', 'String'), ('creation_date_and_time', 'Date'), ('last_updated_date_and_time', 'Date')])
    # --- tPostgresqlInput tDBInput_5 (MR_CUSTOMER_TBL)
    df_row5 = by_position(read_sql(f"""
SELECT
  *
FROM (
  SELECT
    `PIVOTAL_ID`,
    `CKYC_NUMBER`,
    CAST(`CONT_NO` AS DECIMAL(15, 0)) AS CONT_NO,
    CASE WHEN `PROP_NOT_INS` = 'N' THEN 'Y' ELSE 'N' END AS `PROP_NOT_INS`,
    `GSTIN_NO`,
    `KYC_IDENTITY_RECORD_NUMBER`,
    `KYC_ADDRESS_RECORD_NUMBER`,
    `KYC_DONE`,
    `PAN_NO`,
    `AADHAR_NO`,
    `KYC_IDENTITY_MASTER` AS ckyc_id_shortcode,
    `KYC_ADDRESS_MASTER` AS ckyc_address_shortcode,
    CASE WHEN `KYC_DONE` = 'Y' OR `CKYC_NUMBER` IS NOT NULL THEN 1 ELSE 0 END AS FLG,
    ROW_NUMBER() OVER (PARTITION BY `PIVOTAL_ID`, `CONT_NO` ORDER BY `CRT_DATE` DESC NULLS FIRST) AS RWN,
    COALESCE(`KYC_IDENTITY_MASTER`, '') AS `KYC_IDENTITY_MASTER`,
    COALESCE(`KYC_ADDRESS_MASTER`, '') AS `KYC_ADDRESS_MASTER`,
    `CRT_DATE` AS create_datetime_src,
    `UPD_DATE` AS upd_datetime_src,
    `REPLICATIONDATETIME` AS replicationdatetime
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL
  WHERE
    (
      `CRT_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR `UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
) AS Z
WHERE
  RWN = 1
"""), ['PIVOTAL_ID', 'CKYC_NUMBER', 'CONT_NO', 'PROP_NOT_INS', 'GSTIN_NO', 'KYC_IDENTITY_RECORD_NUMBER', 'KYC_ADDRESS_RECORD_NUMBER', 'KYC_DONE', 'PAN_NO', 'AADHAR_NO', 'ckyc_id_shortcode', 'ckyc_address_shortcode', 'FLG', 'RWN', 'KYC_IDENTITY_MASTER', 'KYC_ADDRESS_MASTER', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime'])
    df_row5 = talend_schema(df_row5, [('PIVOTAL_ID', 'String'), ('CKYC_NUMBER', 'String'), ('CONT_NO', 'Long'), ('PROP_NOT_INS', 'String'), ('GSTIN_NO', 'String'), ('KYC_IDENTITY_RECORD_NUMBER', 'String'), ('KYC_ADDRESS_RECORD_NUMBER', 'String'), ('KYC_DONE', 'String'), ('PAN_NO', 'String'), ('AADHAR_NO', 'String'), ('ckyc_id_shortcode', 'String'), ('ckyc_address_shortcode', 'String'), ('FLG', 'Integer'), ('RWN', 'Integer'), ('KYC_IDENTITY_MASTER', 'String'), ('KYC_ADDRESS_MASTER', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date')])
    globalMap["tDBInput_5_NB_LINE"] = df_row5.count()
    # --- tPostgresqlInput tDBInput_8 (parameter)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row17 = by_position(read_sql(f"""
SELECT DISTINCT
  `parameter`,
  `name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  `key` = 'KYC' AND `lookup` = 'Identity' AND `parameter` IS NOT NULL
"""), ['parameter', 'name'])
    df_row17 = talend_schema(df_row17, [('parameter', 'String'), ('name', 'String')])
    # --- tPostgresqlInput tDBInput_9 (parameter)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row18 = by_position(read_sql(f"""
SELECT DISTINCT
  `parameter`,
  `name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  `key` = 'KYC' AND `lookup` = 'Address' AND `parameter` IS NOT NULL
"""), ['parameter', 'name'])
    df_row18 = talend_schema(df_row18, [('parameter', 'String'), ('name', 'String')])
    # --- tMap tMap_4
    _m = df_row5.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row5')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.KYC_IDENTITY_MASTER")).eqNullSafe(F.col("row17.parameter")), 'left')
    _lk = df_row18.alias('row18')
    _lk = dedupe_lookup(_lk, ['parameter'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.KYC_ADDRESS_MASTER")).eqNullSafe(F.col("row18.parameter")), 'left')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['customer_id', 'cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.PIVOTAL_ID")).eqNullSafe(F.col("row19.customer_id")) & (F.col("row5.CONT_NO")).eqNullSafe(F.col("row19.cont_no")), 'left')
    _m = _m.withColumn("__var_customer_id_flg", F.when(ISNULL(F.col("row5.PIVOTAL_ID")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_cont_no_flg", F.when(ISNULL(F.col("row5.CONT_NO")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_aadhar_no_numeric_Flg", F.when(ISNULL(F.col("row5.AADHAR_NO")), F.lit(True)).otherwise(F.when((F.when(F.col("row5.AADHAR_NO").rlike("^[0-9]+$"), F.lit(1)).otherwise(F.lit(0)) == F.lit(1)), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_aadhar_no_msg", F.when((F.col("__var_aadhar_no_numeric_Flg") == F.lit(False)), F.lit('AADHAR_NO')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_customer_msg", F.when((F.col("__var_customer_id_flg") == F.lit(False)), F.lit('PIVOTAL_ID')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_cont_no_msg", F.when((F.col("__var_cont_no_flg") == F.lit(False)), F.lit('CONT_NO')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((F.col("__var_cont_no_flg") == F.lit(True)) & (F.col("__var_customer_id_flg") == F.lit(True))) & (F.col("__var_aadhar_no_numeric_Flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_identifier2", F.when((F.col("row5.FLG") == F.lit(1)), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(F.when((F.col("__var_identifier2") == F.lit(True)), F.lit('')).otherwise(F.lit(jconcat("KYC_DONE is 'N' and CKYC_NUMBER is null", ' ; '))), F.when((F.col("__var_customer_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_customer_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_cont_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_cont_no_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_aadhar_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_aadhar_no_msg"), F.lit(' invalid format')))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(F.when((F.col("__var_identifier2") == F.lit(True)), F.lit('')).otherwise(F.lit('KYC_DONE ; CKYC_NUMBER')), F.when((F.col("__var_customer_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_customer_msg"))), F.when((F.col("__var_cont_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_cont_no_msg")))), F.when((F.col("__var_aadhar_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_aadhar_no_msg")))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, ((F.col("__var_identifier") == F.lit(False)) | (F.col("__var_identifier2") == F.lit(False))), F.lit(0))  # Numeric.sequence, row by row
    _m = _m.withColumn("__var_var1", F.when(ISNULL(F.col("row19.customer_id")), F.lit(None)).otherwise(F.col("row19.customer_id")))
    _m = _m.withColumn("__var_var2", F.when(ISNULL(F.coalesce(F.col("row19.cont_no").cast("string"), F.lit("null"))), F.lit(None)).otherwise(F.coalesce(F.col("row19.cont_no").cast("string"), F.lit("null"))))
    df_out9 = _m.select(
    F.col("row5.PIVOTAL_ID").alias('customer_id'),
    F.col("row5.CKYC_NUMBER").alias('ckyc_no'),
    F.col("row5.CONT_NO").alias('cont_no'),
    F.lit('Y').alias('is_proposor'),
    F.col("row5.PROP_NOT_INS").alias('is_proposor_insured'),
    F.col("row5.GSTIN_NO").alias('gst_no'),
    F.col("row17.name").alias('kyc_id_type'),
    F.col("row18.name").alias('address_id_type'),
    F.col("row5.KYC_IDENTITY_RECORD_NUMBER").alias('kyc_id_number'),
    F.col("row5.KYC_ADDRESS_RECORD_NUMBER").alias('address_id_number'),
    F.col("row5.KYC_DONE").alias('kyc_status'),
    F.lit('Individual').alias('entity_type'),
    F.col("row5.PAN_NO").alias('pan_number'),
    F.lit(None).alias('pan_issued_date'),
    F.col("row5.AADHAR_NO").alias('adhaar_no'),
    F.lit(None).alias('name_as_per_adhaar'),
    F.lit(None).alias('adhaar_issued_date'),
    F.lit(None).alias('name_as_per_gst'),
    F.lit(None).alias('gst_issued_date'),
    F.lit(None).alias('driving_license_no'),
    F.lit(None).alias('name_as_per_dl'),
    F.lit(None).alias('driving_license_issued_date'),
    F.lit(None).alias('driving_license_validity_to'),
    F.lit(None).alias('voter_id'),
    F.lit(None).alias('namer_as_per_voter_id'),
    F.lit(None).alias('passport_no'),
    F.lit(None).alias('name_as_per_passport'),
    F.lit(None).alias('passport_issued_date'),
    F.lit(None).alias('passport_validity_to'),
    F.lit(None).alias('ekyc_no'),
    F.lit(None).alias('abha_no'),
    F.lit(None).alias('abha_address'),
    F.lit(None).alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row5.ckyc_id_shortcode").alias('ckyc_id_shortcode'),
    F.col("row5.ckyc_address_shortcode").alias('ckyc_address_shortcode'),
    F.col("row5.create_datetime_src").alias('create_datetime_src'),
    F.col("row5.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row5.replicationdatetime").alias('replicationdatetime')
)
    df_mandatory_rejected2 = _m.filter((((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True))) | (~F.col("__var_identifier2")))).select(
    F.col("row5.PIVOTAL_ID").alias('PIVOTAL_ID'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_invalid_rejected2 = _m.filter((((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False))) | (~F.col("__var_identifier2")))).select(
    F.col("row5.PIVOTAL_ID").alias('PIVOTAL_ID'),
    F.col("row5.AADHAR_NO").alias('AADHAR_NO'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_out3 = _m.filter((F.col("__var_var1").isNotNull() & F.col("__var_var2").isNotNull())).select(
    F.col("row19.customer_id").alias('customer_id'),
    F.col("row19.ckyc_no").alias('ckyc_no'),
    F.col("row19.cont_no").alias('cont_no'),
    F.col("row19.is_proposor").alias('is_proposor'),
    F.col("row19.is_proposor_insured").alias('is_proposor_insured'),
    F.col("row19.gst_no").alias('gst_no'),
    F.col("row19.kyc_id_type").alias('kyc_id_type'),
    F.col("row19.address_id_type").alias('address_id_type'),
    F.col("row19.kyc_id_number").alias('kyc_id_number'),
    F.col("row19.address_id_number").alias('address_id_number'),
    F.col("row19.kyc_status").alias('kyc_status'),
    F.col("row19.entity_type").alias('entity_type'),
    F.col("row19.pan_number").alias('pan_number'),
    F.col("row19.pan_issued_date").alias('pan_issued_date'),
    F.col("row19.adhaar_no").alias('adhaar_no'),
    F.col("row19.name_as_per_adhaar").alias('name_as_per_adhaar'),
    F.col("row19.adhaar_issued_date").alias('adhaar_issued_date'),
    F.col("row19.name_as_per_gst").alias('name_as_per_gst'),
    F.col("row19.gst_issued_date").alias('gst_issued_date'),
    F.col("row19.driving_license_no").alias('driving_license_no'),
    F.col("row19.name_as_per_dl").alias('name_as_per_dl'),
    F.col("row19.driving_license_issued_date").alias('driving_license_issued_date'),
    F.col("row19.driving_license_validity_to").alias('driving_license_validity_to'),
    F.col("row19.voter_id").alias('voter_id'),
    F.col("row19.namer_as_per_voter_id").alias('namer_as_per_voter_id'),
    F.col("row19.passport_no").alias('passport_no'),
    F.col("row19.name_as_per_passport").alias('name_as_per_passport'),
    F.col("row19.passport_issued_date").alias('passport_issued_date'),
    F.col("row19.passport_validity_to").alias('passport_validity_to'),
    F.col("row19.ekyc_no").alias('ekyc_no'),
    F.col("row19.abha_no").alias('abha_no'),
    F.col("row19.abha_address").alias('abha_address'),
    F.col("row19.deletion_status").alias('deletion_status'),
    F.col("row19.source_application").alias('source_application'),
    F.col("row19.creation_date_and_time").alias('creation_date_and_time'),
    F.col("row19.last_updated_date_and_time").alias('last_updated_date_and_time'),
    getCurrentDate().alias('hist_load_date'),
    F.col("row5.ckyc_id_shortcode").alias('ckyc_id_shortcode'),
    F.col("row5.ckyc_address_shortcode").alias('ckyc_address_shortcode')
)
    # --- tPostgresqlOutput tDBOutput_12 (entity_kyc_hist)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.entity_kyc_hist}"
    _res = write_delta(df_out3.select(F.col("customer_id").alias("customer_id"), F.col("ckyc_no").alias("ckyc_no"), F.col("cont_no").alias("cont_no"), F.col("is_proposor").alias("is_proposor"), F.col("is_proposor_insured").alias("is_proposor_insured"), F.col("gst_no").alias("gst_no"), F.col("kyc_id_type").alias("kyc_id_type"), F.col("address_id_type").alias("address_id_type"), F.col("kyc_id_number").alias("kyc_id_number"), F.col("address_id_number").alias("address_id_number"), F.col("kyc_status").alias("kyc_status"), F.col("entity_type").alias("entity_type"), F.col("pan_number").alias("pan_number"), F.col("pan_issued_date").alias("pan_issued_date"), F.col("adhaar_no").alias("adhaar_no"), F.col("name_as_per_adhaar").alias("name_as_per_adhaar"), F.col("adhaar_issued_date").alias("adhaar_issued_date"), F.col("name_as_per_gst").alias("name_as_per_gst"), F.col("gst_issued_date").alias("gst_issued_date"), F.col("driving_license_no").alias("driving_license_no"), F.col("name_as_per_dl").alias("name_as_per_dl"), F.col("driving_license_issued_date").alias("driving_license_issued_date"), F.col("driving_license_validity_to").alias("driving_license_validity_to"), F.col("voter_id").alias("voter_id"), F.col("namer_as_per_voter_id").alias("namer_as_per_voter_id"), F.col("passport_no").alias("passport_no"), F.col("name_as_per_passport").alias("name_as_per_passport"), F.col("passport_issued_date").alias("passport_issued_date"), F.col("passport_validity_to").alias("passport_validity_to"), F.col("ekyc_no").alias("ekyc_no"), F.col("abha_no").alias("abha_no"), F.col("abha_address").alias("abha_address"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("hist_load_date").alias("hist_load_date"), F.col("ckyc_id_shortcode").alias("ckyc_id_shortcode"), F.col("ckyc_address_shortcode").alias("ckyc_address_shortcode")), _t, 'INSERT', keys=['customer_id', 'cont_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7 (entity_kyc)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_out9.select(F.col("customer_id").alias("customer_id"), F.col("ckyc_no").alias("ckyc_no"), F.col("cont_no").alias("cont_no"), F.col("is_proposor").alias("is_proposor"), F.col("is_proposor_insured").alias("is_proposor_insured"), F.col("gst_no").alias("gst_no"), F.col("kyc_id_type").alias("kyc_id_type"), F.col("address_id_type").alias("address_id_type"), F.col("kyc_id_number").alias("kyc_id_number"), F.col("address_id_number").alias("address_id_number"), F.col("kyc_status").alias("kyc_status"), F.col("entity_type").alias("entity_type"), F.col("pan_number").alias("pan_number"), F.col("pan_issued_date").alias("pan_issued_date"), F.col("adhaar_no").alias("adhaar_no"), F.col("name_as_per_adhaar").alias("name_as_per_adhaar"), F.col("adhaar_issued_date").alias("adhaar_issued_date"), F.col("name_as_per_gst").alias("name_as_per_gst"), F.col("gst_issued_date").alias("gst_issued_date"), F.col("driving_license_no").alias("driving_license_no"), F.col("name_as_per_dl").alias("name_as_per_dl"), F.col("driving_license_issued_date").alias("driving_license_issued_date"), F.col("driving_license_validity_to").alias("driving_license_validity_to"), F.col("voter_id").alias("voter_id"), F.col("namer_as_per_voter_id").alias("namer_as_per_voter_id"), F.col("passport_no").alias("passport_no"), F.col("name_as_per_passport").alias("name_as_per_passport"), F.col("passport_issued_date").alias("passport_issued_date"), F.col("passport_validity_to").alias("passport_validity_to"), F.col("ekyc_no").alias("ekyc_no"), F.col("abha_no").alias("abha_no"), F.col("abha_address").alias("abha_address"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("ckyc_id_shortcode").alias("ckyc_id_shortcode"), F.col("ckyc_address_shortcode").alias("ckyc_address_shortcode"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime")), _t, 'UPDATE_OR_INSERT', keys=['customer_id', 'cont_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_4
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row7 = write_json_field(df_mandatory_rejected2, 'root', root_tag='rootTag', remove_root=True, elements=[('PIVOTAL_ID', 'PIVOTAL_ID', True)], groups=[('source_field', 'source_field'), ('rejection_reason', 'rejection_reason'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_6
    _m = df_row7.alias('row7')
    df_out10 = _m.select(
    F.col("row7.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row7.source_field").alias('source_field'),
    F.col("row7.root").alias('rejected_record'),
    F.col("row7.rejection_reason").alias('rejection_reason'),
    F.lit('entity_kyc_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_8 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out10.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_3
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row6 = write_json_field(df_invalid_rejected2, 'root', root_tag='rootTag', remove_root=True, elements=[('PIVOTAL_ID', 'PIVOTAL_ID', True), ('AADHAR_NO', 'AADHAR_NO', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_5
    _m = df_row6.alias('row6')
    df_out11 = _m.filter(F.col("row6.rejection_reason").contains(F.lit('invalid'))).select(
    F.col("row6.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row6.source_field").alias('source_field'),
    F.col("row6.root").alias('rejected_record'),
    F.col("row6.rejection_reason").alias('rejection_reason'),
    F.lit('entity_kyc_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_9 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out11.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_5()  # COMPONENT_OK tJava_13 -> tDBInput_5
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_13 -> tSetGlobalVar_1

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row13 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_7
    _m = df_row13.alias('row13')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row13.moment").alias('moment'),
    F.col("row13.pid").alias('pid'),
    F.col("row13.root_pid").alias('root_pid'),
    F.col("row13.father_pid").alias('father_pid'),
    F.col("row13.project").alias('project'),
    F.col("row13.job").alias('job'),
    F.col("row13.context").alias('context'),
    F.col("row13.priority").alias('priority'),
    F.col("row13.type").alias('type'),
    F.col("row13.origin").alias('origin'),
    F.col("row13.message").alias('message'),
    F.col("row13.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row13.moment").alias('moment'),
    F.col("row13.job").alias('job_name'),
    F.col("row13.message").alias('message'),
    F.col("row13.root_pid").alias('root_pid')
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
    row13 = single_row(df_row13)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row13['message']
        job_name = row13['job']
        error_time = row13['moment']
        root_pid = row13['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row14 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row14.collect():  # Talend sends one mail per incoming row
        row14 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_14
        sj_tJava_14()
    if context.incrementalload:  # RunIf tJava_7 -> tJava_15
        sj_tJava_15()

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (log_db)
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
        context.rejected_count = (globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_4_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_6 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Data Load Notification - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_1_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_2_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (log_db)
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
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row16.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row16 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = (globalMap.get('tDBOutput_8_NB_LINE_INSERTED') + globalMap.get('tDBOutput_9_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_7 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Data Load Notification - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_5_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_7_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_4_NB_LINE_INSERTED')) > 0):  # RunIf tJava_14 -> tDBInput_6
        sj_tDBInput_6()

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_8_NB_LINE_INSERTED') + globalMap.get('tDBOutput_9_NB_LINE_INSERTED')) > 0):  # RunIf tJava_15 -> tDBInput_7
        sj_tDBInput_7()

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (postgre_stg_file_staging)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_17()  # SUBJOB_ERROR tDBConnection_4 -> tJava_17
        raise
    sj_tDBConnection_1()  # SUBJOB_OK tDBConnection_4 -> tDBConnection_1

def sj_tJava_17():
    """Talend subjob starting at tJava_17."""
    globalMap["__current_component"] = 'tJava_17'
    # --- tJava tJava_17
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_6()  # COMPONENT_OK tJava_17 -> tSendMail_6

def sj_tSendMail_6():
    """Talend subjob starting at tSendMail_6."""
    globalMap["__current_component"] = 'tSendMail_6'
    # --- tSendMail tSendMail_6
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (postgre_stg_file_staging)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_4 -> tDBClose_2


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
