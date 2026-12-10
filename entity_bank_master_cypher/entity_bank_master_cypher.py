# Databricks notebook source
# Translated from Talend job entity_bank_master_cypher 0.1 (entity_bank_master_cypher/process/entity_bank_master_cypher_0.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'entity_bank_master_cypher'
CONTEXT_TYPES = {'context_file_path': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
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
 'sourcedbmainschema3': 'String',
 'last_load_date2': 'String',
 'source_system3': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'incremental_day_count': 'Integer',
 'incremental_end_datetime': 'String',
 'rejected_records_table': 'String',
 'error_logs_table': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'config_file_path': 'String',
 'environment': 'String'}
CONTEXT_DEFAULTS = {'context_file_path': None,
 'dayscount': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'last_load_date': None,
 'load_from_date': '01-01-1900 00:00',
 'source_system': None,
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'entity_bank_master_login_cypher',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'sourcedbmainschema3': 'CYPHER',
 'last_load_date2': None,
 'source_system3': 'CYPHER',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'incremental_day_count': '1',
 'incremental_end_datetime': None,
 'rejected_records_table': 'rejected_records',
 'error_logs_table': 'error_logs',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'config_file_path': '"/home/nivanewbi/context_entity_bank_master_cypher_test.csv"',
 'environment': 'prod'}  # non-secret values from the Talend context file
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
    context.source_table_name = 'cypher_merged_tbl'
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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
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

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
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
    sj_tJava_6()  # COMPONENT_OK tDBOutput_1 -> tJava_6

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_6 -> tDBInput_2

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
    # --- tJavaRow tJavaRow_2 (max_rejection_id)
    _rows_out = []
    for _r in df_row12.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row12 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_8
        sj_tJava_8()
    if context.incrementalload:  # RunIf tJava_7 -> tJava_12
        sj_tJava_12()
    sj_tJava_9()  # SUBJOB_OK tJava_7 -> tJava_9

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
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (cypher_merged_tbl)
    # schema CYPHER resolved at translation time from context.sourcedbmainschema3
    df_row1 = by_position(read_sql(f"""
SELECT
  bank_account_number,
  bankaccountholdername,
  ifsc,
  bank_name,
  replicationdatetime,
  pivotal_appid,
  loan_account_number,
  lg_name,
  create_datetime_src,
  upd_datetime_src,
  account_type,
  application_number,
  coinumber,
  CONCAT(
    'CYPHER ',
    COALESCE(
      CASE
        WHEN partner_name IS NULL OR LENGTH(partner_name) < 1
        THEN 'NA'
        ELSE partner_name
      END,
      ''
    ),
    ' ',
    COALESCE(
      CASE
        WHEN schema_code IS NULL OR LENGTH(schema_code) < 1
        THEN 'NA'
        ELSE schema_code
      END,
      ''
    )
  ) AS source_application
FROM (
  SELECT
    bank_account_number,
    bankaccountholdername,
    ifsc,
    bank_name,
    replicationdatetime,
    pivotal_appid,
    loan_account_number,
    lg_name,
    create_datetime_src,
    upd_datetime_src,
    account_type,
    application_number,
    coinumber,
    partner_name,
    schema_code,
    ROW_NUMBER() OVER (
      PARTITION BY application_number, coinumber
      ORDER BY create_datetime_src DESC NULLS FIRST
    ) AS row_num
  FROM `nivabupa_{env}_cypher_catalog`.nivabupa_cypher_raw.cypher_merged_tbl
  WHERE
    coinumber <> ''
    AND application_number NOT LIKE 'API%'
    AND TRIM(application_number) <> ''
) AS subquery
WHERE
  row_num = 1
"""), ['bank_account_number', 'bankaccountholdername', 'ifsc', 'bank_name', 'replicationdatetime', 'pivotal_appid', 'loan_account_number', 'lg_name', 'create_datetime_src', 'upd_datetime_src', 'account_type', 'application_number', 'coinumber', 'source_application'])
    df_row1 = talend_schema(df_row1, [('bank_account_number', 'String'), ('bankaccountholdername', 'String'), ('ifsc', 'String'), ('bank_name', 'String'), ('replicationdatetime', 'Date'), ('pivotal_appid', 'String'), ('loan_account_number', 'String'), ('lg_name', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('account_type', 'String'), ('application_number', 'String'), ('coinumber', 'String'), ('source_application', 'String')])
    globalMap["tDBInput_3_NB_LINE"] = df_row1.count()
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _m = _m.withColumn("__var_application_number_flg", F.when(ISNULL(F.col("row1.application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_coinumber_flg", F.when(ISNULL(F.col("row1.coinumber")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_number_msg", F.when((F.col("__var_application_number_flg") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_coinumber_msg", F.when((F.col("__var_coinumber_flg") == F.lit(False)), F.lit('coinumber')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((F.col("__var_application_number_flg") == F.lit(True)) & (F.col("__var_coinumber_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_application_number_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_coinumber_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_coinumber_msg"), F.lit(' is null')))))
    _m = _m.withColumn("__var_source_field", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_application_number_msg"), F.lit(' ; '))), F.when((F.col("__var_coinumber_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_coinumber_msg"))))
    _m = _m.withColumn("__var_rejection_id", _stub("E794f664806"))
    df_out1 = _m.filter(F.col("__var_identifier")).select(
    F.lit('NA').alias('membership_id'),
    F.col("row1.bank_account_number").alias('bank_account_number'),
    F.col("row1.bankaccountholdername").alias('bank_account_name'),
    F.col("row1.ifsc").alias('bank_ifsc_code'),
    F.col("row1.bank_name").alias('bank_name'),
    F.lit(None).alias('branch_name'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.lit('NA').alias('cont_no'),
    F.lit(None).alias('crt_date'),
    F.when(ISNULL(F.col("row1.pivotal_appid")), F.lit('NA')).otherwise(F.col("row1.pivotal_appid")).alias('application_id'),
    F.lit('NA').alias('application_form_id'),
    F.col("row1.loan_account_number").alias('loan_account_no'),
    F.when(ISNULL(F.col("row1.lg_name")), F.lit('NA')).otherwise(F.col("row1.lg_name")).alias('partner_fls_name'),
    UPCASE(F.col("row1.source_application")).alias('source_application'),
    F.lit('N').alias('deletion_status'),
    F.col("row1.create_datetime_src").alias('create_date'),
    F.col("row1.upd_datetime_src").alias('upd_date'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.account_type").alias('account_type'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.coinumber").alias('coinumber')
)
    df_mandatory_rejection = _m.filter((~F.col("__var_identifier"))).select(
    F.when(ISNULL(F.col("row1.application_number")), F.lit('')).otherwise(F.col("row1.application_number")).alias('application_number'),
    F.when(ISNULL(F.col("row1.coinumber")), F.lit('')).otherwise(F.col("row1.coinumber")).alias('coinumber'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tPostgresqlOutput tDBOutput_2 (entity_bank_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("membership_id").alias("membership_id"), F.col("bank_account_number").alias("bank_account_number"), F.col("bank_account_name").alias("bank_account_name"), F.col("bank_ifsc_code").alias("bank_ifsc_code"), F.col("bank_name").alias("bank_name"), F.col("branch_name").alias("branch_name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("cont_no").alias("cont_no"), F.col("crt_date").alias("crt_date"), F.col("application_id").alias("application_id"), F.col("application_form_id").alias("application_form_id"), F.col("loan_account_no").alias("loan_account_no"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("account_type").alias("account_type"), F.col("application_number").alias("application_number"), F.col("coinumber").alias("coinumber")), _t, 'INSERT', keys=['application_number', 'coinumber'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row2 = write_json_field(df_mandatory_rejection, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('pivotal_appid', 'pivotal_appid', False), ('coinumber', 'coinumber', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_2
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    F.col("row2.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row2.source_field").alias('source_field'),
    F.col("row2.root").alias('rejected_record'),
    F.col("row2.rejection_reason").alias('rejection_reason'),
    F.lit('entity_bank_master_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_5 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out2.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_2
    sj_tJava_13()  # SUBJOB_OK tJava_11 -> tJava_13

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system3, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (entity_bank_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row9 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`upd_date`), '1900-01-01 00:00:00') AS last_load_date2
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.target_table_name}`
WHERE
  `source_application` LIKE 'CYPHER%'
"""), ['last_load_date2'])
    df_row9 = talend_schema(df_row9, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row9 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (cypher_merged_tbl)
    # schema CYPHER resolved at translation time from context.sourcedbmainschema3
    df_row3 = by_position(read_sql(f"""
SELECT
  bank_account_number,
  bankaccountholdername,
  ifsc,
  bank_name,
  replicationdatetime,
  pivotal_appid,
  loan_account_number,
  lg_name,
  create_datetime_src,
  upd_datetime_src,
  account_type,
  application_number,
  coinumber,
  CONCAT(
    'CYPHER ',
    COALESCE(
      CASE
        WHEN partner_name IS NULL OR LENGTH(partner_name) < 1
        THEN 'NA'
        ELSE partner_name
      END,
      ''
    ),
    ' ',
    COALESCE(
      CASE
        WHEN schema_code IS NULL OR LENGTH(schema_code) < 1
        THEN 'NA'
        ELSE schema_code
      END,
      ''
    )
  ) AS source_application
FROM (
  SELECT
    bank_account_number,
    bankaccountholdername,
    ifsc,
    bank_name,
    replicationdatetime,
    pivotal_appid,
    loan_account_number,
    lg_name,
    create_datetime_src,
    upd_datetime_src,
    account_type,
    application_number,
    coinumber,
    partner_name,
    schema_code,
    ROW_NUMBER() OVER (
      PARTITION BY application_number, coinumber
      ORDER BY create_datetime_src DESC NULLS FIRST
    ) AS row_num
  FROM `nivabupa_{env}_cypher_catalog`.nivabupa_cypher_raw.cypher_merged_tbl
  WHERE
    coinumber <> ''
    AND application_number NOT LIKE 'API%'
    AND TRIM(application_number) <> ''
    AND (
      `upd_datetime_src` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR `replicationdatetime` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR `creation_date_and_time` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
) AS subquery
WHERE
  row_num = 1
"""), ['bank_account_number', 'bankaccountholdername', 'ifsc', 'bank_name', 'replicationdatetime', 'pivotal_appid', 'loan_account_number', 'lg_name', 'create_datetime_src', 'upd_datetime_src', 'account_type', 'application_number', 'coinumber', 'source_application'])
    df_row3 = talend_schema(df_row3, [('bank_account_number', 'String'), ('bankaccountholdername', 'String'), ('ifsc', 'String'), ('bank_name', 'String'), ('replicationdatetime', 'Date'), ('pivotal_appid', 'String'), ('loan_account_number', 'String'), ('lg_name', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('account_type', 'String'), ('application_number', 'String'), ('coinumber', 'String'), ('source_application', 'String')])
    globalMap["tDBInput_5_NB_LINE"] = df_row3.count()
    # --- tMap tMap_3
    _m = df_row3.alias('row3')
    _m = _m.withColumn("__var_application_number_flg", F.when(ISNULL(F.col("row3.application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_coinumber_flg", F.when(ISNULL(F.col("row3.coinumber")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_number_msg", F.when((F.col("__var_application_number_flg") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_coinumber_msg", F.when((F.col("__var_coinumber_flg") == F.lit(False)), F.lit('coinumber')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((F.col("__var_application_number_flg") == F.lit(True)) & (F.col("__var_coinumber_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_application_number_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_coinumber_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_coinumber_msg"), F.lit(' is null')))))
    _m = _m.withColumn("__var_source_field", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_application_number_msg"), F.lit(' ; '))), F.when((F.col("__var_coinumber_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_coinumber_msg"))))
    _m = _m.withColumn("__var_rejection_id", _stub("E794f664806"))
    df_copyOfout1 = _m.filter(F.col("__var_identifier")).select(
    F.lit('NA').alias('membership_id'),
    F.col("row3.bank_account_number").alias('bank_account_number'),
    F.col("row3.bankaccountholdername").alias('bank_account_name'),
    F.col("row3.ifsc").alias('bank_ifsc_code'),
    F.col("row3.bank_name").alias('bank_name'),
    F.lit(None).alias('branch_name'),
    F.col("row3.replicationdatetime").alias('replicationdatetime'),
    F.lit('NA').alias('cont_no'),
    F.lit(None).alias('crt_date'),
    F.when(ISNULL(F.col("row3.pivotal_appid")), F.lit('NA')).otherwise(F.col("row3.pivotal_appid")).alias('application_id'),
    F.lit('NA').alias('application_form_id'),
    F.col("row3.loan_account_number").alias('loan_account_no'),
    F.when(ISNULL(F.col("row3.lg_name")), F.lit('NA')).otherwise(F.col("row3.lg_name")).alias('partner_fls_name'),
    UPCASE(F.col("row3.source_application")).alias('source_application'),
    F.lit('N').alias('deletion_status'),
    F.col("row3.create_datetime_src").alias('create_date'),
    F.col("row3.upd_datetime_src").alias('upd_date'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row3.account_type").alias('account_type'),
    F.col("row3.application_number").alias('application_number'),
    F.col("row3.coinumber").alias('coinumber')
)
    df_copyOfmandatory_rejection = _m.filter((~F.col("__var_identifier"))).select(
    F.when(ISNULL(F.col("row3.application_number")), F.lit('')).otherwise(F.col("row3.application_number")).alias('application_number'),
    F.when(ISNULL(F.col("row3.coinumber")), F.lit('')).otherwise(F.col("row3.coinumber")).alias('coinumber'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tPostgresqlOutput tDBOutput_6 (entity_bank_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1.select(F.col("membership_id").alias("membership_id"), F.col("bank_account_number").alias("bank_account_number"), F.col("bank_account_name").alias("bank_account_name"), F.col("bank_ifsc_code").alias("bank_ifsc_code"), F.col("bank_name").alias("bank_name"), F.col("branch_name").alias("branch_name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("cont_no").alias("cont_no"), F.col("crt_date").alias("crt_date"), F.col("application_id").alias("application_id"), F.col("application_form_id").alias("application_form_id"), F.col("loan_account_no").alias("loan_account_no"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("account_type").alias("account_type"), F.col("application_number").alias("application_number"), F.col("coinumber").alias("coinumber")), _t, 'INSERT_OR_UPDATE', keys=['application_number', 'coinumber'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row4 = write_json_field(df_copyOfmandatory_rejection, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('pivotal_appid', 'pivotal_appid', False), ('coinumber', 'coinumber', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_4
    _m = df_row4.alias('row4')
    df_copyOfout2 = _m.select(
    F.col("row4.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row4.source_field").alias('source_field'),
    F.col("row4.root").alias('rejected_record'),
    F.col("row4.rejection_reason").alias('rejection_reason'),
    F.lit('entity_bank_master_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_7 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout2.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_5()  # COMPONENT_OK tJava_12 -> tDBInput_5
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_12 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_6_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_6_NB_LINE_UPDATED')

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row17 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_5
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
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    # --- tJavaRow tJavaRow_4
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
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Job Failed - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_13 -> tJava_14
        sj_tJava_14()
    if context.incrementalload:  # RunIf tJava_13 -> tJava_15
        sj_tJava_15()

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_5_NB_LINE_INSERTED') > 0):  # RunIf tJava_14 -> tDBInput_6
        sj_tDBInput_6()

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    if (globalMap.get('tDBOutput_7_NB_LINE_INSERTED') > 0):  # RunIf tJava_15 -> tDBInput_7
        sj_tDBInput_7()

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (log_db)
    df_row15 = by_position(read_sql(f"""
SELECT
  ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '') AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row15 = talend_schema(df_row15, [('rejection_reason', 'String')])
    globalMap["tDBInput_6_NB_LINE"] = df_row15.count()
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row15.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row15 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_5_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_6 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Data Load Notification - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_3_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_2_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (log_db)
    df_row14 = by_position(read_sql(f"""
SELECT
  ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '') AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row14 = talend_schema(df_row14, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row14.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row14 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_7 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat(jconcat(context.environment, ' '), 'Talend Data Load Notification - '), jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_5_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBInput_6_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)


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
