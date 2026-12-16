# Databricks notebook source
# Translated from Talend job opex_upgrade 0.4 (opex_upgrade/process/opex_upgrade_0.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'opex_upgrade'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'targetdbserver': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'saltkey': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'incremental_end_datetime': 'String',
 'error_logs_table': 'String',
 'ods_data_load_status_table': 'String',
 'environment': 'String',
 'control_table': 'String',
 'load_from_date': 'String',
 'target_table_name': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'table_name': 'String',
 'source_system2': 'String',
 'source_system': 'String',
 'sourcedbserver': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'last_load_date': 'String',
 'config_file_path': 'String',
 'new2': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': '',
 'startdateload': '',
 'fromemail': None,
 'toemail': None,
 'targetdbserver': '172.23.119.186',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_finance',
 'targetdblogschema': 'log_db',
 'saltkey': '',
 'dbdatabase': '',
 'dbschema': '',
 'dbservicename': '',
 'incremental_end_datetime': '',
 'error_logs_table': 'error_logs',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'environment': '',
 'control_table': 'control_prod',
 'load_from_date': '2025-04-01 00:00:00',
 'target_table_name': '',
 'source_table_name': '',
 'sourcedbdatabase': 'postgres',
 'table_name': '',
 'source_system2': '',
 'source_system': 'BEACON',
 'sourcedbserver': '172.23.119.185',
 'sourcedbmainschema': 'beacon',
 'sourcedbmainschema2': '',
 'endtime': None,
 'last_load_date': '',
 'config_file_path': '"/home/nivanewbi/opex_upgrade.csv"   ',
 'new2': ''}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.secretkey = get_secret(dbutils, 'secretkey', env)  # enable if a non-Delta source needs it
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
    context.source_table_name = 'GL_JE_LINES'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    context.target_table_name = 'opex_upgrade'
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_4()  # SUBJOB_OK tJava_1 -> tJava_4

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_stg)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_3()  # COMPONENT_OK tDBConnection_2 -> tDBConnection_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_4 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBRow_1()  # COMPONENT_OK tJava_6 -> tDBRow_1
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_6
        sj_tJava_6()
    if context.incrementalload:  # RunIf tJava_7 -> tJava_9
        sj_tJava_9()
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (GL_JE_LINES)
    df_row1 = by_position(read_sql(f"""
SELECT
  c.`JE_SOURCE_NAME` AS source_system,
  d.`JE_CATEGORY_NAME` AS gl_category,
  e.`NAME` AS jv_desc,
  b.`NAME` AS jv_type,
  b.`CREATION_DATE`,
  b.`DEFAULT_EFFECTIVE_DATE` AS invoice_date,
  b.`POSTED_DATE` AS invoice_posted_date,
  b.`PERIOD_NAME` AS transaction_monthyear,
  a.`JE_LINE_NUM` AS line_number,
  a.`JE_HEADER_ID` AS header_num,
  a.`ACCOUNTED_DR` AS debit,
  a.`ACCOUNTED_CR` AS credit,
  COALESCE(a.`ACCOUNTED_DR`, 0) - COALESCE(a.`ACCOUNTED_CR`, 0) AS net_amount,
  h.`VENDOR_NAME` AS vendor_name,
  h.`SEGMENT1` AS vendor_code,
  a.`DESCRIPTION` AS transaction_ref_desc,
  f.`SEGMENT1` AS company,
  f.`SEGMENT2` AS lob,
  f.`SEGMENT3` AS department,
  f.`SEGMENT4` AS channel_name,
  f.`SEGMENT5` AS branch,
  f.`SEGMENT6` AS product_Code,
  f.`SEGMENT7` AS gl_account,
  f.`SEGMENT8` AS sub_ledger_account,
  f.`SEGMENT9` AS expense_type,
  f.`SEGMENT10` AS future_value1,
  f.`SEGMENT11` AS future_value2,
  CONCAT(COALESCE(f.`SEGMENT7`, ''), COALESCE(f.`SEGMENT8`, '')) AS gl_code,
  a.create_date_src,
  a.etl_load_date,
  'BEACON' AS source_application,
  CURRENT_DATE AS creation_date_and_time,
  CURRENT_DATE AS last_updated_date_and_time,
  a.`IGNORE_RATE_FLAG`,
  a.`STATUS` AS status
FROM `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.staging_gl_lines AS a
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_HEADERS AS b
  ON a.`JE_HEADER_ID` = b.`JE_HEADER_ID`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_SOURCES_TL AS c
  ON b.`JE_SOURCE` = c.`JE_SOURCE_NAME`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_CATEGORIES_TL AS d
  ON b.`JE_CATEGORY` = d.`JE_CATEGORY_NAME`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_BATCHES AS e
  ON b.`JE_BATCH_ID` = e.`JE_BATCH_ID`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_CODE_COMBINATIONS AS f
  ON a.`CODE_COMBINATION_ID` = f.`CODE_COMBINATION_ID`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.ap_invoices_all AS g
  ON a.`SUBLEDGER_DOC_SEQUENCE_VALUE` = g.`DOC_SEQUENCE_VALUE`
  AND g.`DOC_SEQUENCE_VALUE` IS NOT NULL
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.ap_suppliers AS h
  ON g.`VENDOR_ID` = h.`VENDOR_ID`
"""), ['source_system', 'gl_category', 'jv_desc', 'jv_type', 'creation_date', 'invoice_date', 'invoice_posted_date', 'transaction_monthyear', 'line_number', 'header_num', 'debit', 'credit', 'net_amount', 'vendor_name', 'vendor_code', 'transaction_ref_desc', 'company', 'lob', 'department', 'channel_name', 'branch', 'product_Code', 'gl_account', 'sub_ledger_account', 'expense_type', 'future_value1', 'future_value2', 'gl_code', 'create_date_src', 'etl_load_date', 'source_application', 'creation_date_and_time', 'last_updated_date_and_time', 'ignore_rate_flag', 'status'])
    df_row1 = talend_schema(df_row1, [('source_system', 'String'), ('gl_category', 'String'), ('jv_desc', 'String'), ('jv_type', 'String'), ('creation_date', 'Date'), ('invoice_date', 'Date'), ('invoice_posted_date', 'Date'), ('transaction_monthyear', 'String'), ('line_number', 'String'), ('header_num', 'String'), ('debit', 'Double'), ('credit', 'Double'), ('net_amount', 'Double'), ('vendor_name', 'String'), ('vendor_code', 'String'), ('transaction_ref_desc', 'String'), ('company', 'String'), ('lob', 'String'), ('department', 'String'), ('channel_name', 'String'), ('branch', 'String'), ('product_Code', 'String'), ('gl_account', 'String'), ('sub_ledger_account', 'String'), ('expense_type', 'String'), ('future_value1', 'String'), ('future_value2', 'String'), ('gl_code', 'String'), ('create_date_src', 'Date'), ('etl_load_date', 'Date'), ('source_application', 'String'), ('creation_date_and_time', 'Date'), ('last_updated_date_and_time', 'Date'), ('ignore_rate_flag', 'String'), ('status', 'String')])
    df_row1 = java_trim(df_row1, ['source_system', 'gl_category', 'jv_desc', 'jv_type', 'transaction_monthyear', 'line_number', 'header_num', 'vendor_name', 'vendor_code', 'transaction_ref_desc', 'company', 'lob', 'department', 'channel_name', 'branch', 'product_Code', 'gl_account', 'sub_ledger_account', 'expense_type', 'future_value1', 'future_value2', 'gl_code', 'source_application', 'ignore_rate_flag', 'status'])  # Talend trims these on read
    # --- tPostgresqlOutput tDBOutput_2 (opex_upgrade)
    _t = f"nivabupa_{env}_finance_catalog.nivabupa_finance_curated.{context.target_table_name}"
    _res = write_delta(df_row1.select(F.col("source_system").alias("source_system"), F.col("gl_category").alias("gl_category"), F.col("jv_desc").alias("jv_desc"), F.col("jv_type").alias("jv_type"), F.col("creation_date").alias("creation_date"), F.col("invoice_date").alias("invoice_date"), F.col("invoice_posted_date").alias("invoice_posted_date"), F.col("transaction_monthyear").alias("transaction_monthyear"), F.col("line_number").alias("line_number"), F.col("header_num").alias("header_num"), F.col("debit").alias("debit"), F.col("credit").alias("credit"), F.col("net_amount").alias("net_amount"), F.col("vendor_name").alias("vendor_name"), F.col("vendor_code").alias("vendor_code"), F.col("transaction_ref_desc").alias("transaction_ref_desc"), F.col("company").alias("company"), F.col("lob").alias("lob"), F.col("department").alias("department"), F.col("channel_name").alias("channel_name"), F.col("branch").alias("branch"), F.col("product_Code").alias("product_code"), F.col("gl_account").alias("gl_account"), F.col("sub_ledger_account").alias("sub_ledger_account"), F.col("expense_type").alias("expense_type"), F.col("future_value1").alias("future_value1"), F.col("future_value2").alias("future_value2"), F.col("gl_code").alias("gl_code"), F.col("create_date_src").alias("create_date_src"), F.col("etl_load_date").alias("etl_load_date"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("ignore_rate_flag").alias("ignore_rate_flag"), F.col("status").alias("status")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_ods)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # COMPONENT_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (temp_table)
    # 5 statements, run in order
    run_sql(f"""
DROP TABLE `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.staging_gl_lines
""")
    run_sql(f"""
CREATE TABLE `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.staging_gl_lines
USING DELTA AS
SELECT
  a.`JE_HEADER_ID`,
  a.`SUBLEDGER_DOC_SEQUENCE_VALUE`,
  a.`CODE_COMBINATION_ID`,
  a.`JE_LINE_NUM`,
  a.`ACCOUNTED_DR`,
  a.`ACCOUNTED_CR`,
  a.`DESCRIPTION`,
  a.`CREATION_DATE` AS create_date_src,
  a.etl_load_date,
  a.`IGNORE_RATE_FLAG`,
  a.`STATUS`
FROM `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_LINES AS a
WHERE
  `CREATION_DATE` >= '2025-07-01'
  AND `CREATION_DATE` <= '2025-09-09'
  AND a.`IGNORE_RATE_FLAG` IS NULL
""")
    # CREATE INDEX ON ...: Postgres performance only, nothing to do on Delta
    # CREATE INDEX ON ...: Postgres performance only, nothing to do on Delta
    # ANALYZE beacon.staging_gl_lines ...: Postgres performance only, nothing to do on Delta
    sj_tDBInput_2()  # COMPONENT_OK tDBRow_1 -> tDBInput_2

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBRow_2()  # COMPONENT_OK tJava_9 -> tDBRow_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_2

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2 (temp_table)
    # 5 statements, run in order
    run_sql(f"""
DROP TABLE `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.staging_gl_lines
""")
    run_sql(f"""
CREATE TABLE `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.staging_gl_lines
USING DELTA AS
SELECT
  a.`JE_HEADER_ID`,
  a.`SUBLEDGER_DOC_SEQUENCE_VALUE`,
  a.`CODE_COMBINATION_ID`,
  a.`JE_LINE_NUM`,
  a.`ACCOUNTED_DR`,
  a.`ACCOUNTED_CR`,
  a.`DESCRIPTION`,
  a.`CREATION_DATE` AS create_date_src,
  a.etl_load_date,
  a.`IGNORE_RATE_FLAG`,
  a.`STATUS`
FROM `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_LINES AS a
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_HEADERS AS b
  ON a.`JE_HEADER_ID` = b.`JE_HEADER_ID`
WHERE
  a.`IGNORE_RATE_FLAG` IS NULL
  AND (
    CAST(a.`CREATION_DATE` AS DATE) BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR CAST(a.`etl_load_date` AS DATE) BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR CAST(b.`etl_load_date` AS DATE) BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  ) /* (a.\"CREATION_DATE\" :: date between '2025-11-24 00:00:00' and '{context.incremental_end_datetime}'
           OR a.\"etl_load_date\" :: date between '2025-11-24 00:00:00' and '{context.incremental_end_datetime}'
OR b.\"etl_load_date\" :: date between '2025-11-24 00:00:00' and '{context.incremental_end_datetime}') 
*/
""")
    # CREATE INDEX ON ...: Postgres performance only, nothing to do on Delta
    # CREATE INDEX ON ...: Postgres performance only, nothing to do on Delta
    # ANALYZE beacon.staging_gl_lines ...: Postgres performance only, nothing to do on Delta
    sj_tDBInput_3()  # COMPONENT_OK tDBRow_2 -> tDBInput_3

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_3_NB_LINE_UPDATED')

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (GL_JE_LINES)
    df_row2 = by_position(read_sql(f"""
SELECT
  c.`JE_SOURCE_NAME` AS source_system,
  d.`JE_CATEGORY_NAME` AS gl_category,
  e.`NAME` AS jv_desc,
  b.`NAME` AS jv_type,
  b.`CREATION_DATE`,
  b.`DEFAULT_EFFECTIVE_DATE` AS invoice_date,
  b.`POSTED_DATE` AS invoice_posted_date,
  b.`PERIOD_NAME` AS transaction_monthyear,
  a.`JE_LINE_NUM` AS line_number,
  a.`JE_HEADER_ID` AS header_num,
  a.`ACCOUNTED_DR` AS debit,
  a.`ACCOUNTED_CR` AS credit,
  COALESCE(a.`ACCOUNTED_DR`, 0) - COALESCE(a.`ACCOUNTED_CR`, 0) AS net_amount,
  h.`VENDOR_NAME` AS vendor_name,
  h.`SEGMENT1` AS vendor_code,
  a.`DESCRIPTION` AS transaction_ref_desc,
  f.`SEGMENT1` AS company,
  f.`SEGMENT2` AS lob,
  f.`SEGMENT3` AS department,
  f.`SEGMENT4` AS channel_name,
  f.`SEGMENT5` AS branch,
  f.`SEGMENT6` AS product_Code,
  f.`SEGMENT7` AS gl_account,
  f.`SEGMENT8` AS sub_ledger_account,
  f.`SEGMENT9` AS expense_type,
  f.`SEGMENT10` AS future_value1,
  f.`SEGMENT11` AS future_value2,
  CONCAT(COALESCE(f.`SEGMENT7`, ''), COALESCE(f.`SEGMENT8`, '')) AS gl_code,
  a.create_date_src,
  a.etl_load_date,
  'BEACON' AS source_application,
  CURRENT_DATE AS creation_date_and_time,
  CURRENT_DATE AS last_updated_date_and_time,
  a.`IGNORE_RATE_FLAG`,
  a.`STATUS` AS status
FROM `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.staging_gl_lines AS a
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_HEADERS AS b
  ON a.`JE_HEADER_ID` = b.`JE_HEADER_ID`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_SOURCES_TL AS c
  ON b.`JE_SOURCE` = c.`JE_SOURCE_NAME`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_CATEGORIES_TL AS d
  ON b.`JE_CATEGORY` = d.`JE_CATEGORY_NAME`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_JE_BATCHES AS e
  ON b.`JE_BATCH_ID` = e.`JE_BATCH_ID`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.GL_CODE_COMBINATIONS AS f
  ON a.`CODE_COMBINATION_ID` = f.`CODE_COMBINATION_ID`
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.ap_invoices_all AS g
  ON a.`SUBLEDGER_DOC_SEQUENCE_VALUE` = g.`DOC_SEQUENCE_VALUE`
  AND g.`DOC_SEQUENCE_VALUE` IS NOT NULL
LEFT JOIN `nivabupa_{env}_beacon_catalog`.nivabupa_beacon_raw.ap_suppliers AS h
  ON g.`VENDOR_ID` = h.`VENDOR_ID`
"""), ['source_system', 'gl_category', 'jv_desc', 'jv_type', 'creation_date', 'invoice_date', 'invoice_posted_date', 'transaction_monthyear', 'line_number', 'header_num', 'debit', 'credit', 'net_amount', 'vendor_name', 'vendor_code', 'transaction_ref_desc', 'company', 'lob', 'department', 'channel_name', 'branch', 'product_Code', 'gl_account', 'sub_ledger_account', 'expense_type', 'future_value1', 'future_value2', 'gl_code', 'create_date_src', 'etl_load_date', 'source_application', 'creation_date_and_time', 'last_updated_date_and_time', 'ignore_rate_flag', 'status'])
    df_row2 = talend_schema(df_row2, [('source_system', 'String'), ('gl_category', 'String'), ('jv_desc', 'String'), ('jv_type', 'String'), ('creation_date', 'Date'), ('invoice_date', 'Date'), ('invoice_posted_date', 'Date'), ('transaction_monthyear', 'String'), ('line_number', 'String'), ('header_num', 'String'), ('debit', 'Double'), ('credit', 'Double'), ('net_amount', 'Double'), ('vendor_name', 'String'), ('vendor_code', 'String'), ('transaction_ref_desc', 'String'), ('company', 'String'), ('lob', 'String'), ('department', 'String'), ('channel_name', 'String'), ('branch', 'String'), ('product_Code', 'String'), ('gl_account', 'String'), ('sub_ledger_account', 'String'), ('expense_type', 'String'), ('future_value1', 'String'), ('future_value2', 'String'), ('gl_code', 'String'), ('create_date_src', 'Date'), ('etl_load_date', 'Date'), ('source_application', 'String'), ('creation_date_and_time', 'Date'), ('last_updated_date_and_time', 'Date'), ('ignore_rate_flag', 'String'), ('status', 'String')])
    df_row2 = java_trim(df_row2, ['source_system', 'gl_category', 'jv_desc', 'jv_type', 'transaction_monthyear', 'line_number', 'header_num', 'vendor_name', 'vendor_code', 'transaction_ref_desc', 'company', 'lob', 'department', 'channel_name', 'branch', 'product_Code', 'gl_account', 'sub_ledger_account', 'expense_type', 'future_value1', 'future_value2', 'gl_code', 'source_application', 'ignore_rate_flag', 'status'])  # Talend trims these on read
    # --- tPostgresqlOutput tDBOutput_3 (opex_upgrade)
    _t = f"nivabupa_{env}_finance_catalog.nivabupa_finance_curated.{context.target_table_name}"
    _res = write_delta(df_row2.select(F.col("source_system").alias("source_system"), F.col("gl_category").alias("gl_category"), F.col("jv_desc").alias("jv_desc"), F.col("jv_type").alias("jv_type"), F.col("creation_date").alias("creation_date"), F.col("invoice_date").alias("invoice_date"), F.col("invoice_posted_date").alias("invoice_posted_date"), F.col("transaction_monthyear").alias("transaction_monthyear"), F.col("line_number").alias("line_number"), F.col("header_num").alias("header_num"), F.col("debit").alias("debit"), F.col("credit").alias("credit"), F.col("net_amount").alias("net_amount"), F.col("vendor_name").alias("vendor_name"), F.col("vendor_code").alias("vendor_code"), F.col("transaction_ref_desc").alias("transaction_ref_desc"), F.col("company").alias("company"), F.col("lob").alias("lob"), F.col("department").alias("department"), F.col("channel_name").alias("channel_name"), F.col("branch").alias("branch"), F.col("product_Code").alias("product_code"), F.col("gl_account").alias("gl_account"), F.col("sub_ledger_account").alias("sub_ledger_account"), F.col("expense_type").alias("expense_type"), F.col("future_value1").alias("future_value1"), F.col("future_value2").alias("future_value2"), F.col("gl_code").alias("gl_code"), F.col("create_date_src").alias("create_date_src"), F.col("etl_load_date").alias("etl_load_date"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("ignore_rate_flag").alias("ignore_rate_flag"), F.col("status").alias("status")), _t, 'UPDATE_OR_INSERT', keys=['line_number', 'header_num'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_8 -> tDBInput_4
    sj_tDBClose_4()  # SUBJOB_OK tJava_8 -> tDBClose_4

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (opex_upgrade)
    # schema cur_finance resolved at translation time from context.targetdbmainschema
    df_row18 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`create_date_src`), '2025-04-01 00:00:00') AS last_load_date
FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.`{context.target_table_name}`
"""), ['last_load_date'])
    df_row18 = talend_schema(df_row18, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row18.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row18 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '2025-04-01 00:00:00'
        print(jstr(jconcat('last_load_date: ', context.last_load_date)))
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
    df_row19 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row19.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row20 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row20.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row16 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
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

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_4()  # SUBJOB_OK tDBClose_4 -> tDBConnection_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # SUBJOB_OK tDBConnection_4 -> tJava_10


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
