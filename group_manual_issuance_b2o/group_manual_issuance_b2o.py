# Databricks notebook source
# Translated from Talend job group_manual_issuance_b2o 0.1 (group_manual_issuance_b2o/process/group_manual_issuance_b2o_0.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'group_manual_issuance_b2o'
CONTEXT_TYPES = {'config_file_path': 'String',
 'targetdbserver': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'control_table': 'String',
 'targetdbmainschema': 'String',
 'starttime': 'Date',
 'toemail': 'String',
 'fromemail': 'String',
 'ods_data_load_status_table': 'String',
 'last_load_date': 'String',
 'target_table_name': 'String',
 'source_system': 'String',
 'incrementalload': 'Boolean',
 'incremental_end_datetime': 'String',
 'load_from_date': 'String'}
CONTEXT_DEFAULTS = {'config_file_path': '"/home/nivanewbi/context_group_manual_issuance_b2o_prod.csv"',
 'targetdbserver': '172.23.119.186',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'control_table': 'control_prod',
 'targetdbmainschema': 'cur_sales',
 'starttime': None,
 'toemail': None,
 'fromemail': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'last_load_date': '',
 'target_table_name': 'group_manual_issuance_b2o',
 'source_system': '',
 'incrementalload': None,
 'incremental_end_datetime': '',
 'load_from_date': ''}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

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
    # --- tPostgresqlClose tDBClose_1 (postgre_ods)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # COMPONENT_OK tDBClose_1 -> tDBClose_2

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
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    context.source_system = 'ods'
    sj_tDBConnection_2()  # COMPONENT_OK tJava_1 -> tDBConnection_2
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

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
    sj_tDie_1()  # COMPONENT_OK tSendMail_2 -> tDie_1

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('the end is near', 4)

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (log_db)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_2 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_2 -> tJava_5

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
SELECT
  MIN(ab.last_load_date) AS last_load_date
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
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss', input_row['last_load_date'])
            context.incrementalload = True
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_4()  # COMPONENT_OK tJavaRow_1 -> tJava_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.target_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_1

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_5 -> tJava_6
        sj_tJava_6()
    if context.incrementalload:  # RunIf tJava_5 -> tJava_10
        sj_tJava_10()
    sj_tJava_7()  # SUBJOB_OK tJava_5 -> tJava_7

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_4 (application_master_group)
    df_row2 = by_position(read_sql(f"""
SELECT
  coi_number
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master_infinity
UNION ALL
SELECT
  coi_number
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master_cypher
"""), ['coi_number'])
    df_row2 = talend_schema(df_row2, [('coi_number', 'String')])
    # --- tPostgresqlInput tDBInput_5 (policy_master)
    df_row3 = by_position(read_sql(f"""
SELECT
  channel_name,
  sub_channel_name,
  cont_no,
  cont_yymm
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  is_master_policy = 'Y'
"""), ['channel_name', 'sub_channel_name', 'cont_no', 'cont_yymm'])
    df_row3 = talend_schema(df_row3, [('channel_name', 'String'), ('sub_channel_name', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String')])
    # --- tPostgresqlInput tDBInput_6 (policy_member_premium)
    df_row1 = by_position(read_sql(f"""
SELECT
  CAST('Group Manual Issuance' AS STRING) AS product_type,
  pmp.create_date_src AS application_logged_date,
  pmp.policy_gwp AS net_premium,
  pm.business_type,
  pm.certificate_number,
  pm.master_policy_number AS policy_number,
  CAST(pmp.cont_no AS STRING) || LEFT(CAST(pmp.member_no AS STRING), 7) AS application_no,
  pm.policy_status AS application_status,
  pm.business_model,
  pmp.transaction_reporting_date,
  pmp.source_application,
  pmp.transaction_desc,
  COALESCE(pmp.transaction_status, 'F') AS transaction_status,
  COALESCE(pmp.deletion_status, 'no') AS deletion_status,
  pmp.cont_no,
  pmp.cont_yymm,
  pmp.last_upd_date,
  pmp.transaction_id,
  pmp.adj_code,
  pmp.membership_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium AS pmp
JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pm
  ON pm.policy_number = pmp.policy_no
  AND pm.is_master_policy = 'N'
  AND pm.business_model = 'B2O'
WHERE
  pmp.business_model = 'B2O'
  AND CAST(pmp.transaction_reporting_date AS DATE) >= (
    CURRENT_DATE - 65
  )
  AND pm.master_policy_number IS NOT NULL
"""), ['product_type', 'application_logged_date', 'net_premium', 'business_type', 'certificate_number', 'policy_number', 'application_no', 'application_status', 'business_model', 'transaction_reporting_date', 'source_application', 'transaction_desc', 'transaction_status', 'deletion_status', 'cont_no', 'cont_yymm', 'last_upd_date', 'transaction_id', 'adj_code', 'membership_id'])
    df_row1 = talend_schema(df_row1, [('product_type', 'String'), ('application_logged_date', 'Date'), ('net_premium', 'BigDecimal'), ('business_type', 'String'), ('certificate_number', 'String'), ('policy_number', 'String'), ('application_no', 'String'), ('application_status', 'String'), ('business_model', 'String'), ('transaction_reporting_date', 'Date'), ('source_application', 'String'), ('transaction_desc', 'String'), ('transaction_status', 'String'), ('deletion_status', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('last_upd_date', 'Date'), ('transaction_id', 'String'), ('adj_code', 'String'), ('membership_id', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row3.alias('row3')
    _lk = dedupe_lookup(_lk, ['cont_no', 'cont_yymm'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.cont_no")).eqNullSafe(F.col("row3.cont_no")) & (F.col("row1.cont_yymm")).eqNullSafe(F.col("row3.cont_yymm")), 'left')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['coi_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.certificate_number")).eqNullSafe(F.col("row2.coi_number")), 'left')
    df_out1 = _m.filter(F.col("row2.coi_number").isNull()).select(
    F.col("row3.channel_name").alias('channel_name'),
    F.col("row3.sub_channel_name").alias('sub_channel_name'),
    F.col("row1.product_type").alias('product_type'),
    F.col("row1.application_logged_date").alias('application_logged_date'),
    F.col("row1.net_premium").alias('net_premium'),
    F.col("row1.business_type").alias('business_type'),
    F.col("row1.certificate_number").alias('certificate_number'),
    F.col("row1.policy_number").alias('policy_number'),
    F.col("row1.application_no").alias('application_no'),
    F.col("row1.application_status").alias('application_status'),
    F.col("row1.business_model").alias('business_model'),
    F.col("row1.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("row1.source_application").alias('source_application'),
    F.col("row1.transaction_desc").alias('transaction_desc'),
    F.col("row1.transaction_status").alias('transaction_status'),
    F.col("row1.deletion_status").alias('deletion_status'),
    F.col("row1.last_upd_date").alias('last_upd_date'),
    F.col("row1.transaction_id").alias('transaction_id'),
    F.col("row1.adj_code").alias('adj_code'),
    F.col("row1.membership_id").alias('membership_id'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_2 (group_manual_issuance_b2o)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("product_type").alias("product_type"), F.col("application_logged_date").alias("application_logged_date"), F.col("net_premium").alias("net_premium"), F.col("business_type").alias("business_type"), F.col("certificate_number").alias("certificate_number"), F.col("policy_number").alias("policy_number"), F.col("application_no").alias("application_no"), F.col("application_status").alias("application_status"), F.col("business_model").alias("business_model"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("source_application").alias("source_application"), F.col("transaction_desc").alias("transaction_desc"), F.col("transaction_status").alias("transaction_status"), F.col("deletion_status").alias("deletion_status"), F.col("last_upd_date").alias("last_upd_date"), F.col("transaction_id").alias("transaction_id"), F.col("adj_code").alias("adj_code"), F.col("membership_id").alias("membership_id"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_6()  # COMPONENT_OK tJava_6 -> tDBInput_6
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_2
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_5_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_8 -> tDBInput_2
    sj_tJava_9()  # SUBJOB_OK tJava_8 -> tJava_9

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (max_date)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row16 = by_position(read_sql(f"""
SELECT
  MAX(last_upd_date) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}` /* from log_db.group_manual_issuance_b2o */
"""), ['last_load_date'])
    df_row16 = talend_schema(df_row16, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row16.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row16 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # only comments
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row22 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row22.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBRow_1()  # COMPONENT_OK tJava_10 -> tDBRow_1
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_10 -> tSetGlobalVar_2

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (policy_member_premium)
    df_row5 = by_position(read_sql(f"""
SELECT
  CAST('Group Manual Issuance' AS STRING) AS product_type,
  pmp.create_date_src AS application_logged_date,
  pmp.policy_gwp AS net_premium,
  pm.business_type,
  pm.certificate_number,
  pm.master_policy_number AS policy_number,
  CAST(pmp.cont_no AS STRING) || LEFT(CAST(pmp.member_no AS STRING), 7) AS application_no,
  pm.policy_status AS application_status,
  pm.business_model,
  pmp.transaction_reporting_date,
  pmp.source_application,
  pmp.transaction_desc,
  COALESCE(pmp.transaction_status, 'F') AS transaction_status,
  COALESCE(pmp.deletion_status, 'no') AS deletion_status,
  pmp.cont_no,
  pmp.cont_yymm,
  pmp.last_upd_date,
  pmp.transaction_id,
  pmp.adj_code,
  pmp.membership_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium AS pmp
JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pm
  ON pm.policy_number = pmp.policy_no
  AND pm.is_master_policy = 'N'
  AND pm.business_model = 'B2O'
WHERE
  pmp.business_model = 'B2O'
  AND /* AND pmp.transaction_reporting_date::date >= (CURRENT_DATE - 65) */ pm.master_policy_number IS NOT NULL
  AND (
    pmp.last_upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR pm.upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['product_type', 'application_logged_date', 'net_premium', 'business_type', 'certificate_number', 'policy_number', 'application_no', 'application_status', 'business_model', 'transaction_reporting_date', 'source_application', 'transaction_desc', 'transaction_status', 'deletion_status', 'cont_no', 'cont_yymm', 'last_upd_date', 'transaction_id', 'adj_code', 'membership_id'])
    df_row5 = talend_schema(df_row5, [('product_type', 'String'), ('application_logged_date', 'Date'), ('net_premium', 'BigDecimal'), ('business_type', 'String'), ('certificate_number', 'String'), ('policy_number', 'String'), ('application_no', 'String'), ('application_status', 'String'), ('business_model', 'String'), ('transaction_reporting_date', 'Date'), ('source_application', 'String'), ('transaction_desc', 'String'), ('transaction_status', 'String'), ('deletion_status', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('last_upd_date', 'Date'), ('transaction_id', 'String'), ('adj_code', 'String'), ('membership_id', 'String')])
    # --- tPostgresqlInput tDBInput_7 (group_manual_issuance_b2o_temp)
    df_row6 = by_position(read_sql(f"""
SELECT
  coi_number
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.group_manual_issuance_b2o_temp
"""), ['coi_number'])
    df_row6 = talend_schema(df_row6, [('coi_number', 'String')])
    # --- tPostgresqlInput tDBInput_8 (policy_master)
    df_row7 = by_position(read_sql(f"""
SELECT
  channel_name,
  sub_channel_name,
  cont_no,
  cont_yymm
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  is_master_policy = 'Y'
"""), ['channel_name', 'sub_channel_name', 'cont_no', 'cont_yymm'])
    df_row7 = talend_schema(df_row7, [('channel_name', 'String'), ('sub_channel_name', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String')])
    # --- tMap tMap_2
    _m = df_row5.alias('row5')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['cont_no', 'cont_yymm'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.cont_no")).eqNullSafe(F.col("row7.cont_no")) & (F.col("row5.cont_yymm")).eqNullSafe(F.col("row7.cont_yymm")), 'left')
    _lk = df_row6.alias('row6')
    _lk = dedupe_lookup(_lk, ['coi_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row5.certificate_number")).eqNullSafe(F.col("row6.coi_number")), 'left')
    df_copyOfout1 = _m.filter(F.col("row6.coi_number").isNull()).select(
    F.col("row7.channel_name").alias('channel_name'),
    F.col("row7.sub_channel_name").alias('sub_channel_name'),
    F.col("row5.product_type").alias('product_type'),
    F.col("row5.application_logged_date").alias('application_logged_date'),
    F.col("row5.net_premium").alias('net_premium'),
    F.col("row5.business_type").alias('business_type'),
    F.col("row5.certificate_number").alias('certificate_number'),
    F.col("row5.policy_number").alias('policy_number'),
    F.col("row5.application_no").alias('application_no'),
    F.col("row5.application_status").alias('application_status'),
    F.col("row5.business_model").alias('business_model'),
    F.col("row5.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("row5.source_application").alias('source_application'),
    F.col("row5.transaction_desc").alias('transaction_desc'),
    F.col("row5.transaction_status").alias('transaction_status'),
    F.col("row5.deletion_status").alias('deletion_status'),
    F.col("row5.last_upd_date").alias('last_upd_date'),
    F.col("row5.transaction_id").alias('transaction_id'),
    F.col("row5.adj_code").alias('adj_code'),
    F.col("row5.membership_id").alias('membership_id'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_5 (group_manual_issuance_b2o)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1.select(F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("product_type").alias("product_type"), F.col("application_logged_date").alias("application_logged_date"), F.col("net_premium").alias("net_premium"), F.col("business_type").alias("business_type"), F.col("certificate_number").alias("certificate_number"), F.col("policy_number").alias("policy_number"), F.col("application_no").alias("application_no"), F.col("application_status").alias("application_status"), F.col("business_model").alias("business_model"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("source_application").alias("source_application"), F.col("transaction_desc").alias("transaction_desc"), F.col("transaction_status").alias("transaction_status"), F.col("deletion_status").alias("deletion_status"), F.col("last_upd_date").alias("last_upd_date"), F.col("transaction_id").alias("transaction_id"), F.col("adj_code").alias("adj_code"), F.col("membership_id").alias("membership_id"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT_OR_UPDATE', keys=['transaction_id', 'adj_code', 'membership_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBInput_9()  # SUBJOB_OK tDBInput_3 -> tDBInput_9

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_5_NB_LINE_INSERTED')

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (application_master_group)
    # 2 statements, run in order
    run_sql(f"""
DROP TABLE `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.group_manual_issuance_b2o_temp
""")
    run_sql(f"""
CREATE TABLE `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.group_manual_issuance_b2o_temp
USING DELTA AS
(
  SELECT DISTINCT
    coi_number
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master_infinity
  UNION ALL
  SELECT DISTINCT
    coi_number
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master_cypher
)
""")
    sj_tDBInput_3()  # SUBJOB_OK tDBRow_1 -> tDBInput_3

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_10 (group_manual_issuance_b2o)
    df_row11 = by_position(read_sql(f"""
SELECT
  certificate_number,
  transaction_id,
  adj_code,
  membership_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.group_manual_issuance_b2o
WHERE
  deletion_status = 'no'
"""), ['certificate_number', 'transaction_id', 'adj_code', 'membership_id'])
    df_row11 = talend_schema(df_row11, [('certificate_number', 'String'), ('transaction_id', 'String'), ('adj_code', 'String'), ('membership_id', 'String')])
    # --- tPostgresqlInput tDBInput_9 (group_manual_issuance_b2o_temp)
    df_row8 = by_position(read_sql(f"""
SELECT
  coi_number
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.group_manual_issuance_b2o_temp
"""), ['coi_number'])
    df_row8 = talend_schema(df_row8, [('coi_number', 'String')])
    # --- tMap tMap_3
    _m = df_row8.alias('row8')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['certificate_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.coi_number")).eqNullSafe(F.col("row11.certificate_number")), 'inner')
    df_out2 = _m.filter(F.col("row11.certificate_number").isNotNull()).select(
    F.col("row11.transaction_id").alias('transaction_id'),
    F.col("row11.adj_code").alias('adj_code'),
    F.col("row11.membership_id").alias('membership_id'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_6 (group_manual_issuance_b2o)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("transaction_id").alias("transaction_id"), F.col("adj_code").alias("adj_code"), F.col("membership_id").alias("membership_id"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['transaction_id', 'adj_code', 'membership_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, ):
        try:
            _sj()
        except Exception as _exc:
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
