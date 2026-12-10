# Databricks notebook source
# Translated from Talend job member_benefit_premium_group_summary 0.4 (member_benefit_premium_group_summary/process/member_benefit_premium_group_summary_0.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'member_benefit_premium_group_summary'
CONTEXT_TYPES = {'config_file_path': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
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
 'load_from_date': 'String',
 'source_table_name': 'String',
 'error_logs_table': 'String'}
CONTEXT_DEFAULTS = {'config_file_path': '"/home/nivanewbi/context_member_benefit_premium_group_summary_prod.csv"',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'control_table': 'control_prod',
 'targetdbmainschema': 'cur_sales',
 'starttime': None,
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;;',
 'fromemail': 'talend-uat@nivabupa.com',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'last_load_date': None,
 'target_table_name': 'member_benefit_premium_group_summary',
 'source_system': None,
 'incrementalload': None,
 'incremental_end_datetime': None,
 'load_from_date': None,
 'source_table_name': None,
 'error_logs_table': 'error_logs'}  # non-secret values from the Talend context file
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
    context.source_table_name = 'member_benefit_premium_group'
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
  MAX(upd_date_bf_txn) AS last_load_date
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

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (member_benefit_premium_group)
    df_row1 = by_position(read_sql(f"""
SELECT
  transaction_id,
  policy_no,
  adj_code,
  membership_id,
  member_no,
  business_model,
  CAST(CAST(master_policy_number AS BIGINT) AS STRING),
  transaction_type,
  transaction_date,
  transaction_desc,
  COALESCE(product_code, 'NA') AS product_code,
  transaction_reporting_date,
  cont_no,
  cont_yymm,
  source_application,
  policy_nol,
  nop,
  nof,
  SUM(net_premium) AS net_premium,
  MIN(create_date_src) AS create_datetime_src,
  MIN(upd_date_bf_txn) AS upd_date_bf_txn,
  MIN(replicationdatetime) AS replicationdatetime,
  ROW_NUMBER() OVER (
    PARTITION BY transaction_id, cont_no, cont_yymm, adj_code, membership_id, member_no
    ORDER BY SUM(net_premium) DESC NULLS FIRST
  ) AS rownumnol
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.member_benefit_premium_group
WHERE
  CAST(create_date_src AS DATE) < CURRENT_DATE AND deletion_status <> 'Y'
/*    create_date_src :: date <= '2025-08-30' */
/*    and policy_no ='500002002024060001956' */
/*        and transaction_id = '1041886114' */
/*    and membership_id = '1000332275' */
GROUP BY
  transaction_id,
  policy_no,
  adj_code,
  membership_id,
  member_no,
  business_model,
  CAST(CAST(master_policy_number AS BIGINT) AS STRING),
  transaction_type,
  transaction_date,
  transaction_desc,
  COALESCE(product_code, 'NA'),
  transaction_reporting_date,
  cont_no,
  cont_yymm,
  source_application,
  policy_nol,
  nop,
  nof
"""), ['transaction_id', 'policy_no', 'adj_code', 'membership_id', 'member_no', 'business_model', 'master_policy_number', 'transaction_type', 'transaction_date', 'transaction_desc', 'product_code', 'transaction_reporting_date', 'cont_no', 'cont_yymm', 'source_application', 'policy_nol', 'nop', 'nof', 'net_premium', 'create_datetime_src', 'upd_date_bf_txn', 'replicationdatetime', 'rownumnol'])
    df_row1 = talend_schema(df_row1, [('transaction_id', 'String'), ('policy_no', 'String'), ('adj_code', 'String'), ('membership_id', 'String'), ('member_no', 'String'), ('business_model', 'String'), ('master_policy_number', 'String'), ('transaction_type', 'String'), ('transaction_date', 'Date'), ('transaction_desc', 'String'), ('product_code', 'String'), ('transaction_reporting_date', 'Date'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('source_application', 'String'), ('policy_nol', 'BigDecimal'), ('nop', 'BigDecimal'), ('nof', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('create_datetime_src', 'Date'), ('upd_date_bf_txn', 'Date'), ('replicationdatetime', 'Date'), ('rownumnol', 'Long')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _m = _m.withColumn("__var_v_policy_nol", F.when((F.col("row1.rownumnol") == F.lit(1)), F.col("row1.policy_nol")).otherwise(F.lit(Decimal(str('0')))))
    _m = _m.withColumn("__var_v_nop", F.when((F.col("row1.rownumnol") == F.lit(1)), F.col("row1.nop")).otherwise(F.lit(Decimal(str('0')))))
    _m = _m.withColumn("__var_v_nof", F.when((F.col("row1.rownumnol") == F.lit(1)), F.col("row1.nof")).otherwise(F.lit(Decimal(str('0')))))
    df_out1 = _m.select(
    F.col("row1.transaction_id").alias('transaction_id'),
    F.col("row1.policy_no").alias('policy_no'),
    F.col("row1.adj_code").alias('adj_code'),
    F.col("row1.membership_id").alias('membership_id'),
    F.col("row1.member_no").alias('member_no'),
    F.col("row1.business_model").alias('business_model'),
    F.col("row1.master_policy_number").alias('master_policy_number'),
    F.col("row1.transaction_type").alias('transaction_type'),
    F.col("row1.transaction_date").alias('transaction_date'),
    F.col("row1.transaction_desc").alias('transaction_desc'),
    F.col("row1.product_code").alias('product_code'),
    F.col("row1.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row1.cont_yymm").alias('cont_yymm'),
    F.col("row1.source_application").alias('source_application'),
    F.col("__var_v_policy_nol").alias('policy_nol'),
    F.col("__var_v_nop").alias('nop'),
    F.col("row1.net_premium").alias('net_premium'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_date_bf_txn").alias('upd_date_bf_txn'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.lit(Decimal(str('0'))).alias('gross_premium'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("__var_v_nof").alias('nof')
)
    # --- tPostgresqlOutput tDBOutput_2 (member_benefit_premium_group_summary)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("transaction_id").alias("transaction_id"), F.col("policy_no").alias("policy_no"), F.col("adj_code").alias("adj_code"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("business_model").alias("business_model"), F.col("master_policy_number").alias("master_policy_number"), F.col("transaction_type").alias("transaction_type"), F.col("transaction_date").alias("transaction_date"), F.col("transaction_desc").alias("transaction_desc"), F.col("product_code").alias("product_code"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("source_application").alias("source_application"), F.col("policy_nol").alias("policy_nol"), F.col("nop").alias("nop"), F.col("net_premium").alias("net_premium"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_date_bf_txn").alias("upd_date_bf_txn"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("gross_premium").alias("gross_premium"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("nof").alias("nof")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_6 -> tDBInput_3
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (member_benefit_premium_group)
    df_row2 = by_position(read_sql(f"""
SELECT
  transaction_id,
  policy_no,
  adj_code,
  membership_id,
  member_no,
  business_model,
  CAST(CAST(master_policy_number AS BIGINT) AS STRING),
  transaction_type,
  transaction_date,
  transaction_desc,
  COALESCE(product_code, 'NA') AS product_code,
  transaction_reporting_date,
  cont_no,
  cont_yymm,
  source_application,
  policy_nol,
  nop,
  nof,
  SUM(net_premium) AS net_premium,
  MIN(create_date_src) AS create_datetime_src,
  MIN(upd_date_bf_txn) AS upd_date_bf_txn,
  MIN(replicationdatetime) AS replicationdatetime,
  ROW_NUMBER() OVER (
    PARTITION BY transaction_id, cont_no, cont_yymm, adj_code, membership_id, member_no
    ORDER BY SUM(net_premium) DESC NULLS FIRST
  ) AS rownumnol
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.member_benefit_premium_group
/* where transaction_date>='2025-10-01 00:00:00' */
WHERE
  (
    upd_date_bf_txn BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
  AND deletion_status <> 'Y'
GROUP BY
  transaction_id,
  policy_no,
  adj_code,
  membership_id,
  member_no,
  business_model,
  CAST(CAST(master_policy_number AS BIGINT) AS STRING),
  transaction_type,
  transaction_date,
  transaction_desc,
  COALESCE(product_code, 'NA'),
  transaction_reporting_date,
  cont_no,
  cont_yymm,
  source_application,
  policy_nol,
  nop,
  nof
"""), ['transaction_id', 'policy_no', 'adj_code', 'membership_id', 'member_no', 'business_model', 'master_policy_number', 'transaction_type', 'transaction_date', 'transaction_desc', 'product_code', 'transaction_reporting_date', 'cont_no', 'cont_yymm', 'source_application', 'policy_nol', 'nop', 'nof', 'net_premium', 'create_datetime_src', 'upd_date_bf_txn', 'replicationdatetime', 'rownumnol'])
    df_row2 = talend_schema(df_row2, [('transaction_id', 'String'), ('policy_no', 'String'), ('adj_code', 'String'), ('membership_id', 'String'), ('member_no', 'String'), ('business_model', 'String'), ('master_policy_number', 'String'), ('transaction_type', 'String'), ('transaction_date', 'Date'), ('transaction_desc', 'String'), ('product_code', 'String'), ('transaction_reporting_date', 'Date'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('source_application', 'String'), ('policy_nol', 'BigDecimal'), ('nop', 'BigDecimal'), ('nof', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('create_datetime_src', 'Date'), ('upd_date_bf_txn', 'Date'), ('replicationdatetime', 'Date'), ('rownumnol', 'Long')])
    # --- tMap tMap_2
    _m = df_row2.alias('row2')
    _m = _m.withColumn("__var_v_policy_nol", F.when((F.col("row2.rownumnol") == F.lit(1)), F.col("row2.policy_nol")).otherwise(F.lit(Decimal(str('0')))))
    _m = _m.withColumn("__var_v_nop", F.when((F.col("row2.rownumnol") == F.lit(1)), F.col("row2.nop")).otherwise(F.lit(Decimal(str('0')))))
    _m = _m.withColumn("__var_v_nof", F.when((F.col("row2.rownumnol") == F.lit(1)), F.col("row2.nof")).otherwise(F.lit(Decimal(str('0')))))
    df_out4 = _m.select(
    F.col("row2.transaction_id").alias('transaction_id'),
    F.col("row2.policy_no").alias('policy_no'),
    F.col("row2.adj_code").alias('adj_code'),
    F.col("row2.membership_id").alias('membership_id'),
    F.col("row2.member_no").alias('member_no'),
    F.col("row2.business_model").alias('business_model'),
    F.col("row2.master_policy_number").alias('master_policy_number'),
    F.col("row2.transaction_type").alias('transaction_type'),
    F.col("row2.transaction_date").alias('transaction_date'),
    F.col("row2.transaction_desc").alias('transaction_desc'),
    F.col("row2.product_code").alias('product_code'),
    F.col("row2.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("row2.cont_no").alias('cont_no'),
    F.col("row2.cont_yymm").alias('cont_yymm'),
    F.col("row2.source_application").alias('source_application'),
    F.when(F.col("__var_v_policy_nol").isNotNull(), F.col("__var_v_policy_nol").cast("int")).otherwise(F.lit(None)).alias('policy_nol'),
    F.when(F.col("__var_v_nop").isNotNull(), F.col("__var_v_nop").cast("int")).otherwise(F.lit(None)).alias('nop'),
    F.col("row2.net_premium").alias('net_premium'),
    F.col("row2.create_datetime_src").alias('create_datetime_src'),
    F.col("row2.upd_date_bf_txn").alias('upd_date_bf_txn'),
    F.col("row2.replicationdatetime").alias('replicationdatetime'),
    F.lit(Decimal(str('0'))).alias('gross_premium'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("__var_v_nof").alias('nof')
)
    # --- tPostgresqlOutput tDBOutput_5 (member_benefit_premium_group_summary)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out4.select(F.col("transaction_id").alias("transaction_id"), F.col("policy_no").alias("policy_no"), F.col("adj_code").alias("adj_code"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("business_model").alias("business_model"), F.col("master_policy_number").alias("master_policy_number"), F.col("transaction_type").alias("transaction_type"), F.col("transaction_date").alias("transaction_date"), F.col("transaction_desc").alias("transaction_desc"), F.col("product_code").alias("product_code"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("source_application").alias("source_application"), F.col("policy_nol").alias("policy_nol"), F.col("nop").alias("nop"), F.col("net_premium").alias("net_premium"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_date_bf_txn").alias("upd_date_bf_txn"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("gross_premium").alias("gross_premium"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("nof").alias("nof")), _t, 'INSERT_OR_UPDATE', keys=['transaction_id', 'policy_no', 'adj_code', 'membership_id', 'member_no', 'product_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_10 -> tDBInput_4
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_10 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_5_NB_LINE_INSERTED')
    globalMap['recordCount_Updated'] = globalMap.get('tDBOutput_5_NB_LINE_UPDATED')

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_3
    _m = df_row3.alias('row3')
    df_copyOfcopyOfout1 = _m.select(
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
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tJavaRow tJavaRow_3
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
