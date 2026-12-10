# Databricks notebook source
# Translated from Talend job policy_master_update_previous_renewed_policy_no 0.5 (policy_master_update_previous_renewed_policy_no/process/policy_master_update_previous_renewed_policy_no_0.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_master_update_previous_renewed_policy_no'
CONTEXT_TYPES = {'dayscount': 'Integer',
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
 'endtime': 'Date',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_system2': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'config_file_path': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'last_load_date': 'String',
 'incremental_end_datetime': 'String',
 'cont_no': 'String',
 'delta_table_cont_no': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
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
 'endtime': None,
 'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'maximus',
 'source_system2': 'phoenix',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': 'PHOENIX',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'table_name': None,
 'target_table_name': 'policy_master',
 'config_file_path': '"/home/nivanewbi/context_policy_master.csv"',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'last_load_date': None,
 'incremental_end_datetime': None,
 'cont_no': None,
 'delta_table_cont_no': 'policy_master_cont_no_delta'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row1 = by_position(read_sql(f"""
SELECT
  policy_number,
  cont_no,
  LAG(policy_number) OVER (PARTITION BY cont_no ORDER BY renew_year_no NULLS LAST) AS previous_policy_no,
  LEAD(policy_number) OVER (PARTITION BY cont_no ORDER BY renew_year_no NULLS LAST) AS renewed_policy_no
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'MAXIMUS'
  AND business_model = 'B2C'
  AND /* and is_master_policy='N' and deletion_status='N' */ cont_no IN (
    SELECT
      *
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_cont_no}`
  )
"""), ['policy_number', 'cont_no', 'previous_policy_no', 'renewed_policy_no'])
    df_row1 = talend_schema(df_row1, [('policy_number', 'String'), ('cont_no', 'String'), ('previous_policy_no', 'String'), ('renewed_policy_no', 'String')])
    # --- tPostgresqlInput tDBInput_2 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row2 = by_position(read_sql(f"""
SELECT
  policy_number,
  cont_no
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'MAXIMUS'
  AND business_model = 'B2C'
  AND /* and is_master_policy='N' and deletion_status='N' */ (
    previous_policy_no IS NULL OR renewed__policy_no IS NULL
  )
"""), ['policy_number', 'cont_no'])
    df_row2 = talend_schema(df_row2, [('policy_number', 'String'), ('cont_no', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.cont_no")).eqNullSafe(F.col("row2.cont_no")), 'inner')
    df_out1 = _m.select(
    F.col("row1.policy_number").alias('policy_number'),
    F.col("row1.previous_policy_no").alias('previous_policy_no'),
    F.col("row1.renewed_policy_no").alias('renewed__policy_no'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_3 (policy_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("policy_number").alias("policy_number"), F.col("previous_policy_no").alias("previous_policy_no"), F.col("renewed__policy_no").alias("renewed__policy_no"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['policy_number'], update_cols=['previous_policy_no', 'renewed__policy_no', 'last_updated_date_and_time'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    sj_tDBInput_3()  # SUBJOB_OK tDBInput_1 -> tDBInput_3

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row3 = by_position(read_sql(f"""
SELECT
  policy_number,
  cont_no
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'MAXIMUS'
  AND business_model = 'B2C'
  AND /* and is_master_policy='N' and deletion_status='N' */ renew_year_no = '00'
"""), ['policy_number', 'cont_no'])
    df_row3 = talend_schema(df_row3, [('policy_number', 'String'), ('cont_no', 'String')])
    # --- tPostgresqlInput tDBInput_4 (policy_member_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row4 = by_position(read_sql(f"""
SELECT
  policy_number,
  prev_membership_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master
WHERE
  source_application = 'MAXIMUS'
  AND prev_membership_id IS NOT NULL
  AND member_status IN ('A', 'E') /* and policy_number='31382189202000'	*/
"""), ['policy_number', 'prev_membership_id'])
    df_row4 = talend_schema(df_row4, [('policy_number', 'String'), ('prev_membership_id', 'String')])
    # --- tPostgresqlInput tDBInput_5 (policy_member_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row5 = by_position(read_sql(f"""
WITH cte /* and membership_id='9482723'		 */ AS (
  SELECT
    policy_number,
    membership_id,
    ROW_NUMBER() OVER (PARTITION BY membership_id ORDER BY upd_date_src DESC NULLS FIRST) AS rwn
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master
  WHERE
    source_application = 'MAXIMUS'
)
SELECT
  policy_number,
  membership_id
FROM cte
WHERE
  rwn = 1
"""), ['policy_number', 'membership_id'])
    df_row5 = talend_schema(df_row5, [('policy_number', 'String'), ('membership_id', 'String')])
    # --- tPostgresqlInput tDBInput_9 (policy_master)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row13 = by_position(read_sql(f"""
SELECT
  cont_no
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_cont_no}`
"""), ['cont_no'])
    df_row13 = talend_schema(df_row13, [('cont_no', 'String')])
    # --- tMap tMap_2
    _m = df_row3.alias('row3')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row3.cont_no")).eqNullSafe(F.col("row13.cont_no")), 'inner')
    _lk = df_row4.alias('row4')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row3.policy_number")).eqNullSafe(F.col("row4.policy_number")), 'inner')
    df_out2 = _m.select(
    F.col("row4.policy_number").alias('policy_number'),
    F.col("row4.prev_membership_id").alias('prev_membership_id')
)
    # --- tMap tMap_3
    _m = df_out2.alias('out2')
    _lk = df_row5.alias('row5')
    _lk = dedupe_lookup(_lk, ['membership_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("out2.prev_membership_id")).eqNullSafe(F.col("row5.membership_id")), 'left')
    df_out3 = _m.select(
    F.col("out2.policy_number").alias('policy_number'),
    F.col("row5.policy_number").alias('previous_policy_no'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_4 (policy_master)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out3.select(F.col("policy_number").alias("policy_number"), F.col("previous_policy_no").alias("previous_policy_no"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['policy_number'], update_cols=['previous_policy_no', 'last_updated_date_and_time'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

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
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    print(jstr(jconcat('incremental_end_datetime ', context.incremental_end_datetime)))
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
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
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

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_6()  # COMPONENT_OK tJava_4 -> tDBInput_6
    sj_tJava_6()  # SUBJOB_OK tJava_4 -> tJava_6

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row6 = by_position(read_sql(f"""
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
) AS ab /* select '2025-02-24 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row6 = talend_schema(df_row6, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row6.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row6 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_5()  # COMPONENT_OK tJavaRow_1 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.target_table_name), ' :'), context.last_load_date)))
    print(jstr(jconcat('incremental load : ', context.incrementalload)))

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_1
    sj_tJava_10()  # SUBJOB_OK tJava_6 -> tJava_10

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

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT DISTINCT
  cont_no
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  source_application = 'MAXIMUS'
  AND business_model = 'B2C'
  AND /* and is_master_policy='N' and deletion_status='N' */ (
    upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR upd_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  ) /* and create_datetime_src>='2025-02-25 00:00' */
"""), ['cont_no'])
    df_row7 = talend_schema(df_row7, [('cont_no', 'String')])
    # --- tPostgresqlOutput tDBOutput_2 (policy_master_cont_no_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_cont_no}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row7.select(F.col("cont_no").alias("cont_no")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    sj_tDBInput_1()  # SUBJOB_OK tDBInput_7 -> tDBInput_1

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_2
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # only comments
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_3

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tFlowToIterate_1_NB_LINE'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row22 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), context.starttime,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row22.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_7()  # COMPONENT_OK tJava_10 -> tDBInput_7
    sj_tJava_7()  # SUBJOB_OK tJava_10 -> tJava_7

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row8 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    df_copyOfout1 = _m.select(
    F.col("row8.moment").alias('moment'),
    F.col("row8.pid").alias('pid'),
    F.col("row8.root_pid").alias('root_pid'),
    F.col("row8.father_pid").alias('father_pid'),
    F.col("row8.project").alias('project'),
    F.col("row8.job").alias('job'),
    F.col("row8.context").alias('context'),
    F.col("row8.priority").alias('priority'),
    F.col("row8.type").alias('type'),
    F.col("row8.origin").alias('origin'),
    F.col("row8.message").alias('message'),
    F.col("row8.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row8.moment").alias('moment'),
    F.col("row8.job").alias('job_name'),
    F.col("row8.message").alias('message'),
    F.col("row8.root_pid").alias('root_pid')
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
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    # --- tJavaRow tJavaRow_2
    row8 = single_row(df_row8)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row8['message']
        job_name = row8['job']
        error_time = row8['moment']
        root_pid = row8['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row11 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row11.collect():  # Talend sends one mail per incoming row
        row11 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    # --- tPostgresqlClose tDBClose_3
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_8 (policy_master)
    # tPostgresqlInput tDBInput_8 is deactivated in Talend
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
