# Databricks notebook source
# Translated from Talend job member_benefit_premium2 1.8 (member_benefit_premium2/process/member_benefit_premium2_1.8.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'member_benefit_premium2'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_system2': 'String',
 'source_table_name2': 'String',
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
 'sourcedbmainschema4': 'String',
 'source_system3': 'String',
 'targetdbmainschema2': 'String',
 'loop_count': 'Integer',
 'rwn': 'Integer',
 'para_table': 'String',
 'para_column': 'String',
 'para_name': 'String',
 'max_date1': 'String',
 'max_date2': 'String',
 'max_date3': 'String',
 'max_date4': 'String',
 'last_load_date': 'String',
 'max_rejection_id': 'Integer',
 'flag': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'temp_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'config_file_path': 'String',
 'incremental_end_datetime': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': '',
 'endtime': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '01-01-1900 00:00',
 'source_system': 'MAXIMUS',
 'source_system2': '',
 'source_table_name2': 'BF_MBR_WRITTEN_UNNAMED',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': '',
 'sourcedbserver': '172.23.119.185',
 'startdateload': '',
 'starttime': None,
 'table_name': '',
 'target_table_name': 'member_benefit_premium',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'toemail': None,
 'sourcedbmainschema4': 'cur_mdm_master',
 'source_system3': 'File_Staging',
 'targetdbmainschema2': '',
 'loop_count': None,
 'rwn': '1',
 'para_table': '',
 'para_column': '',
 'para_name': '',
 'max_date1': '',
 'max_date2': '',
 'max_date3': '',
 'max_date4': '',
 'last_load_date': '',
 'max_rejection_id': None,
 'flag': None,
 'rejection_reason': '',
 'rejected_count': None,
 'temp_path': '',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_member_benefit_premium_preprod.csv"',
 'incremental_end_datetime': ''}  # non-secret values from the Talend context file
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
    context.max_rejection_id = 0
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg_maximus)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_1 -> tJava_4
        raise
    sj_tDBConnection_4()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_4

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3
        # tPostgresqlConnection tDBConnection_3 is deactivated in Talend
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        # COMPONENT_ERROR -> tJava_5 is deactivated
        raise

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_6()  # COMPONENT_ERROR tDBConnection_4 -> tJava_6
        raise
    sj_tDBConnection_5()  # COMPONENT_OK tDBConnection_4 -> tDBConnection_5

def sj_tDBConnection_5():
    """Talend subjob starting at tDBConnection_5."""
    globalMap["__current_component"] = 'tDBConnection_5'
    # --- tPostgresqlConnection tDBConnection_5 (log_db)
    # tPostgresqlConnection tDBConnection_5: nothing to do on Databricks (Delta, no connections)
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
    # --- tPostgresqlClose tDBClose_1 (postgre_stg_maximus)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # COMPONENT_OK tDBClose_1 -> tDBClose_4

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (postgre_ods_cur_sales)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_5()  # SUBJOB_OK tDBClose_4 -> tDBClose_5

def sj_tDBClose_5():
    """Talend subjob starting at tDBClose_5."""
    globalMap["__current_component"] = 'tDBClose_5'
    # --- tPostgresqlClose tDBClose_5 (log_db)
    # tPostgresqlClose tDBClose_5: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_11 (maximus)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row4 = by_position(read_sql(f"""
WITH SummaryData AS (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    'NA' AS transaction_id,
    `MBR_NO` AS member_no,
    `SEQ_NO` AS seq_no,
    `BENEFIT` AS benefit_code,
    SUM({pg_quoted_idents(('("BH_40" + "BH_41" + "BH_42" + "BH_43" + "BH_44" + "BH_45" + "BH_46" + "BH_47" + "BH_48" + "BH_49")' if jequals('BH_40 + BH_41 + BH_42+ BH_43 + BH_44 + BH_45 + BH_46 + BH_47 + BH_48 + BH_49', globalMap.get('row10.parameter')) else ('("BH_02" + "BH_03" + "BH_04" + "BH_05" + "BH_06" + "BH_07" + "BH_08" + "BH_09" + "BH_10" + "BH_11")' if jequals('SUM OF  BH_02 TO BH_11', globalMap.get('row10.parameter')) else (jconcat('("BH_12" + "BH_13" + "BH_14" + "BH_15" + "BH_16" + "BH_17" + "BH_18" + "BH_19" + "BH_20" + "BH_21" + ', '"BH_22" + "BH_23" + "BH_24" + "BH_25" + "BH_26" + "BH_27" + "BH_28" + "BH_29" + "BH_30" + "BH_31" + "BH_32")') if jequals('SUM OF BH_12 TO BH_32', globalMap.get('row10.parameter')) else jconcat(jconcat('"', globalMap.get('row10.parameter')), '"')))))}) AS AMT,
    MIN(`CRT_DATE`) AS MIN_CRT_DATE,
    MIN(`UPD_DATE`) AS MIN_UPD_DATE,
    MIN(`REPLICATIONDATETIME`) AS MIN_REPLICATIONDATETIME
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_MBR_WRITTEN_UNNAMED
  WHERE
    (
      {pg_quoted_idents(('("BH_40" + "BH_41" + "BH_42" + "BH_43" + "BH_44" + "BH_45" + "BH_46" + "BH_47" + "BH_48" + "BH_49")' if jequals('BH_40 + BH_41 + BH_42+ BH_43 + BH_44 + BH_45 + BH_46 + BH_47 + BH_48 + BH_49', globalMap.get('row10.parameter')) else ('("BH_02" + "BH_03" + "BH_04" + "BH_05" + "BH_06" + "BH_07" + "BH_08" + "BH_09" + "BH_10" + "BH_11")' if jequals('SUM OF  BH_02 TO BH_11', globalMap.get('row10.parameter')) else (jconcat('("BH_12" + "BH_13" + "BH_14" + "BH_15" + "BH_16" + "BH_17" + "BH_18" + "BH_19" + "BH_20" + "BH_21" + ', '"BH_22" + "BH_23" + "BH_24" + "BH_25" + "BH_26" + "BH_27" + "BH_28" + "BH_29" + "BH_30" + "BH_31" + "BH_32")') if jequals('SUM OF BH_12 TO BH_32', globalMap.get('row10.parameter')) else jconcat(jconcat('"', globalMap.get('row10.parameter')), '"')))))}
    ) <> 0 AND (
      {pg_quoted_idents(('("BH_40" + "BH_41" + "BH_42" + "BH_43" + "BH_44" + "BH_45" + "BH_46" + "BH_47" + "BH_48" + "BH_49")' if jequals('BH_40 + BH_41 + BH_42+ BH_43 + BH_44 + BH_45 + BH_46 + BH_47 + BH_48 + BH_49', globalMap.get('row10.parameter')) else ('("BH_02" + "BH_03" + "BH_04" + "BH_05" + "BH_06" + "BH_07" + "BH_08" + "BH_09" + "BH_10" + "BH_11")' if jequals('SUM OF  BH_02 TO BH_11', globalMap.get('row10.parameter')) else (jconcat('("BH_12" + "BH_13" + "BH_14" + "BH_15" + "BH_16" + "BH_17" + "BH_18" + "BH_19" + "BH_20" + "BH_21" + ', '"BH_22" + "BH_23" + "BH_24" + "BH_25" + "BH_26" + "BH_27" + "BH_28" + "BH_29" + "BH_30" + "BH_31" + "BH_32")') if jequals('SUM OF BH_12 TO BH_32', globalMap.get('row10.parameter')) else jconcat(jconcat('"', globalMap.get('row10.parameter')), '"')))))}
    ) IS NOT NULL AND `CRT_DATE` >= '2020-04-01'
  GROUP BY
    `CONT_NO`,
    `CONT_YYMM`,
    transaction_id,
    `MBR_NO`,
    `SEQ_NO`,
    `BENEFIT`
)
/* SELECT * from SummaryData */
SELECT
  SD.`CONT_NO`,
  SD.`CONT_YYMM`, /* SD.\"DOC_NO\", */
  SD.transaction_id,
  SD.member_no,
  SD.seq_no,
  SD.benefit_code,
  '{globalMap.get('row10.name')}' AS NAME,
  SD.AMT,
  SD.MIN_CRT_DATE,
  SD.MIN_UPD_DATE,
  SD.MIN_REPLICATIONDATETIME,
  CONCAT(
    COALESCE(SD.`CONT_NO`, ''),
    COALESCE(LEFT(SD.`CONT_YYMM`, 4), ''),
    COALESCE(MR.`RENEW_YEAR_NO`, '')
  ) AS POLICY_NUMBER
FROM SummaryData AS SD
JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS MR
  ON SD.`CONT_NO` = MR.`CONT_NO` AND SD.`CONT_YYMM` = MR.`CONT_YYMM` /* LIMIT 5 */
"""), ['CONT_NO', 'CONT_YYMM', 'transaction_id', 'member_no', 'seq_no', 'benefit_code', 'NAME', 'AMT', 'MIN_CRT_DATE', 'MIN_UPD_DATE', 'MIN_REPLICATIONDATETIME', 'POLICY_NUMBER'])
    df_row4 = talend_schema(df_row4, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('transaction_id', 'String'), ('member_no', 'String'), ('seq_no', 'Integer'), ('benefit_code', 'String'), ('NAME', 'String'), ('AMT', 'BigDecimal'), ('MIN_CRT_DATE', 'Date'), ('MIN_UPD_DATE', 'Date'), ('MIN_REPLICATIONDATETIME', 'Date'), ('POLICY_NUMBER', 'String')])
    # --- tHashOutput tHashOutput_1
    hash_put('tHashOutput_1', df_row4, append=True)

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_4 -> tSendMail_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    # tJava tJava_5 is deactivated in Talend
    pass
    # COMPONENT_OK -> tSendMail_2 is deactivated

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    # tSendMail tSendMail_2 is deactivated in Talend
    pass

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_6 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_9 -> tDBInput_3
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row7 = by_position(read_sql(f"""
/* select max(last_load_date) as last_load_date from \"{context.targetdblogschema}\".\"{context.control_table}\" where \"job_name\" = '{jobName}' */
/* and \"table_name\" = '{context.source_table_name2}' and \"status\" = 'success' */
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
    df_row7 = talend_schema(df_row7, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
            context.incrementalload = True
        else:
            context.last_load_date = context.load_from_date
            context.incrementalload = False
        print(jstr(jconcat('last_load_date: ', context.last_load_date)))
        print(jstr(jconcat('Incremental Flag: ', context.incrementalload)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_7()  # COMPONENT_OK tJavaRow_4 -> tJava_7

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_1
    sj_tJava_12()  # SUBJOB_OK tJava_10 -> tJava_12

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name2, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row3.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_12 -> tJava_13
        sj_tJava_13()
    if context.incrementalload:  # RunIf tJava_12 -> tJava_14
        sj_tJava_14()
    sj_tJava_8()  # SUBJOB_OK tJava_12 -> tJava_8

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_9()  # COMPONENT_OK tJava_13 -> tDBInput_9
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_13 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_6_NB_LINE_INSERTED')
    sj_tSetGlobalVar_4()  # COMPONENT_OK tSetGlobalVar_1 -> tSetGlobalVar_4

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    # COMPONENT_OK -> tDBInput_8 is deactivated
    sj_tJava_15()  # SUBJOB_OK tJava_8 -> tJava_15

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_15 -> tFixedFlowInput_2
    sj_tJava_16()  # SUBJOB_OK tJava_15 -> tJava_16

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row19 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name2, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row19.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_16():
    """Talend subjob starting at tJava_16."""
    globalMap["__current_component"] = 'tJava_16'
    # --- tJava tJava_16
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_16 -> tFixedFlowInput_3
    sj_tJava_17()  # SUBJOB_OK tJava_16 -> tJava_17

def sj_tJava_17():
    """Talend subjob starting at tJava_17."""
    globalMap["__current_component"] = 'tJava_17'
    # --- tJava tJava_17
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_8 (member_benefit_premium)
    # tPostgresqlInput tDBInput_8 is deactivated in Talend
    # --- tJavaRow tJavaRow_7
    # tJavaRow tJavaRow_7 is deactivated in Talend
    pass

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row21 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name2, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_3_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row21.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row23 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_7
    _m = df_row23.alias('row23')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row23.moment").alias('moment'),
    F.col("row23.pid").alias('pid'),
    F.col("row23.root_pid").alias('root_pid'),
    F.col("row23.father_pid").alias('father_pid'),
    F.col("row23.project").alias('project'),
    F.col("row23.job").alias('job'),
    F.col("row23.context").alias('context'),
    F.col("row23.priority").alias('priority'),
    F.col("row23.type").alias('type'),
    F.col("row23.origin").alias('origin'),
    F.col("row23.message").alias('message'),
    F.col("row23.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row23.moment").alias('moment'),
    F.col("row23.job").alias('job_name'),
    F.col("row23.message").alias('message'),
    F.col("row23.root_pid").alias('root_pid')
)
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name2).alias('tablename'),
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
    # --- tJavaRow tJavaRow_9
    row23 = single_row(df_row23)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row23['message']
        job_name = row23['job']
        error_time = row23['moment']
        root_pid = row23['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row24 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_5
    for _r in df_row24.collect():  # Talend sends one mail per incoming row
        row24 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_9 (parameter)
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema4
    df_row10 = by_position(read_sql(f"""
SELECT
  `lookup`,
  UPPER(`parameter`) AS parameter,
  `name`,
  ROW_NUMBER() OVER (ORDER BY `lookup` NULLS LAST) AS rwn
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  key = 'rider_premium' /* and parameter not in ('SUM OF BH_12 TO BH_32') */
"""), ['lookup', 'parameter', 'name', 'rwn'])
    df_row10 = talend_schema(df_row10, [('lookup', 'String'), ('parameter', 'String'), ('name', 'String'), ('rwn', 'Integer')])
    # --- tFlowToIterate tFlowToIterate_1: the components after it run once per iteration
    for _it_tFlowToIterate_1, _row in enumerate(df_row10.collect(), 1):
        globalMap["tFlowToIterate_1_CURRENT_ITERATION"] = _it_tFlowToIterate_1
        globalMap["tFlowToIterate_1_NB_LINE"] = _it_tFlowToIterate_1
        row10 = _row.asDict()
        globalMap.update({'row10' + "." + _k: _v for _k, _v in _row.asDict().items()})
        # --- tRowGenerator tRowGenerator_1
        sj_tDBInput_11()  # COMPONENT_OK tRowGenerator_1 -> tDBInput_11
    sj_tHashInput_1()  # SUBJOB_OK tDBInput_9 -> tHashInput_1

def sj_tHashInput_1():
    """Talend subjob starting at tHashInput_1."""
    globalMap["__current_component"] = 'tHashInput_1'
    # --- tHashInput tHashInput_1
    df_row29 = hash_get('tHashOutput_1')
    # --- tMap tMap_2
    _m = df_row29.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row29')
    _m = _m.withColumn("__var_doc_no_flg", F.when(ISNULL(F.col("row29.transaction_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_no_flg", F.when(ISNULL(F.col("row29.POLICY_NUMBER")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_min_crt_date_flg", F.when(ISNULL(F.col("row29.MIN_CRT_DATE")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_benefit_name_flg", F.when(ISNULL(F.col("row29.NAME")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_benefit_premium_flg", F.when(ISNULL(F.col("row29.AMT")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_doc_no_msg", F.when((F.col("__var_doc_no_flg") == F.lit(False)), F.lit('doc_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_policy_no_msg", F.when((F.col("__var_policy_no_flg") == F.lit(False)), F.lit('policy_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_min_crt_date_msg", F.when((F.col("__var_min_crt_date_flg") == F.lit(False)), F.lit('crt_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_benefit_name_msg", F.when((F.col("__var_benefit_name_flg") == F.lit(False)), F.lit('benefit_name')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_benefit_premium_msg", F.when((F.col("__var_benefit_premium_flg") == F.lit(False)), F.lit('benefit_premium')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((((F.col("__var_doc_no_flg") == F.lit(True)) & (F.col("__var_policy_no_flg") == F.lit(True))) & (F.col("__var_min_crt_date_flg") == F.lit(True))) & (F.col("__var_benefit_name_flg") == F.lit(True))) & (F.col("__var_benefit_premium_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doc_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_doc_no_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_policy_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_policy_no_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_min_crt_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_min_crt_date_msg"), F.lit(' is null')))), F.when((F.col("__var_benefit_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_benefit_name_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_benefit_premium_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_benefit_premium_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doc_no_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_doc_no_msg")), F.when((F.col("__var_policy_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_policy_no_msg")))), F.when((F.col("__var_min_crt_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_min_crt_date_msg")))), F.when((F.col("__var_benefit_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_benefit_name_msg")))), F.when((F.col("__var_benefit_premium_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_benefit_premium_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_out2 = _m.filter(F.col("__var_identifier")).select(
    F.col("row29.POLICY_NUMBER").alias('policy_number'),
    F.lit('NA').alias('benefit_code'),
    F.col("row29.NAME").alias('benefit_name'),
    F.col("row29.AMT").cast("int").alias('benefit_premium'),
    F.lit('N').alias('deletion_status'),
    F.lit('MAXIMUS').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row29.MIN_CRT_DATE").alias('create_date_src'),
    F.col("row29.MIN_UPD_DATE").alias('upd_date_src'),
    F.col("row29.transaction_id").alias('transaction_id'),
    F.lit('Benefit').alias('benefit_type'),
    F.col("row29.MIN_REPLICATIONDATETIME").alias('replicationdatetime'),
    F.lit(context.source_table_name2).alias('source_table'),
    F.lit(None).alias('transaction_date'),
    F.when(ISNULL(F.col("row29.member_no")), F.lit('0')).otherwise(F.col("row29.member_no")).alias('member_no'),
    F.col("row29.seq_no").alias('seq_no')
)
    df_mandatory_rejected = _m.filter((~F.col("__var_identifier"))).select(
    F.col("row29.CONT_NO").alias('CONT_NO'),
    F.col("row29.CONT_YYMM").alias('CONT_YYMM'),
    F.col("row29.NAME").alias('benefit_name'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row29.transaction_id").alias('transaction_id')
)
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row5 = write_json_field(df_mandatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('CONT_NO', 'CONT_NO', True), ('CONT_YYMM', 'CONT_YYMM', False), ('DOC_NO', 'transaction_id', False), ('benefit_name', 'benefit_name', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_3
    _m = df_row5.alias('row5')
    df_rej1 = _m.select(
    F.lit(context.source_table_name2).alias('source_table'),
    F.col("row5.source_field").alias('source_field'),
    F.col("row5.root").alias('rejected_record'),
    F.col("row5.rejection_reason").alias('rejection_reason'),
    F.lit('policy_benefit_premium_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_1 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_rej1.select(F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6 (member_benefit_premium)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out2.select(F.col("policy_number").alias("policy_number"), F.col("benefit_code").alias("benefit_code"), F.col("benefit_name").alias("benefit_name"), F.col("benefit_premium").alias("benefit_premium"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_date_src").alias("create_date_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("transaction_id").alias("transaction_id"), F.col("benefit_type").alias("benefit_type"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("source_table").alias("source_table"), F.col("transaction_date").alias("transaction_date"), F.col("member_no").alias("member_no"), F.col("seq_no").alias("seq_no")), _t, 'INSERT', keys=['policy_number', 'benefit_name', 'transaction_id', 'member_no', 'seq_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tSetGlobalVar_4():
    """Talend subjob starting at tSetGlobalVar_4."""
    globalMap["__current_component"] = 'tSetGlobalVar_4'
    # --- tSetGlobalVar tSetGlobalVar_4
    globalMap['rejectionCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')
    if (globalMap.get('rejectionCount') > 0):  # RunIf tSetGlobalVar_4 -> tJava_18
        sj_tJava_18()

def sj_tJava_18():
    """Talend subjob starting at tJava_18."""
    globalMap["__current_component"] = 'tJava_18'
    # --- tJava tJava_18
    globalMap['message_rej'] = jconcat(jconcat(jconcat(jconcat('Number of rejected records for table: ', context.target_table_name), ' is :'), globalMap.get('rejectionCount')), '\n\nKindly check rejected_records table for further details.')
    sj_tSendMail_6()  # COMPONENT_OK tJava_18 -> tSendMail_6

def sj_tSendMail_6():
    """Talend subjob starting at tSendMail_6."""
    globalMap["__current_component"] = 'tSendMail_6'
    # --- tSendMail tSendMail_6
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Rejection records - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been found rejected records count. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_rej')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    foo = 'bar'
    print(jstr(jconcat('Last load date: ', context.last_load_date)))
    sj_tDBInput_1()  # COMPONENT_OK tJava_14 -> tDBInput_1
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_14 -> tSetGlobalVar_2

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (parameter)
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema4
    df_row8 = by_position(read_sql(f"""
SELECT
  `lookup`,
  UPPER(`parameter`) AS parameter,
  `name`,
  ROW_NUMBER() OVER (ORDER BY `lookup` NULLS LAST) AS rwn
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
WHERE
  key = 'rider_premium' /* and parameter not in ('BH_40 + BH_41 + BH_42+ BH_43 + BH_44 + BH_45 + BH_46 + BH_47 + BH_48 + BH_49','SUM OF BH_12 TO BH_32','SUM OF  BH_02 TO BH_11') */
"""), ['lookup', 'parameter', 'name', 'rwn'])
    df_row8 = talend_schema(df_row8, [('lookup', 'String'), ('parameter', 'String'), ('name', 'String'), ('rwn', 'Integer')])
    # --- tFlowToIterate tFlowToIterate_2: the components after it run once per iteration
    for _it_tFlowToIterate_2, _row in enumerate(df_row8.collect(), 1):
        globalMap["tFlowToIterate_2_CURRENT_ITERATION"] = _it_tFlowToIterate_2
        globalMap["tFlowToIterate_2_NB_LINE"] = _it_tFlowToIterate_2
        row8 = _row.asDict()
        globalMap.update({'row8' + "." + _k: _v for _k, _v in _row.asDict().items()})
        # --- tRowGenerator tRowGenerator_2
        sj_tDBInput_2()  # COMPONENT_OK tRowGenerator_2 -> tDBInput_2
    sj_tHashInput_2()  # SUBJOB_OK tDBInput_1 -> tHashInput_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = (globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_3_NB_LINE_UPDATED'))
    sj_tSetGlobalVar_3()  # COMPONENT_OK tSetGlobalVar_2 -> tSetGlobalVar_3

def sj_tSetGlobalVar_3():
    """Talend subjob starting at tSetGlobalVar_3."""
    globalMap["__current_component"] = 'tSetGlobalVar_3'
    # --- tSetGlobalVar tSetGlobalVar_3
    globalMap['rejectionCount'] = globalMap.get('tDBOutput_4_NB_LINE_INSERTED')
    if (globalMap.get('rejectionCount') > 0):  # RunIf tSetGlobalVar_3 -> tJava_3
        sj_tJava_3()

def sj_tHashInput_2():
    """Talend subjob starting at tHashInput_2."""
    globalMap["__current_component"] = 'tHashInput_2'
    # --- tHashInput tHashInput_2
    df_row2 = hash_get('tHashOutput_2')
    # --- tMap tMap_1
    _m = df_row2.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row2')
    _m = _m.withColumn("__var_doc_no_flg", F.when(ISNULL(F.col("row2.transaction_id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_no_flg", F.when(ISNULL(F.col("row2.POLICY_NUMBER")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_min_crt_date_flg", F.when(ISNULL(F.col("row2.MIN_CRT_DATE")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_benefit_name_flg", F.when(ISNULL(F.col("row2.NAME")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_benefit_premium_flg", F.when(ISNULL(F.col("row2.AMT")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_doc_no_msg", F.when((F.col("__var_doc_no_flg") == F.lit(False)), F.lit('doc_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_policy_no_msg", F.when((F.col("__var_policy_no_flg") == F.lit(False)), F.lit('policy_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_min_crt_date_msg", F.when((F.col("__var_min_crt_date_flg") == F.lit(False)), F.lit('crt_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_benefit_name_msg", F.when((F.col("__var_benefit_name_flg") == F.lit(False)), F.lit('benefit_name')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_benefit_premium_msg", F.when((F.col("__var_benefit_premium_flg") == F.lit(False)), F.lit('benefit_premium')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((((F.col("__var_doc_no_flg") == F.lit(True)) & (F.col("__var_policy_no_flg") == F.lit(True))) & (F.col("__var_min_crt_date_flg") == F.lit(True))) & (F.col("__var_benefit_name_flg") == F.lit(True))) & (F.col("__var_benefit_premium_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doc_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_doc_no_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_policy_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_policy_no_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_min_crt_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_min_crt_date_msg"), F.lit(' is null')))), F.when((F.col("__var_benefit_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_benefit_name_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_benefit_premium_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_benefit_premium_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_doc_no_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_doc_no_msg")), F.when((F.col("__var_policy_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_policy_no_msg")))), F.when((F.col("__var_min_crt_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_min_crt_date_msg")))), F.when((F.col("__var_benefit_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_benefit_name_msg")))), F.when((F.col("__var_benefit_premium_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_benefit_premium_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_copyOfout2 = _m.filter(F.col("__var_identifier")).select(
    F.col("row2.POLICY_NUMBER").alias('policy_number'),
    F.lit('NA').alias('benefit_code'),
    F.col("row2.NAME").alias('benefit_name'),
    F.col("row2.AMT").cast("int").alias('benefit_premium'),
    F.lit('N').alias('deletion_status'),
    F.lit('MAXIMUS').alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row2.MIN_CRT_DATE").alias('create_date_src'),
    F.col("row2.MIN_UPD_DATE").alias('upd_date_src'),
    F.col("row2.transaction_id").alias('transaction_id'),
    F.lit('Benefit').alias('benefit_type'),
    F.col("row2.MIN_REPLICATIONDATETIME").alias('replicationdatetime'),
    F.lit(context.source_table_name2).alias('source_table'),
    F.lit(None).alias('transaction_date'),
    F.when(ISNULL(F.col("row2.member_no")), F.lit('0')).otherwise(F.col("row2.member_no")).alias('member_no'),
    F.col("row2.seq_no").alias('seq_no')
)
    df_copyOfmandatory_rejected = _m.filter((~F.col("__var_identifier"))).select(
    F.col("row2.CONT_NO").alias('CONT_NO'),
    F.col("row2.CONT_YYMM").alias('CONT_YYMM'),
    F.col("row2.NAME").alias('benefit_name'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row2.transaction_id").alias('transaction_id')
)
    # --- tPostgresqlOutput tDBOutput_3 (policy_benefit_premium)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout2.select(F.col("policy_number").alias("policy_number"), F.col("benefit_code").alias("benefit_code"), F.col("benefit_name").alias("benefit_name"), F.col("benefit_premium").alias("benefit_premium"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_date_src").alias("create_date_src"), F.col("upd_date_src").alias("upd_date_src"), F.col("transaction_id").alias("transaction_id"), F.col("benefit_type").alias("benefit_type"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("source_table").alias("source_table"), F.col("transaction_date").alias("transaction_date"), F.col("member_no").alias("member_no"), F.col("seq_no").alias("seq_no")), _t, 'UPDATE_OR_INSERT', keys=['policy_number', 'benefit_name', 'transaction_id', 'member_no', 'seq_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row14 = write_json_field(df_copyOfmandatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('CONT_NO', 'CONT_NO', True), ('CONT_YYMM', 'CONT_YYMM', False), ('DOC_NO', 'transaction_id', False), ('benefit_name', 'benefit_name', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_6
    _m = df_row14.alias('row14')
    df_copyOfrej1 = _m.select(
    F.lit(context.source_table_name2).alias('source_table'),
    F.col("row14.source_field").alias('source_field'),
    F.col("row14.root").alias('rejected_record'),
    F.col("row14.rejection_reason").alias('rejection_reason'),
    F.lit('policy_benefit_premium_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_4 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfrej1.select(F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (maximus)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row13 = by_position(read_sql(f"""
WITH SummaryData AS (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    'NA' AS transaction_id,
    `MBR_NO` AS member_no,
    `SEQ_NO` AS seq_no,
    `BENEFIT` AS benefit_code,
    SUM({pg_quoted_idents(('("BH_40" + "BH_41" + "BH_42" + "BH_43" + "BH_44" + "BH_45" + "BH_46" + "BH_47" + "BH_48" + "BH_49")' if jequals('BH_40 + BH_41 + BH_42+ BH_43 + BH_44 + BH_45 + BH_46 + BH_47 + BH_48 + BH_49', globalMap.get('row8.parameter')) else ('("BH_02" + "BH_03" + "BH_04" + "BH_05" + "BH_06" + "BH_07" + "BH_08" + "BH_09" + "BH_10" + "BH_11")' if jequals('SUM OF  BH_02 TO BH_11', globalMap.get('row8.parameter')) else (jconcat('("BH_12" + "BH_13" + "BH_14" + "BH_15" + "BH_16" + "BH_17" + "BH_18" + "BH_19" + "BH_20" + "BH_21" + ', '"BH_22" + "BH_23" + "BH_24" + "BH_25" + "BH_26" + "BH_27" + "BH_28" + "BH_29" + "BH_30" + "BH_31" + "BH_32")') if jequals('SUM OF BH_12 TO BH_32', globalMap.get('row8.parameter')) else jconcat(jconcat('"', globalMap.get('row8.parameter')), '"')))))}) AS AMT,
    MIN(`CRT_DATE`) AS MIN_CRT_DATE,
    MIN(`UPD_DATE`) AS MIN_UPD_DATE,
    MIN(`REPLICATIONDATETIME`) AS MIN_REPLICATIONDATETIME
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_MBR_WRITTEN_UNNAMED
  WHERE
    (
      {pg_quoted_idents(('("BH_40" + "BH_41" + "BH_42" + "BH_43" + "BH_44" + "BH_45" + "BH_46" + "BH_47" + "BH_48" + "BH_49")' if jequals('BH_40 + BH_41 + BH_42+ BH_43 + BH_44 + BH_45 + BH_46 + BH_47 + BH_48 + BH_49', globalMap.get('row8.parameter')) else ('("BH_02" + "BH_03" + "BH_04" + "BH_05" + "BH_06" + "BH_07" + "BH_08" + "BH_09" + "BH_10" + "BH_11")' if jequals('SUM OF  BH_02 TO BH_11', globalMap.get('row8.parameter')) else (jconcat('("BH_12" + "BH_13" + "BH_14" + "BH_15" + "BH_16" + "BH_17" + "BH_18" + "BH_19" + "BH_20" + "BH_21" + ', '"BH_22" + "BH_23" + "BH_24" + "BH_25" + "BH_26" + "BH_27" + "BH_28" + "BH_29" + "BH_30" + "BH_31" + "BH_32")') if jequals('SUM OF BH_12 TO BH_32', globalMap.get('row8.parameter')) else jconcat(jconcat('"', globalMap.get('row8.parameter')), '"')))))}
    ) <> 0 AND (
      {pg_quoted_idents(('("BH_40" + "BH_41" + "BH_42" + "BH_43" + "BH_44" + "BH_45" + "BH_46" + "BH_47" + "BH_48" + "BH_49")' if jequals('BH_40 + BH_41 + BH_42+ BH_43 + BH_44 + BH_45 + BH_46 + BH_47 + BH_48 + BH_49', globalMap.get('row8.parameter')) else ('("BH_02" + "BH_03" + "BH_04" + "BH_05" + "BH_06" + "BH_07" + "BH_08" + "BH_09" + "BH_10" + "BH_11")' if jequals('SUM OF  BH_02 TO BH_11', globalMap.get('row8.parameter')) else (jconcat('("BH_12" + "BH_13" + "BH_14" + "BH_15" + "BH_16" + "BH_17" + "BH_18" + "BH_19" + "BH_20" + "BH_21" + ', '"BH_22" + "BH_23" + "BH_24" + "BH_25" + "BH_26" + "BH_27" + "BH_28" + "BH_29" + "BH_30" + "BH_31" + "BH_32")') if jequals('SUM OF BH_12 TO BH_32', globalMap.get('row8.parameter')) else jconcat(jconcat('"', globalMap.get('row8.parameter')), '"')))))}
    ) IS NOT NULL AND `UPD_DATE` > '{context.last_load_date}'
  GROUP BY
    `CONT_NO`,
    `CONT_YYMM`,
    transaction_id,
    `MBR_NO`,
    `SEQ_NO`,
    `BENEFIT`
)
SELECT
  SD.`CONT_NO`,
  SD.`CONT_YYMM`,
  SD.transaction_id,
  SD.member_no,
  SD.seq_no,
  SD.benefit_code,
  '{globalMap.get('row8.name')}' AS NAME,
  SD.AMT,
  SD.MIN_CRT_DATE,
  SD.MIN_UPD_DATE,
  SD.MIN_REPLICATIONDATETIME,
  CONCAT(
    COALESCE(SD.`CONT_NO`, ''),
    COALESCE(LEFT(SD.`CONT_YYMM`, 4), ''),
    COALESCE(MR.`RENEW_YEAR_NO`, '')
  ) AS POLICY_NUMBER
FROM SummaryData AS SD
JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS MR
  ON SD.`CONT_NO` = MR.`CONT_NO` AND SD.`CONT_YYMM` = MR.`CONT_YYMM`
"""), ['CONT_NO', 'CONT_YYMM', 'transaction_id', 'member_no', 'seq_no', 'benefit_code', 'NAME', 'AMT', 'MIN_CRT_DATE', 'MIN_UPD_DATE', 'MIN_REPLICATIONDATETIME', 'POLICY_NUMBER'])
    df_row13 = talend_schema(df_row13, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('transaction_id', 'String'), ('member_no', 'String'), ('seq_no', 'Integer'), ('benefit_code', 'String'), ('NAME', 'String'), ('AMT', 'BigDecimal'), ('MIN_CRT_DATE', 'Date'), ('MIN_UPD_DATE', 'Date'), ('MIN_REPLICATIONDATETIME', 'Date'), ('POLICY_NUMBER', 'String')])
    # --- tHashOutput tHashOutput_2
    hash_put('tHashOutput_2', df_row13, append=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_rej'] = jconcat(jconcat(jconcat(jconcat('Number of rejected records for table: ', context.target_table_name), ' is :'), globalMap.get('rejectionCount')), '\n\nKindly check rejected_records table for further details.')
    sj_tSendMail_4()  # COMPONENT_OK tJava_3 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Rejection records - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been found rejected records count. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_rej')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    # COMPONENT_OK -> tDBInput_4 is deactivated

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (log_db)
    # tPostgresqlInput tDBInput_4 is deactivated in Talend
    # --- tJavaRow tJavaRow_1 (max_rejection_id)
    # tJavaRow tJavaRow_1 is deactivated in Talend
    pass

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (maximus)
    # tPostgresqlInput tDBInput_5 is deactivated in Talend
    pass

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    # tJava tJava_11 is deactivated in Talend
    pass

def sj_tLogRow_1():
    """Talend subjob starting at tLogRow_1."""
    globalMap["__current_component"] = 'tLogRow_1'
    # --- tLogRow tLogRow_1
    # tLogRow tLogRow_1 is deactivated in Talend
    pass


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, sj_tJava_9, ):
        try:
            _sj()
        except Exception as _exc:
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
