# Databricks notebook source
# Translated from Talend job policy_benefit_limit_issuance 1.9 (policy_benefit_limit_issuance/process/policy_benefit_limit_issuance_1.9.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'policy_benefit_limit_issuance'
CONTEXT_TYPES = {'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'saltkey': 'String',
 'dayscount': 'Integer',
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
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbserver': 'String',
 'toemail': 'String',
 'last_load_date': 'String',
 'issuance_temp_table_name1': 'String',
 'sourcedbmainschema3': 'String',
 'cnt': 'Integer',
 'rwn': 'Integer',
 'benefit_name': 'String',
 'schema_name': 'String',
 'p_table_name': 'String',
 'column_name': 'String',
 'name': 'String',
 'rwn2': 'Integer',
 'issuance_temp_table_name2': 'String',
 'last_load_date2': 'String',
 'last_load_date3': 'String',
 'incremental_end_datetime': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'config_file_path': 'String',
 'sourcedblogschema': 'String',
 'issuance_delta_table_name': 'String',
 'hist_table_name': 'String',
 'issuance_delta_tbl': 'String'}
CONTEXT_DEFAULTS = {'dbdatabase': None,
 'dbschema': None,
 'dbservicename': None,
 'saltkey': None,
 'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '1/1/1900 0:00',
 'source_system': 'WDMS',
 'source_system2': 'MAXIMUS',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'WDMS',
 'sourcedbmainschema2': 'MAXIMUS',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'policy_benefit_limit',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'last_load_date': None,
 'issuance_temp_table_name1': 'policy_benefit_limit_issue_temp',
 'sourcedbmainschema3': 'cur_mdm_master',
 'cnt': None,
 'rwn': '1',
 'benefit_name': None,
 'schema_name': None,
 'p_table_name': None,
 'column_name': None,
 'name': None,
 'rwn2': '1',
 'issuance_temp_table_name2': 'policy_benefit_limit_issue_temp2',
 'last_load_date2': None,
 'last_load_date3': None,
 'incremental_end_datetime': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'config_file_path': '"/home/nivanewbi/context_policy_benefit_limit_preprod.csv"',
 'sourcedblogschema': 'log_db',
 'issuance_delta_table_name': 'policy_benefit_limit_issuance_delta',
 'hist_table_name': 'policy_benefit_limit_hist',
 'issuance_delta_tbl': 'policy_benefit_limit_issuance_delta_tbl'}  # non-secret values from the Talend context file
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
    context.incrementalload = False
    context.source_table_name = 'MR_CONTRACT'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_7()  # SUBJOB_OK tJava_1 -> tJava_7

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (stg_maximus)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # SUBJOB_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (ods_cur_mdm_master)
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
    try:
        # --- tPostgresqlConnection tDBConnection_3 (ods_cur_sales)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_3 -> tJava_4
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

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
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_4 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_5()  # SUBJOB_OK tDBConnection_4 -> tDBConnection_5

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (policy_benefit_temp)
    # 2 statements, run in order
    # schema log_db resolved at translation time from context.targetdblogschema
    run_sql(f"""
DELETE FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.issuance_temp_table_name1}`
WHERE
  1 = 1
""")
    # schema log_db resolved at translation time from context.targetdblogschema
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.issuance_delta_tbl}`
""")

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
    # --- tPostgresqlClose tDBClose_1 (stg_wdms)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (ods_cur_mdm_master)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (ods_cur_sales)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (loop_count)
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
    df_row1 = by_position(read_sql(f"""
SELECT
  COUNT(*) AS cnt
FROM (
  SELECT DISTINCT
    LTRIM(RTRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1, LENGTH(`lookup`)))) AS `benefit_name`,
    SUBSTRING(`parameter`, 1, LOCATE('.', `parameter`) - 1) AS `schema_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) AS `table_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1 + LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))),
      LENGTH(`parameter`)
    ) AS `column_name`,
    `name`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'Benefit_Limit_Opted' AND `name` IN ('Policy.Opted', 'Policy.Limit')
) AS ab
WHERE
  `table_name` = 'BT_PLAN'
"""), ['cnt'])
    df_row1 = talend_schema(df_row1, [('cnt', 'Integer')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row1.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row1 = _r.asDict()
        output_row = {}
        context.cnt = input_row['cnt']
        print(jstr(jconcat('loop count: ', context.cnt)))
        _rows_out.append(tuple(output_row.get(c) for c in ['cnt']))
    sj_tLoop_1()  # SUBJOB_OK tDBInput_1 -> tLoop_1

def sj_tLoop_1():
    """Talend subjob starting at tLoop_1."""
    globalMap["__current_component"] = 'tLoop_1'
    # --- tLoop tLoop_1: the components after it run once per iteration
    i = 0
    _it_tLoop_1 = 0
    while (i < context.cnt):
        _it_tLoop_1 += 1
        globalMap["tLoop_1_CURRENT_ITERATION"] = _it_tLoop_1
        globalMap["tLoop_1_CURRENT_VALUE"] = i
        # --- tPostgresqlInput tDBInput_2 (parameter)
        # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
        df_row7 = by_position(read_sql(f"""
SELECT
  *,
  ROW_NUMBER() OVER (ORDER BY `benefit_name` NULLS LAST) AS rwn
FROM (
  SELECT DISTINCT
    LTRIM(RTRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1, LENGTH(`lookup`)))) AS `benefit_name`,
    SUBSTRING(`parameter`, 1, LOCATE('.', `parameter`) - 1) AS `schema_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) AS `table_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1 + LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))),
      LENGTH(`parameter`)
    ) AS `column_name`,
    `name`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'Benefit_Limit_Opted' AND `name` IN ('Policy.Opted', 'Policy.Limit')
) AS ab
WHERE
  `table_name` = 'BT_PLAN'
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'name', 'rwn'])
        df_row7 = talend_schema(df_row7, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('name', 'String'), ('rwn', 'Integer')])
        # --- tFilterRow tFilterRow_2
        _cond = F.coalesce((F.col("rwn") == F.lit(context.rwn)), F.lit(False))  # null comparisons are false, like Talend
        df_row9 = df_row7.filter(_cond)
        # --- tJavaRow tJavaRow_2
        _rows_out = []
        for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
            input_row = row9 = _r.asDict()
            output_row = {}
            context.benefit_name = input_row['benefit_name']
            context.schema_name = input_row['schema_name']
            context.p_table_name = input_row['table_name']
            context.column_name = input_row['column_name']
            context.name = input_row['name']
            print(jstr(jconcat('benefit_name: ', context.benefit_name)))
            print(jstr(jconcat('schema_name: ', context.schema_name)))
            print(jstr(jconcat('table_name: ', context.p_table_name)))
            print(jstr(jconcat('column_name: ', context.column_name)))
            print(jstr(jconcat('name: ', context.name)))
            print(jstr(jconcat('rwn: ', context.rwn)))
            _rows_out.append(tuple(output_row.get(c) for c in ['lookup', 'schema_name', 'table_name', 'column_name', 'name']))
        sj_tDBInput_3()  # COMPONENT_OK tJavaRow_2 -> tDBInput_3
        i += 1
    sj_tDBInput_4()  # SUBJOB_OK tLoop_1 -> tDBInput_4

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (policy_benefit_temp2)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row2 = by_position(read_sql(f"""
SELECT
  LTRIM(RTRIM('{context.benefit_name}')) AS `benefit_name`,
  LTRIM(RTRIM('{context.schema_name}')) AS `schema_name`,
  LTRIM(RTRIM('{context.p_table_name}')) AS `table_name`,
  LTRIM(RTRIM('{context.column_name}')) AS `column_name`,
  CAST(`{context.column_name}` AS STRING) AS `M1`,
  '{context.name}',
  `PLAN_ID` AS `key1`,
  '' AS `key2`
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.issuance_temp_table_name2}`
WHERE
  `{context.column_name}` IS NOT NULL /* and \"PLAN_ID\" in ('5623023') */ /* limit 50 */
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'M1', 'name', 'key1', 'key2'])
    df_row2 = talend_schema(df_row2, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('M1', 'String'), ('name', 'String'), ('key1', 'String'), ('key2', 'String')])
    # --- tPostgresqlOutput tDBOutput_1 (policy_benefit_limit_temp)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.issuance_temp_table_name1}"
    _res = write_delta(df_row2.select(F.col("benefit_name").alias("benefit_name"), F.col("schema_name").alias("schema_name"), F.col("table_name").alias("table_name"), F.col("column_name").alias("column_name"), F.col("M1").alias("M1"), F.col("name").alias("name"), F.col("key1").alias("key1"), F.col("key2").alias("key2")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    sj_tJava_5()  # COMPONENT_OK tDBOutput_1 -> tJava_5

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (loop_count)
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
    df_row3 = by_position(read_sql(f"""
SELECT
  COUNT(*) AS cnt
FROM (
  SELECT DISTINCT
    LTRIM(RTRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1, LENGTH(`lookup`)))) AS `benefit_name`,
    SUBSTRING(`parameter`, 1, LOCATE('.', `parameter`) - 1) AS `schema_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) AS `table_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1 + LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))),
      LENGTH(`parameter`)
    ) AS `column_name`,
    `name`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'Benefit_Limit_Opted' AND `name` IN ('Policy.Opted', 'Policy.Limit')
) AS ab
WHERE
  `table_name` = 'MR_CONTRACT'
"""), ['cnt'])
    df_row3 = talend_schema(df_row3, [('cnt', 'Integer')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row3.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row3 = _r.asDict()
        output_row = {}
        context.cnt = input_row['cnt']
        print(jstr(jconcat('loop count: ', context.cnt)))
        _rows_out.append(tuple(output_row.get(c) for c in ['cnt']))
    sj_tLoop_2()  # SUBJOB_OK tDBInput_4 -> tLoop_2

def sj_tLoop_2():
    """Talend subjob starting at tLoop_2."""
    globalMap["__current_component"] = 'tLoop_2'
    # --- tLoop tLoop_2: the components after it run once per iteration
    i = 0
    _it_tLoop_2 = 0
    while (i < context.cnt):
        _it_tLoop_2 += 1
        globalMap["tLoop_2_CURRENT_ITERATION"] = _it_tLoop_2
        globalMap["tLoop_2_CURRENT_VALUE"] = i
        # --- tPostgresqlInput tDBInput_5 (parameter)
        # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
        df_row4 = by_position(read_sql(f"""
SELECT
  *,
  ROW_NUMBER() OVER (ORDER BY `benefit_name` NULLS LAST) AS rwn2
FROM (
  SELECT DISTINCT
    LTRIM(RTRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1, LENGTH(`lookup`)))) AS `benefit_name`,
    SUBSTRING(`parameter`, 1, LOCATE('.', `parameter`) - 1) AS `schema_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) AS `table_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1 + LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))),
      LENGTH(`parameter`)
    ) AS `column_name`,
    `name`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'Benefit_Limit_Opted' AND `name` IN ('Policy.Opted', 'Policy.Limit')
) AS ab
WHERE
  `table_name` = 'MR_CONTRACT'
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'name', 'rwn2'])
        df_row4 = talend_schema(df_row4, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('name', 'String'), ('rwn2', 'Integer')])
        # --- tFilterRow tFilterRow_8
        _cond = F.coalesce((F.col("rwn2") == F.lit(context.rwn2)), F.lit(False))  # null comparisons are false, like Talend
        df_row5 = df_row4.filter(_cond)
        # --- tJavaRow tJavaRow_4
        _rows_out = []
        for _r in df_row5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
            input_row = row5 = _r.asDict()
            output_row = {}
            context.benefit_name = input_row['benefit_name']
            context.schema_name = input_row['schema_name']
            context.p_table_name = input_row['table_name']
            context.column_name = input_row['column_name']
            context.name = input_row['name']
            print(jstr(jconcat('benefit_name: ', context.benefit_name)))
            print(jstr(jconcat('schema_name: ', context.schema_name)))
            print(jstr(jconcat('table_name: ', context.p_table_name)))
            print(jstr(jconcat('column_name: ', context.column_name)))
            print(jstr(jconcat('name: ', context.name)))
            print(jstr(jconcat('rwn: ', context.rwn2)))
            _rows_out.append(tuple(output_row.get(c) for c in ['lookup', 'schema_name', 'table_name', 'column_name', 'name']))
        sj_tDBInput_6()  # COMPONENT_OK tJavaRow_4 -> tDBInput_6
        i += 1
    sj_tDBInput_7()  # SUBJOB_OK tLoop_2 -> tDBInput_7

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (MR_CONTRACT)
    # table context.schema_name.context.p_table_name: Unity Catalog name mapped at run time
    df_row6 = by_position(read_sql(f"""
SELECT
  LTRIM(RTRIM('{context.benefit_name}')) AS `benefit_name`,
  LTRIM(RTRIM('{context.schema_name}')) AS `schema_name`,
  LTRIM(RTRIM('{context.p_table_name}')) AS `table_name`,
  LTRIM(RTRIM('{context.column_name}')) AS `column_name`,
  CAST(`{context.column_name}` AS STRING) AS `M1`,
  '{context.name}',
  '' AS `key1`,
  CONCAT(COALESCE(`CONT_NO`, ''), COALESCE(LEFT(`CONT_YYMM`, 4), '')) AS `key2`
FROM {uc_table(context.schema_name, context.p_table_name, env)}
WHERE
  `{context.column_name}` IS NOT NULL
  AND `CONT_NO` LIKE '3%' /* and CONCAT(\"CONT_NO\",left(\"CONT_YYMM\",4)) in ('34578506202500') */ /* and \"CRT_DATE\" >='2019-01-01 00:00:00' */ /* limit 50 */
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'M1', 'name', 'key1', 'key2'])
    df_row6 = talend_schema(df_row6, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('M1', 'String'), ('name', 'String'), ('key1', 'String'), ('key2', 'String')])
    # --- tPostgresqlOutput tDBOutput_2 (policy_benefit_limit_temp)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.issuance_temp_table_name1}"
    _res = write_delta(df_row6.select(F.col("benefit_name").alias("benefit_name"), F.col("schema_name").alias("schema_name"), F.col("table_name").alias("table_name"), F.col("column_name").alias("column_name"), F.col("M1").alias("M1"), F.col("name").alias("name"), F.col("key1").alias("key1"), F.col("key2").alias("key2")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    sj_tJava_6()  # COMPONENT_OK tDBOutput_2 -> tJava_6

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    context.rwn2 = (context.rwn2 + 1)

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    context.rwn = (context.rwn + 1)

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (policy_product)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
    df_row8 = by_position(read_sql(f"""
SELECT
  pm.`Product_name`,
  pp.`policy_number`,
  COALESCE(pp.application_id, ''),
  pa.`benefit_name`,
  CASE
    WHEN pa.`name` = 'Policy.Limit' AND bt.`M1` LIKE 'N%'
    THEN '0'
    WHEN pa.`name` = 'Policy.Limit'
    THEN bt.`M1`
    ELSE NULL
  END AS `limit`,
  CASE WHEN pa.`name` = 'Policy.Opted' THEN bt.`M1` ELSE NULL END AS `opted`,
  pp.create_datetime_src,
  pp.upd_datetime_src,
  pp.replicationdatetime
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS pp
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.product_master_v2 AS pm
  ON UPPER(TRIM(pp.`product_code`)) = UPPER(TRIM(pm.`product_code`))
LEFT JOIN (
  SELECT
    LTRIM(RTRIM(SUBSTRING(`lookup`, 1, LOCATE('-', `lookup`) - 1))) AS `product_name`,
    LTRIM(RTRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1, LENGTH(`lookup`)))) AS `benefit_name`,
    SUBSTRING(`parameter`, 1, LOCATE('.', `parameter`) - 1) AS `schema_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) AS `table_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1 + LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))),
      LENGTH(`parameter`)
    ) AS `column_name`,
    `name`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'Benefit_Limit_Opted'
    AND `name` IN ('Policy.Opted', 'Policy.Limit')
    AND SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) = 'BT_PLAN'
) AS pa
  ON UPPER(TRIM(pm.`Product_name`)) = UPPER(TRIM(pa.`product_name`))
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.issuance_temp_table_name1}` AS bt
  ON pp.`plan_id` = bt.`key1`
  AND bt.`table_name` = 'BT_PLAN'
  AND UPPER(TRIM(pa.`benefit_name`)) = UPPER(TRIM(bt.`benefit_name`))
  AND pa.`column_name` = bt.`column_name`
WHERE
  pp.`source_application` = 'maximus'
  AND pp.policy_number LIKE '3%' /* and pp.\"create_datetime_src\"<'2021-04-01 00:00:00' */ /* and pp.\"create_datetime_src\">='2021-04-01 00:00:00' */ /* and pp.policy_number='34578506202500' */ /* and pp.\"create_datetime_src\"<'2023-04-01 00:00:00' */ /* and pp.\"create_datetime_src\"<'2023-01-01 00:00:00' */ /* and pp.\"policy_number\"='34242811202400' */
"""), ['Product_name', 'policy_number', 'application_id', 'benefit_name', 'limit', 'opted', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime'])
    df_row8 = talend_schema(df_row8, [('Product_name', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('benefit_name', 'String'), ('limit', 'String'), ('opted', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date')])
    # --- tPostgresqlInput tDBInput_8 (policy_product)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
    df_row10 = by_position(read_sql(f"""
SELECT
  pm.`Product_name`,
  pp.`policy_number`,
  COALESCE(pp.application_id, ''),
  pa.`benefit_name`,
  CASE
    WHEN pa.`name` = 'Policy.Limit' AND bt.`M1` LIKE 'N%'
    THEN '0'
    WHEN pa.`name` = 'Policy.Limit'
    THEN bt.`M1`
    ELSE NULL
  END AS `limit`,
  CASE WHEN pa.`name` = 'Policy.Opted' THEN bt.`M1` ELSE NULL END AS `opted`,
  pp.create_datetime_src,
  pp.upd_datetime_src,
  pp.replicationdatetime
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS pp
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.product_master_v2 AS pm
  ON UPPER(TRIM(pp.`product_code`)) = UPPER(TRIM(pm.`product_code`))
LEFT JOIN (
  SELECT
    LTRIM(RTRIM(SUBSTRING(`lookup`, 1, LOCATE('-', `lookup`) - 1))) AS `product_name`,
    LTRIM(RTRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1, LENGTH(`lookup`)))) AS `benefit_name`,
    SUBSTRING(`parameter`, 1, LOCATE('.', `parameter`) - 1) AS `schema_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) AS `table_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1 + LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))),
      LENGTH(`parameter`)
    ) AS `column_name`,
    `name`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'Benefit_Limit_Opted'
    AND `name` IN ('Policy.Opted', 'Policy.Limit')
    AND SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) = 'MR_CONTRACT'
) AS pa
  ON UPPER(TRIM(pm.`Product_name`)) = UPPER(TRIM(pa.`product_name`))
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.issuance_temp_table_name1}` AS bt
  ON LEFT(pp.`policy_number`, 12) = bt.`key2`
  AND bt.`table_name` = 'MR_CONTRACT'
  AND UPPER(TRIM(pa.`benefit_name`)) = UPPER(TRIM(bt.`benefit_name`))
  AND pa.`column_name` = bt.`column_name`
WHERE
  pp.`source_application` = 'maximus' /* and pp.\"create_datetime_src\"<'2021-04-01 00:00:00' */ /* and pp.\"create_datetime_src\">='2021-04-01 00:00:00' */
"""), ['Product_name', 'policy_number', 'application_id', 'benefit_name', 'limit', 'opted', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime'])
    df_row10 = talend_schema(df_row10, [('Product_name', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('benefit_name', 'String'), ('limit', 'String'), ('opted', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date')])
    # --- tUnite tUnite_1
    df_row11 = df_row8.select(['Product_name', 'policy_number', 'application_id', 'benefit_name', 'limit', 'opted', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime']).unionByName(df_row10.select(['Product_name', 'policy_number', 'application_id', 'benefit_name', 'limit', 'opted', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime']))
    # --- tAggregateRow tAggregateRow_1
    df_row12 = df_row11.groupBy(F.col("Product_name").alias("Product_name"), F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("benefit_name").alias("benefit_name")).agg(F.max("limit").alias("limit"), F.max("opted").alias("opted"), F.min("create_datetime_src").alias("create_datetime_src"), F.min("upd_datetime_src").alias("upd_datetime_src"), F.min("replicationdatetime").alias("replicationdatetime")).select(['Product_name', 'policy_number', 'application_id', 'benefit_name', 'limit', 'opted', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime'])
    # --- tMap tMap_1
    _m = df_row12.alias('row12')
    df_out1 = _m.select(
    F.col("row12.Product_name").alias('product_key'),
    F.col("row12.policy_number").alias('policy_number'),
    F.lit('N/A').alias('benefit_code'),
    F.col("row12.benefit_name").alias('benefit_name'),
    F.col("row12.opted").alias('benefit_opted_flag'),
    F.col("row12.limit").alias('benefit_limit'),
    F.col("row12.application_id").alias('application_id'),
    F.lit('N/A').alias('benefit_service_provider'),
    F.lit('Issuance').alias('processarea'),
    F.lit(context.source_system2).alias('source_application'),
    F.lit(None).alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row12.create_datetime_src").alias('create_datetime_src'),
    F.col("row12.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row12.replicationdatetime").alias('replicationdatetime'),
    concat_java(concat_java(F.col("row12.policy_number"), F.lit('-')), F.lit('Issuance')).alias('policy_application_key')
)
    # --- tPostgresqlOutput tDBOutput_4 (policy_benefit_limit)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("product_key").alias("product_key"), F.col("policy_number").alias("policy_number"), F.col("benefit_code").alias("benefit_code"), F.col("benefit_name").alias("benefit_name"), F.col("benefit_opted_flag").alias("benefit_opted_flag"), F.col("benefit_limit").alias("benefit_limit"), F.col("application_id").alias("application_id"), F.col("benefit_service_provider").alias("benefit_service_provider"), F.col("processarea").alias("processarea"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("policy_application_key").alias("policy_application_key")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_10 (policy_product)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row14 = by_position(read_sql(f"""
SELECT DISTINCT
  `plan_id`
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product
WHERE
  `product_code` IS NOT NULL
  AND `source_application` = 'maximus'
  AND policy_number LIKE '3%' /* and policy_number='34578506202500' */ /* and \"create_datetime_src\"<'2021-04-01 00:00:00' */ /* and \"create_datetime_src\">='2020-04-01 00:00:00' */
"""), ['plan_id'])
    df_row14 = talend_schema(df_row14, [('plan_id', 'String')])
    # --- tPostgresqlInput tDBInput_9 (BT_PLAN)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema2
    df_row13 = by_position(read_sql(f"""
SELECT
  `PLAN_ID`,
  `PLAN_DESC`,
  `EFF_DATE`,
  `PROD_TYPE`,
  `CLS_ID`,
  `BED_TYPE`,
  `CURRENCY`,
  `AREA_COVERAGE_ID`,
  `BASE_CTRY_CODE`,
  `UNIFIED_POL_COMPLY`,
  `MRECHARGE`,
  `MREFER_MAIN`,
  `MREFER_DEP`,
  `VIP_IND`,
  `CLAIM_TYPE`,
  `PLAN_LIMIT`,
  `PREAUTH_LIMIT`,
  `PROV_IND`,
  `SP_INSTRUCT`,
  `CRT_USER`,
  `CRT_DATE`,
  `UPD_USER`,
  `UPD_DATE`,
  `FAMILY_FLOATER_IND`,
  `CARD_TYPE`,
  `ADULT_COVERED`,
  `CHILD_COVERED`,
  `FLOATER_LIMIT`,
  `FAMILY_FLOATER_BILL_IND`,
  `WAIVE_SPEC_WAIT_PERIOD_IND`,
  `NO_CLAIM_WAIT_PERIOD`,
  `PREEXIST_WAIT_PERIOD`,
  `LINE_OF_BUSINESS`,
  `GL_PRODUCT`,
  `BEN_ANNUM_IND`,
  `GTRM_FLOATER_CAP`,
  `CORP_FLOATER_OPTION`,
  `PLAN_TYPE`,
  `GTRM_FLOATER_CAP_PER_MEMBER`,
  `PRORATE_LIMIT`,
  `MIN_DURATION`,
  `MAX_DURATION`,
  `PA_LIMIT`,
  `CI_LIMIT`,
  `HCB_LIMIT`,
  `FLOATER_RELATION`,
  `CF_FACTOR`,
  `TERRORISM_LOADING`,
  `GROUP_DISCOUNT`,
  `AOY_LIMIT_DISCOUNT`,
  `EXP_ADJUSTMENT`,
  `SPECIFIC_COND_FTR`,
  `REDUCE_COPAY`,
  `REDUCE_COPAY_PERC`,
  `VER_NUM`,
  `ELIMINATION_PERIOD`,
  `TERRORISM_COVER`,
  `PRE_POST_CLM_DETAIL`,
  `PRE_POST_CLM_MIN_DAYS`,
  `PRE_POST_CLM_MAX_DAYS`,
  `PLAN_OPTION`,
  `INCLUDING_USA_CANADA`,
  `DEDUCT_AMOUNT`,
  `CO_PAY`,
  `MATERNITY`,
  `ZONE`,
  `HOSPITAL_CASH`,
  `VARIANT`,
  `BANK_NAME`,
  `S_EXCL_WAIT_PERIOD`,
  `CI_WAITING_PERIOD`,
  `PARENT_COVERED`,
  `GHI_CI_LIMIT`,
  `AH`,
  `TTD`,
  `CI_OPTION`,
  `TTD_LIMIT`,
  `AH_LIMIT`,
  `GCC_PLAN_FLAG`,
  `PA_COVERED`,
  `RENEWAL_PLAN_ID`,
  `APPLICABLE_FLAG`,
  `B2B2C_FLAG`,
  `ROOM_MODIFIED_FLAG`,
  `CI_COVERED`,
  `E_CONSULTANCY`,
  `EFF_MEMBER`,
  `OPTIONAL_COPAY`,
  `PREMIUM_WAIVER_OPTED`,
  `IS_LIMIT_POLICY_LEVEL`,
  `RATE_MECHANISM`,
  `COVER_TYPE`,
  `ADULT2_SI`,
  `ADULT1_EARNSTATUS`,
  `ADULT2_EARNSTATUS`,
  `AD_SPO`,
  `ACUTE_CARE_OPTED`,
  `ACUTE_CARE_LIMIT`,
  `DM_RIDER_OPTED`,
  `PPN`,
  `PLAN_TYPE_1`,
  `SEGMENT`,
  `FAST_FORWARD`,
  `FUTURE_READY`,
  `MAAGIC_SI`,
  `TREATMENT_OUTSIDE_INDIA`,
  `REPLICATIONDATETIME`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN
"""), ['PLAN_ID', 'PLAN_DESC', 'EFF_DATE', 'PROD_TYPE', 'CLS_ID', 'BED_TYPE', 'CURRENCY', 'AREA_COVERAGE_ID', 'BASE_CTRY_CODE', 'UNIFIED_POL_COMPLY', 'MRECHARGE', 'MREFER_MAIN', 'MREFER_DEP', 'VIP_IND', 'CLAIM_TYPE', 'PLAN_LIMIT', 'PREAUTH_LIMIT', 'PROV_IND', 'SP_INSTRUCT', 'CRT_USER', 'CRT_DATE', 'UPD_USER', 'UPD_DATE', 'FAMILY_FLOATER_IND', 'CARD_TYPE', 'ADULT_COVERED', 'CHILD_COVERED', 'FLOATER_LIMIT', 'FAMILY_FLOATER_BILL_IND', 'WAIVE_SPEC_WAIT_PERIOD_IND', 'NO_CLAIM_WAIT_PERIOD', 'PREEXIST_WAIT_PERIOD', 'LINE_OF_BUSINESS', 'GL_PRODUCT', 'BEN_ANNUM_IND', 'GTRM_FLOATER_CAP', 'CORP_FLOATER_OPTION', 'PLAN_TYPE', 'GTRM_FLOATER_CAP_PER_MEMBER', 'PRORATE_LIMIT', 'MIN_DURATION', 'MAX_DURATION', 'PA_LIMIT', 'CI_LIMIT', 'HCB_LIMIT', 'FLOATER_RELATION', 'CF_FACTOR', 'TERRORISM_LOADING', 'GROUP_DISCOUNT', 'AOY_LIMIT_DISCOUNT', 'EXP_ADJUSTMENT', 'SPECIFIC_COND_FTR', 'REDUCE_COPAY', 'REDUCE_COPAY_PERC', 'VER_NUM', 'ELIMINATION_PERIOD', 'TERRORISM_COVER', 'PRE_POST_CLM_DETAIL', 'PRE_POST_CLM_MIN_DAYS', 'PRE_POST_CLM_MAX_DAYS', 'PLAN_OPTION', 'INCLUDING_USA_CANADA', 'DEDUCT_AMOUNT', 'CO_PAY', 'MATERNITY', 'ZONE', 'HOSPITAL_CASH', 'VARIANT', 'BANK_NAME', 'S_EXCL_WAIT_PERIOD', 'CI_WAITING_PERIOD', 'PARENT_COVERED', 'GHI_CI_LIMIT', 'AH', 'TTD', 'CI_OPTION', 'TTD_LIMIT', 'AH_LIMIT', 'GCC_PLAN_FLAG', 'PA_COVERED', 'RENEWAL_PLAN_ID', 'APPLICABLE_FLAG', 'B2B2C_FLAG', 'ROOM_MODIFIED_FLAG', 'CI_COVERED', 'E_CONSULTANCY', 'EFF_MEMBER', 'OPTIONAL_COPAY', 'PREMIUM_WAIVER_OPTED', 'IS_LIMIT_POLICY_LEVEL', 'RATE_MECHANISM', 'COVER_TYPE', 'ADULT2_SI', 'ADULT1_EARNSTATUS', 'ADULT2_EARNSTATUS', 'AD_SPO', 'ACUTE_CARE_OPTED', 'ACUTE_CARE_LIMIT', 'DM_RIDER_OPTED', 'PPN', 'PLAN_TYPE_1', 'SEGMENT', 'FAST_FORWARD', 'FUTURE_READY', 'MAAGIC_SI', 'TREATMENT_OUTSIDE_INDIA', 'REPLICATIONDATETIME'])
    df_row13 = talend_schema(df_row13, [('PLAN_ID', 'String'), ('PLAN_DESC', 'String'), ('EFF_DATE', 'Date'), ('PROD_TYPE', 'String'), ('CLS_ID', 'Integer'), ('BED_TYPE', 'String'), ('CURRENCY', 'String'), ('AREA_COVERAGE_ID', 'String'), ('BASE_CTRY_CODE', 'String'), ('UNIFIED_POL_COMPLY', 'String'), ('MRECHARGE', 'String'), ('MREFER_MAIN', 'String'), ('MREFER_DEP', 'String'), ('VIP_IND', 'String'), ('CLAIM_TYPE', 'String'), ('PLAN_LIMIT', 'BigDecimal'), ('PREAUTH_LIMIT', 'BigDecimal'), ('PROV_IND', 'String'), ('SP_INSTRUCT', 'String'), ('CRT_USER', 'String'), ('CRT_DATE', 'Date'), ('UPD_USER', 'String'), ('UPD_DATE', 'Date'), ('FAMILY_FLOATER_IND', 'String'), ('CARD_TYPE', 'String'), ('ADULT_COVERED', 'Short'), ('CHILD_COVERED', 'Short'), ('FLOATER_LIMIT', 'BigDecimal'), ('FAMILY_FLOATER_BILL_IND', 'String'), ('WAIVE_SPEC_WAIT_PERIOD_IND', 'String'), ('NO_CLAIM_WAIT_PERIOD', 'Short'), ('PREEXIST_WAIT_PERIOD', 'Short'), ('LINE_OF_BUSINESS', 'String'), ('GL_PRODUCT', 'String'), ('BEN_ANNUM_IND', 'String'), ('GTRM_FLOATER_CAP', 'BigDecimal'), ('CORP_FLOATER_OPTION', 'BigDecimal'), ('PLAN_TYPE', 'String'), ('GTRM_FLOATER_CAP_PER_MEMBER', 'String'), ('PRORATE_LIMIT', 'String'), ('MIN_DURATION', 'Integer'), ('MAX_DURATION', 'Integer'), ('PA_LIMIT', 'BigDecimal'), ('CI_LIMIT', 'BigDecimal'), ('HCB_LIMIT', 'BigDecimal'), ('FLOATER_RELATION', 'String'), ('CF_FACTOR', 'BigDecimal'), ('TERRORISM_LOADING', 'BigDecimal'), ('GROUP_DISCOUNT', 'BigDecimal'), ('AOY_LIMIT_DISCOUNT', 'BigDecimal'), ('EXP_ADJUSTMENT', 'BigDecimal'), ('SPECIFIC_COND_FTR', 'BigDecimal'), ('REDUCE_COPAY', 'String'), ('REDUCE_COPAY_PERC', 'BigDecimal'), ('VER_NUM', 'String'), ('ELIMINATION_PERIOD', 'String'), ('TERRORISM_COVER', 'String'), ('PRE_POST_CLM_DETAIL', 'String'), ('PRE_POST_CLM_MIN_DAYS', 'Short'), ('PRE_POST_CLM_MAX_DAYS', 'Short'), ('PLAN_OPTION', 'BigDecimal'), ('INCLUDING_USA_CANADA', 'String'), ('DEDUCT_AMOUNT', 'BigDecimal'), ('CO_PAY', 'BigDecimal'), ('MATERNITY', 'String'), ('ZONE', 'String'), ('HOSPITAL_CASH', 'String'), ('VARIANT', 'BigDecimal'), ('BANK_NAME', 'String'), ('S_EXCL_WAIT_PERIOD', 'BigDecimal'), ('CI_WAITING_PERIOD', 'String'), ('PARENT_COVERED', 'Short'), ('GHI_CI_LIMIT', 'BigDecimal'), ('AH', 'String'), ('TTD', 'String'), ('CI_OPTION', 'String'), ('TTD_LIMIT', 'BigDecimal'), ('AH_LIMIT', 'BigDecimal'), ('GCC_PLAN_FLAG', 'String'), ('PA_COVERED', 'BigDecimal'), ('RENEWAL_PLAN_ID', 'String'), ('APPLICABLE_FLAG', 'String'), ('B2B2C_FLAG', 'String'), ('ROOM_MODIFIED_FLAG', 'String'), ('CI_COVERED', 'BigDecimal'), ('E_CONSULTANCY', 'String'), ('EFF_MEMBER', 'String'), ('OPTIONAL_COPAY', 'BigDecimal'), ('PREMIUM_WAIVER_OPTED', 'String'), ('IS_LIMIT_POLICY_LEVEL', 'String'), ('RATE_MECHANISM', 'String'), ('COVER_TYPE', 'String'), ('ADULT2_SI', 'BigDecimal'), ('ADULT1_EARNSTATUS', 'String'), ('ADULT2_EARNSTATUS', 'String'), ('AD_SPO', 'String'), ('ACUTE_CARE_OPTED', 'String'), ('ACUTE_CARE_LIMIT', 'BigDecimal'), ('DM_RIDER_OPTED', 'String'), ('PPN', 'String'), ('PLAN_TYPE_1', 'String'), ('SEGMENT', 'String'), ('FAST_FORWARD', 'String'), ('FUTURE_READY', 'String'), ('MAAGIC_SI', 'BigDecimal'), ('TREATMENT_OUTSIDE_INDIA', 'String'), ('REPLICATIONDATETIME', 'Date')])
    # --- tMap tMap_2
    _m = df_row13.alias('row13')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['plan_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.PLAN_ID")).eqNullSafe(F.col("row14.plan_id")), 'inner')
    df_out3 = _m.select(
    F.col("row13.PLAN_ID").alias('PLAN_ID'),
    F.col("row13.PLAN_DESC").alias('PLAN_DESC'),
    F.col("row13.EFF_DATE").alias('EFF_DATE'),
    F.col("row13.PROD_TYPE").alias('PROD_TYPE'),
    F.col("row13.CLS_ID").alias('CLS_ID'),
    F.col("row13.BED_TYPE").alias('BED_TYPE'),
    F.col("row13.CURRENCY").alias('CURRENCY'),
    F.col("row13.AREA_COVERAGE_ID").alias('AREA_COVERAGE_ID'),
    F.col("row13.BASE_CTRY_CODE").alias('BASE_CTRY_CODE'),
    F.col("row13.UNIFIED_POL_COMPLY").alias('UNIFIED_POL_COMPLY'),
    F.col("row13.MRECHARGE").alias('MRECHARGE'),
    F.col("row13.MREFER_MAIN").alias('MREFER_MAIN'),
    F.col("row13.MREFER_DEP").alias('MREFER_DEP'),
    F.col("row13.VIP_IND").alias('VIP_IND'),
    F.col("row13.CLAIM_TYPE").alias('CLAIM_TYPE'),
    F.col("row13.PLAN_LIMIT").alias('PLAN_LIMIT'),
    F.col("row13.PREAUTH_LIMIT").alias('PREAUTH_LIMIT'),
    F.col("row13.PROV_IND").alias('PROV_IND'),
    F.col("row13.SP_INSTRUCT").alias('SP_INSTRUCT'),
    F.col("row13.CRT_USER").alias('CRT_USER'),
    F.col("row13.CRT_DATE").alias('CRT_DATE'),
    F.col("row13.UPD_USER").alias('UPD_USER'),
    F.col("row13.UPD_DATE").alias('UPD_DATE'),
    F.col("row13.FAMILY_FLOATER_IND").alias('FAMILY_FLOATER_IND'),
    F.col("row13.CARD_TYPE").alias('CARD_TYPE'),
    F.col("row13.ADULT_COVERED").alias('ADULT_COVERED'),
    F.col("row13.CHILD_COVERED").alias('CHILD_COVERED'),
    F.col("row13.FLOATER_LIMIT").alias('FLOATER_LIMIT'),
    F.col("row13.FAMILY_FLOATER_BILL_IND").alias('FAMILY_FLOATER_BILL_IND'),
    F.col("row13.WAIVE_SPEC_WAIT_PERIOD_IND").alias('WAIVE_SPEC_WAIT_PERIOD_IND'),
    F.col("row13.NO_CLAIM_WAIT_PERIOD").alias('NO_CLAIM_WAIT_PERIOD'),
    F.col("row13.PREEXIST_WAIT_PERIOD").alias('PREEXIST_WAIT_PERIOD'),
    F.col("row13.LINE_OF_BUSINESS").alias('LINE_OF_BUSINESS'),
    F.col("row13.GL_PRODUCT").alias('GL_PRODUCT'),
    F.col("row13.BEN_ANNUM_IND").alias('BEN_ANNUM_IND'),
    F.col("row13.GTRM_FLOATER_CAP").alias('GTRM_FLOATER_CAP'),
    F.col("row13.CORP_FLOATER_OPTION").alias('CORP_FLOATER_OPTION'),
    F.col("row13.PLAN_TYPE").alias('PLAN_TYPE'),
    F.col("row13.GTRM_FLOATER_CAP_PER_MEMBER").alias('GTRM_FLOATER_CAP_PER_MEMBER'),
    F.col("row13.PRORATE_LIMIT").alias('PRORATE_LIMIT'),
    F.col("row13.MIN_DURATION").alias('MIN_DURATION'),
    F.col("row13.MAX_DURATION").alias('MAX_DURATION'),
    F.col("row13.PA_LIMIT").alias('PA_LIMIT'),
    F.col("row13.CI_LIMIT").alias('CI_LIMIT'),
    F.col("row13.HCB_LIMIT").alias('HCB_LIMIT'),
    F.col("row13.FLOATER_RELATION").alias('FLOATER_RELATION'),
    F.col("row13.CF_FACTOR").alias('CF_FACTOR'),
    F.col("row13.TERRORISM_LOADING").alias('TERRORISM_LOADING'),
    F.col("row13.GROUP_DISCOUNT").alias('GROUP_DISCOUNT'),
    F.col("row13.AOY_LIMIT_DISCOUNT").alias('AOY_LIMIT_DISCOUNT'),
    F.col("row13.EXP_ADJUSTMENT").alias('EXP_ADJUSTMENT'),
    F.col("row13.SPECIFIC_COND_FTR").alias('SPECIFIC_COND_FTR'),
    F.col("row13.REDUCE_COPAY").alias('REDUCE_COPAY'),
    F.col("row13.REDUCE_COPAY_PERC").alias('REDUCE_COPAY_PERC'),
    F.col("row13.VER_NUM").alias('VER_NUM'),
    F.col("row13.ELIMINATION_PERIOD").alias('ELIMINATION_PERIOD'),
    F.col("row13.TERRORISM_COVER").alias('TERRORISM_COVER'),
    F.col("row13.PRE_POST_CLM_DETAIL").alias('PRE_POST_CLM_DETAIL'),
    F.col("row13.PRE_POST_CLM_MIN_DAYS").alias('PRE_POST_CLM_MIN_DAYS'),
    F.col("row13.PRE_POST_CLM_MAX_DAYS").alias('PRE_POST_CLM_MAX_DAYS'),
    F.col("row13.PLAN_OPTION").alias('PLAN_OPTION'),
    F.col("row13.INCLUDING_USA_CANADA").alias('INCLUDING_USA_CANADA'),
    F.col("row13.DEDUCT_AMOUNT").alias('DEDUCT_AMOUNT'),
    F.col("row13.CO_PAY").alias('CO_PAY'),
    F.col("row13.MATERNITY").alias('MATERNITY'),
    F.col("row13.ZONE").alias('ZONE'),
    F.col("row13.HOSPITAL_CASH").alias('HOSPITAL_CASH'),
    F.col("row13.VARIANT").alias('VARIANT'),
    F.col("row13.BANK_NAME").alias('BANK_NAME'),
    F.col("row13.S_EXCL_WAIT_PERIOD").alias('S_EXCL_WAIT_PERIOD'),
    F.col("row13.CI_WAITING_PERIOD").alias('CI_WAITING_PERIOD'),
    F.col("row13.PARENT_COVERED").alias('PARENT_COVERED'),
    F.col("row13.GHI_CI_LIMIT").alias('GHI_CI_LIMIT'),
    F.col("row13.AH").alias('AH'),
    F.col("row13.TTD").alias('TTD'),
    F.col("row13.CI_OPTION").alias('CI_OPTION'),
    F.col("row13.TTD_LIMIT").alias('TTD_LIMIT'),
    F.col("row13.AH_LIMIT").alias('AH_LIMIT'),
    F.col("row13.GCC_PLAN_FLAG").alias('GCC_PLAN_FLAG'),
    F.col("row13.PA_COVERED").alias('PA_COVERED'),
    F.col("row13.RENEWAL_PLAN_ID").alias('RENEWAL_PLAN_ID'),
    F.col("row13.APPLICABLE_FLAG").alias('APPLICABLE_FLAG'),
    F.col("row13.B2B2C_FLAG").alias('B2B2C_FLAG'),
    F.col("row13.ROOM_MODIFIED_FLAG").alias('ROOM_MODIFIED_FLAG'),
    F.col("row13.CI_COVERED").alias('CI_COVERED'),
    F.col("row13.E_CONSULTANCY").alias('E_CONSULTANCY'),
    F.col("row13.EFF_MEMBER").alias('EFF_MEMBER'),
    F.col("row13.OPTIONAL_COPAY").alias('OPTIONAL_COPAY'),
    F.col("row13.PREMIUM_WAIVER_OPTED").alias('PREMIUM_WAIVER_OPTED'),
    F.col("row13.IS_LIMIT_POLICY_LEVEL").alias('IS_LIMIT_POLICY_LEVEL'),
    F.col("row13.RATE_MECHANISM").alias('RATE_MECHANISM'),
    F.col("row13.COVER_TYPE").alias('COVER_TYPE'),
    F.col("row13.ADULT2_SI").alias('ADULT2_SI'),
    F.col("row13.ADULT1_EARNSTATUS").alias('ADULT1_EARNSTATUS'),
    F.col("row13.ADULT2_EARNSTATUS").alias('ADULT2_EARNSTATUS'),
    F.col("row13.AD_SPO").alias('AD_SPO'),
    F.col("row13.ACUTE_CARE_OPTED").alias('ACUTE_CARE_OPTED'),
    F.col("row13.ACUTE_CARE_LIMIT").alias('ACUTE_CARE_LIMIT'),
    F.col("row13.DM_RIDER_OPTED").alias('DM_RIDER_OPTED'),
    F.col("row13.PPN").alias('PPN'),
    F.col("row13.PLAN_TYPE_1").alias('PLAN_TYPE_1'),
    F.col("row13.SEGMENT").alias('SEGMENT'),
    F.col("row13.FAST_FORWARD").alias('FAST_FORWARD'),
    F.col("row13.FUTURE_READY").alias('FUTURE_READY'),
    F.col("row13.MAAGIC_SI").alias('MAAGIC_SI'),
    F.col("row13.TREATMENT_OUTSIDE_INDIA").alias('TREATMENT_OUTSIDE_INDIA'),
    F.col("row13.REPLICATIONDATETIME").alias('REPLICATIONDATETIME')
)
    # --- tPostgresqlOutput tDBOutput_3 (policy_benefit_temp2)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.issuance_temp_table_name2}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out3.select(F.col("PLAN_ID").alias("PLAN_ID"), F.col("PLAN_DESC").alias("PLAN_DESC"), F.col("EFF_DATE").alias("EFF_DATE"), F.col("PROD_TYPE").alias("PROD_TYPE"), F.col("CLS_ID").alias("CLS_ID"), F.col("BED_TYPE").alias("BED_TYPE"), F.col("CURRENCY").alias("CURRENCY"), F.col("AREA_COVERAGE_ID").alias("AREA_COVERAGE_ID"), F.col("BASE_CTRY_CODE").alias("BASE_CTRY_CODE"), F.col("UNIFIED_POL_COMPLY").alias("UNIFIED_POL_COMPLY"), F.col("MRECHARGE").alias("MRECHARGE"), F.col("MREFER_MAIN").alias("MREFER_MAIN"), F.col("MREFER_DEP").alias("MREFER_DEP"), F.col("VIP_IND").alias("VIP_IND"), F.col("CLAIM_TYPE").alias("CLAIM_TYPE"), F.col("PLAN_LIMIT").alias("PLAN_LIMIT"), F.col("PREAUTH_LIMIT").alias("PREAUTH_LIMIT"), F.col("PROV_IND").alias("PROV_IND"), F.col("SP_INSTRUCT").alias("SP_INSTRUCT"), F.col("CRT_USER").alias("CRT_USER"), F.col("CRT_DATE").alias("CRT_DATE"), F.col("UPD_USER").alias("UPD_USER"), F.col("UPD_DATE").alias("UPD_DATE"), F.col("FAMILY_FLOATER_IND").alias("FAMILY_FLOATER_IND"), F.col("CARD_TYPE").alias("CARD_TYPE"), F.col("ADULT_COVERED").alias("ADULT_COVERED"), F.col("CHILD_COVERED").alias("CHILD_COVERED"), F.col("FLOATER_LIMIT").alias("FLOATER_LIMIT"), F.col("FAMILY_FLOATER_BILL_IND").alias("FAMILY_FLOATER_BILL_IND"), F.col("WAIVE_SPEC_WAIT_PERIOD_IND").alias("WAIVE_SPEC_WAIT_PERIOD_IND"), F.col("NO_CLAIM_WAIT_PERIOD").alias("NO_CLAIM_WAIT_PERIOD"), F.col("PREEXIST_WAIT_PERIOD").alias("PREEXIST_WAIT_PERIOD"), F.col("LINE_OF_BUSINESS").alias("LINE_OF_BUSINESS"), F.col("GL_PRODUCT").alias("GL_PRODUCT"), F.col("BEN_ANNUM_IND").alias("BEN_ANNUM_IND"), F.col("GTRM_FLOATER_CAP").alias("GTRM_FLOATER_CAP"), F.col("CORP_FLOATER_OPTION").alias("CORP_FLOATER_OPTION"), F.col("PLAN_TYPE").alias("PLAN_TYPE"), F.col("GTRM_FLOATER_CAP_PER_MEMBER").alias("GTRM_FLOATER_CAP_PER_MEMBER"), F.col("PRORATE_LIMIT").alias("PRORATE_LIMIT"), F.col("MIN_DURATION").alias("MIN_DURATION"), F.col("MAX_DURATION").alias("MAX_DURATION"), F.col("PA_LIMIT").alias("PA_LIMIT"), F.col("CI_LIMIT").alias("CI_LIMIT"), F.col("HCB_LIMIT").alias("HCB_LIMIT"), F.col("FLOATER_RELATION").alias("FLOATER_RELATION"), F.col("CF_FACTOR").alias("CF_FACTOR"), F.col("TERRORISM_LOADING").alias("TERRORISM_LOADING"), F.col("GROUP_DISCOUNT").alias("GROUP_DISCOUNT"), F.col("AOY_LIMIT_DISCOUNT").alias("AOY_LIMIT_DISCOUNT"), F.col("EXP_ADJUSTMENT").alias("EXP_ADJUSTMENT"), F.col("SPECIFIC_COND_FTR").alias("SPECIFIC_COND_FTR"), F.col("REDUCE_COPAY").alias("REDUCE_COPAY"), F.col("REDUCE_COPAY_PERC").alias("REDUCE_COPAY_PERC"), F.col("VER_NUM").alias("VER_NUM"), F.col("ELIMINATION_PERIOD").alias("ELIMINATION_PERIOD"), F.col("TERRORISM_COVER").alias("TERRORISM_COVER"), F.col("PRE_POST_CLM_DETAIL").alias("PRE_POST_CLM_DETAIL"), F.col("PRE_POST_CLM_MIN_DAYS").alias("PRE_POST_CLM_MIN_DAYS"), F.col("PRE_POST_CLM_MAX_DAYS").alias("PRE_POST_CLM_MAX_DAYS"), F.col("PLAN_OPTION").alias("PLAN_OPTION"), F.col("INCLUDING_USA_CANADA").alias("INCLUDING_USA_CANADA"), F.col("DEDUCT_AMOUNT").alias("DEDUCT_AMOUNT"), F.col("CO_PAY").alias("CO_PAY"), F.col("MATERNITY").alias("MATERNITY"), F.col("ZONE").alias("ZONE"), F.col("HOSPITAL_CASH").alias("HOSPITAL_CASH"), F.col("VARIANT").alias("VARIANT"), F.col("BANK_NAME").alias("BANK_NAME"), F.col("S_EXCL_WAIT_PERIOD").alias("S_EXCL_WAIT_PERIOD"), F.col("CI_WAITING_PERIOD").alias("CI_WAITING_PERIOD"), F.col("PARENT_COVERED").alias("PARENT_COVERED"), F.col("GHI_CI_LIMIT").alias("GHI_CI_LIMIT"), F.col("AH").alias("AH"), F.col("TTD").alias("TTD"), F.col("CI_OPTION").alias("CI_OPTION"), F.col("TTD_LIMIT").alias("TTD_LIMIT"), F.col("AH_LIMIT").alias("AH_LIMIT"), F.col("GCC_PLAN_FLAG").alias("GCC_PLAN_FLAG"), F.col("PA_COVERED").alias("PA_COVERED"), F.col("RENEWAL_PLAN_ID").alias("RENEWAL_PLAN_ID"), F.col("APPLICABLE_FLAG").alias("APPLICABLE_FLAG"), F.col("B2B2C_FLAG").alias("B2B2C_FLAG"), F.col("ROOM_MODIFIED_FLAG").alias("ROOM_MODIFIED_FLAG"), F.col("CI_COVERED").alias("CI_COVERED"), F.col("E_CONSULTANCY").alias("E_CONSULTANCY"), F.col("EFF_MEMBER").alias("EFF_MEMBER"), F.col("OPTIONAL_COPAY").alias("OPTIONAL_COPAY"), F.col("PREMIUM_WAIVER_OPTED").alias("PREMIUM_WAIVER_OPTED"), F.col("IS_LIMIT_POLICY_LEVEL").alias("IS_LIMIT_POLICY_LEVEL"), F.col("RATE_MECHANISM").alias("RATE_MECHANISM"), F.col("COVER_TYPE").alias("COVER_TYPE"), F.col("ADULT2_SI").alias("ADULT2_SI"), F.col("ADULT1_EARNSTATUS").alias("ADULT1_EARNSTATUS"), F.col("ADULT2_EARNSTATUS").alias("ADULT2_EARNSTATUS"), F.col("AD_SPO").alias("AD_SPO"), F.col("ACUTE_CARE_OPTED").alias("ACUTE_CARE_OPTED"), F.col("ACUTE_CARE_LIMIT").alias("ACUTE_CARE_LIMIT"), F.col("DM_RIDER_OPTED").alias("DM_RIDER_OPTED"), F.col("PPN").alias("PPN"), F.col("PLAN_TYPE_1").alias("PLAN_TYPE_1"), F.col("SEGMENT").alias("SEGMENT"), F.col("FAST_FORWARD").alias("FAST_FORWARD"), F.col("FUTURE_READY").alias("FUTURE_READY"), F.col("MAAGIC_SI").alias("MAAGIC_SI"), F.col("TREATMENT_OUTSIDE_INDIA").alias("TREATMENT_OUTSIDE_INDIA"), F.col("REPLICATIONDATETIME").alias("REPLICATIONDATETIME")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    sj_tDBInput_1()  # SUBJOB_OK tDBInput_9 -> tDBInput_1

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_11()  # COMPONENT_OK tJava_7 -> tDBInput_11
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_11 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row15 = by_position(read_sql(f"""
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
) AS ab /* select '2026-02-14 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row15 = talend_schema(df_row15, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row15.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row15 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
            context.last_load_date3 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.addDate(input_row['last_load_date'], (-1), 'dd'))
            context.incrementalload = True
        else:
            context.last_load_date = None
            context.last_load_date3 = None
            context.incrementalload = False
        print(jstr(jconcat('last_load_date: ', context.last_load_date)))
        print(jstr(jconcat('Incremental Flag: ', context.incrementalload)))
        print(jstr(jconcat('last_load_date3: ', context.last_load_date3)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_1
    sj_tJava_9()  # SUBJOB_OK tJava_8 -> tJava_9

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row16 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ods_data_load_status"
    _res = write_delta(df_row16.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    if context.incrementalload:  # RunIf tJava_9 -> tJava_16
        sj_tJava_16()
    if (not context.incrementalload):  # RunIf tJava_9 -> tJava_10
        sj_tJava_10()
    sj_tJava_11()  # SUBJOB_OK tJava_9 -> tJava_11

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_9()  # COMPONENT_OK tJava_10 -> tDBInput_9
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_10 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_4_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tDBInput_12()  # COMPONENT_OK tJava_11 -> tDBInput_12
    sj_tDBClose_5()  # SUBJOB_OK tJava_11 -> tDBClose_5

def sj_tDBInput_12():
    """Talend subjob starting at tDBInput_12."""
    globalMap["__current_component"] = 'tDBInput_12'
    # --- tPostgresqlInput tDBInput_12 (policy_benefit_limit)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row17 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`upd_datetime_src`), '1900-01-01 00:00:00') AS last_load_date2
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  processarea = 'Issuance'
"""), ['last_load_date2'])
    df_row17 = talend_schema(df_row17, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row17.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row17 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_12 -> tFixedFlowInput_3
    sj_tJava_13()  # SUBJOB_OK tJava_12 -> tJava_13

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_13 -> tFixedFlowInput_2

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row18 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row18.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row19 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row19.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    sj_tDBRow_2()  # SUBJOB_OK tFixedFlowInput_3 -> tDBRow_2

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row20 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_3
    _m = df_row20.alias('row20')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row20.moment").alias('moment'),
    F.col("row20.pid").alias('pid'),
    F.col("row20.root_pid").alias('root_pid'),
    F.col("row20.father_pid").alias('father_pid'),
    F.col("row20.project").alias('project'),
    F.col("row20.job").alias('job'),
    F.col("row20.context").alias('context'),
    F.col("row20.priority").alias('priority'),
    F.col("row20.type").alias('type'),
    F.col("row20.origin").alias('origin'),
    F.col("row20.message").alias('message'),
    F.col("row20.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row20.moment").alias('moment'),
    F.col("row20.job").alias('job_name'),
    F.col("row20.message").alias('message'),
    F.col("row20.root_pid").alias('root_pid')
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
    # --- tJavaRow tJavaRow_7
    row20 = single_row(df_row20)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row20['message']
        job_name = row20['job']
        error_time = row20['moment']
        root_pid = row20['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row21 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_4
    for _r in df_row21.collect():  # Talend sends one mail per incoming row
        row21 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_16():
    """Talend subjob starting at tJava_16."""
    globalMap["__current_component"] = 'tJava_16'
    # --- tJava tJava_16
    pass  # Talend placeholder code
    sj_tDBInput_23()  # COMPONENT_OK tJava_16 -> tDBInput_23
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_16 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_13_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_13_NB_LINE_UPDATED')

def sj_tDBInput_13():
    """Talend subjob starting at tDBInput_13."""
    globalMap["__current_component"] = 'tDBInput_13'
    # --- tPostgresqlInput tDBInput_13 (BT_PLAN)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema2
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row22 = by_position(read_sql(f"""
SELECT
  `PLAN_ID`,
  `PLAN_DESC`,
  `EFF_DATE`,
  `PROD_TYPE`,
  `CLS_ID`,
  `BED_TYPE`,
  `CURRENCY`,
  `AREA_COVERAGE_ID`,
  `BASE_CTRY_CODE`,
  `UNIFIED_POL_COMPLY`,
  `MRECHARGE`,
  `MREFER_MAIN`,
  `MREFER_DEP`,
  `VIP_IND`,
  `CLAIM_TYPE`,
  `PLAN_LIMIT`,
  `PREAUTH_LIMIT`,
  `PROV_IND`,
  `SP_INSTRUCT`,
  `CRT_USER`,
  `CRT_DATE`,
  `UPD_USER`,
  `UPD_DATE`,
  `FAMILY_FLOATER_IND`,
  `CARD_TYPE`,
  `ADULT_COVERED`,
  `CHILD_COVERED`,
  `FLOATER_LIMIT`,
  `FAMILY_FLOATER_BILL_IND`,
  `WAIVE_SPEC_WAIT_PERIOD_IND`,
  `NO_CLAIM_WAIT_PERIOD`,
  `PREEXIST_WAIT_PERIOD`,
  `LINE_OF_BUSINESS`,
  `GL_PRODUCT`,
  `BEN_ANNUM_IND`,
  `GTRM_FLOATER_CAP`,
  `CORP_FLOATER_OPTION`,
  `PLAN_TYPE`,
  `GTRM_FLOATER_CAP_PER_MEMBER`,
  `PRORATE_LIMIT`,
  `MIN_DURATION`,
  `MAX_DURATION`,
  `PA_LIMIT`,
  `CI_LIMIT`,
  `HCB_LIMIT`,
  `FLOATER_RELATION`,
  `CF_FACTOR`,
  `TERRORISM_LOADING`,
  `GROUP_DISCOUNT`,
  `AOY_LIMIT_DISCOUNT`,
  `EXP_ADJUSTMENT`,
  `SPECIFIC_COND_FTR`,
  `REDUCE_COPAY`,
  `REDUCE_COPAY_PERC`,
  `VER_NUM`,
  `ELIMINATION_PERIOD`,
  `TERRORISM_COVER`,
  `PRE_POST_CLM_DETAIL`,
  `PRE_POST_CLM_MIN_DAYS`,
  `PRE_POST_CLM_MAX_DAYS`,
  `PLAN_OPTION`,
  `INCLUDING_USA_CANADA`,
  `DEDUCT_AMOUNT`,
  `CO_PAY`,
  `MATERNITY`,
  `ZONE`,
  `HOSPITAL_CASH`,
  `VARIANT`,
  `BANK_NAME`,
  `S_EXCL_WAIT_PERIOD`,
  `CI_WAITING_PERIOD`,
  `PARENT_COVERED`,
  `GHI_CI_LIMIT`,
  `AH`,
  `TTD`,
  `CI_OPTION`,
  `TTD_LIMIT`,
  `AH_LIMIT`,
  `GCC_PLAN_FLAG`,
  `PA_COVERED`,
  `RENEWAL_PLAN_ID`,
  `APPLICABLE_FLAG`,
  `B2B2C_FLAG`,
  `ROOM_MODIFIED_FLAG`,
  `CI_COVERED`,
  `E_CONSULTANCY`,
  `EFF_MEMBER`,
  `OPTIONAL_COPAY`,
  `PREMIUM_WAIVER_OPTED`,
  `IS_LIMIT_POLICY_LEVEL`,
  `RATE_MECHANISM`,
  `COVER_TYPE`,
  `ADULT2_SI`,
  `ADULT1_EARNSTATUS`,
  `ADULT2_EARNSTATUS`,
  `AD_SPO`,
  `ACUTE_CARE_OPTED`,
  `ACUTE_CARE_LIMIT`,
  `DM_RIDER_OPTED`,
  `PPN`,
  `PLAN_TYPE_1`,
  `SEGMENT`,
  `FAST_FORWARD`,
  `FUTURE_READY`,
  `MAAGIC_SI`,
  `TREATMENT_OUTSIDE_INDIA`,
  `REPLICATIONDATETIME`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN
WHERE
  `PLAN_ID` IN (
    SELECT DISTINCT
      plan_id
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.issuance_delta_table_name}`
  ) /* where \"PLAN_ID\"='5666571' */
"""), ['PLAN_ID', 'PLAN_DESC', 'EFF_DATE', 'PROD_TYPE', 'CLS_ID', 'BED_TYPE', 'CURRENCY', 'AREA_COVERAGE_ID', 'BASE_CTRY_CODE', 'UNIFIED_POL_COMPLY', 'MRECHARGE', 'MREFER_MAIN', 'MREFER_DEP', 'VIP_IND', 'CLAIM_TYPE', 'PLAN_LIMIT', 'PREAUTH_LIMIT', 'PROV_IND', 'SP_INSTRUCT', 'CRT_USER', 'CRT_DATE', 'UPD_USER', 'UPD_DATE', 'FAMILY_FLOATER_IND', 'CARD_TYPE', 'ADULT_COVERED', 'CHILD_COVERED', 'FLOATER_LIMIT', 'FAMILY_FLOATER_BILL_IND', 'WAIVE_SPEC_WAIT_PERIOD_IND', 'NO_CLAIM_WAIT_PERIOD', 'PREEXIST_WAIT_PERIOD', 'LINE_OF_BUSINESS', 'GL_PRODUCT', 'BEN_ANNUM_IND', 'GTRM_FLOATER_CAP', 'CORP_FLOATER_OPTION', 'PLAN_TYPE', 'GTRM_FLOATER_CAP_PER_MEMBER', 'PRORATE_LIMIT', 'MIN_DURATION', 'MAX_DURATION', 'PA_LIMIT', 'CI_LIMIT', 'HCB_LIMIT', 'FLOATER_RELATION', 'CF_FACTOR', 'TERRORISM_LOADING', 'GROUP_DISCOUNT', 'AOY_LIMIT_DISCOUNT', 'EXP_ADJUSTMENT', 'SPECIFIC_COND_FTR', 'REDUCE_COPAY', 'REDUCE_COPAY_PERC', 'VER_NUM', 'ELIMINATION_PERIOD', 'TERRORISM_COVER', 'PRE_POST_CLM_DETAIL', 'PRE_POST_CLM_MIN_DAYS', 'PRE_POST_CLM_MAX_DAYS', 'PLAN_OPTION', 'INCLUDING_USA_CANADA', 'DEDUCT_AMOUNT', 'CO_PAY', 'MATERNITY', 'ZONE', 'HOSPITAL_CASH', 'VARIANT', 'BANK_NAME', 'S_EXCL_WAIT_PERIOD', 'CI_WAITING_PERIOD', 'PARENT_COVERED', 'GHI_CI_LIMIT', 'AH', 'TTD', 'CI_OPTION', 'TTD_LIMIT', 'AH_LIMIT', 'GCC_PLAN_FLAG', 'PA_COVERED', 'RENEWAL_PLAN_ID', 'APPLICABLE_FLAG', 'B2B2C_FLAG', 'ROOM_MODIFIED_FLAG', 'CI_COVERED', 'E_CONSULTANCY', 'EFF_MEMBER', 'OPTIONAL_COPAY', 'PREMIUM_WAIVER_OPTED', 'IS_LIMIT_POLICY_LEVEL', 'RATE_MECHANISM', 'COVER_TYPE', 'ADULT2_SI', 'ADULT1_EARNSTATUS', 'ADULT2_EARNSTATUS', 'AD_SPO', 'ACUTE_CARE_OPTED', 'ACUTE_CARE_LIMIT', 'DM_RIDER_OPTED', 'PPN', 'PLAN_TYPE_1', 'SEGMENT', 'FAST_FORWARD', 'FUTURE_READY', 'MAAGIC_SI', 'TREATMENT_OUTSIDE_INDIA', 'REPLICATIONDATETIME'])
    df_row22 = talend_schema(df_row22, [('PLAN_ID', 'String'), ('PLAN_DESC', 'String'), ('EFF_DATE', 'Date'), ('PROD_TYPE', 'String'), ('CLS_ID', 'Integer'), ('BED_TYPE', 'String'), ('CURRENCY', 'String'), ('AREA_COVERAGE_ID', 'String'), ('BASE_CTRY_CODE', 'String'), ('UNIFIED_POL_COMPLY', 'String'), ('MRECHARGE', 'String'), ('MREFER_MAIN', 'String'), ('MREFER_DEP', 'String'), ('VIP_IND', 'String'), ('CLAIM_TYPE', 'String'), ('PLAN_LIMIT', 'BigDecimal'), ('PREAUTH_LIMIT', 'BigDecimal'), ('PROV_IND', 'String'), ('SP_INSTRUCT', 'String'), ('CRT_USER', 'String'), ('CRT_DATE', 'Date'), ('UPD_USER', 'String'), ('UPD_DATE', 'Date'), ('FAMILY_FLOATER_IND', 'String'), ('CARD_TYPE', 'String'), ('ADULT_COVERED', 'Short'), ('CHILD_COVERED', 'Short'), ('FLOATER_LIMIT', 'BigDecimal'), ('FAMILY_FLOATER_BILL_IND', 'String'), ('WAIVE_SPEC_WAIT_PERIOD_IND', 'String'), ('NO_CLAIM_WAIT_PERIOD', 'Short'), ('PREEXIST_WAIT_PERIOD', 'Short'), ('LINE_OF_BUSINESS', 'String'), ('GL_PRODUCT', 'String'), ('BEN_ANNUM_IND', 'String'), ('GTRM_FLOATER_CAP', 'BigDecimal'), ('CORP_FLOATER_OPTION', 'BigDecimal'), ('PLAN_TYPE', 'String'), ('GTRM_FLOATER_CAP_PER_MEMBER', 'String'), ('PRORATE_LIMIT', 'String'), ('MIN_DURATION', 'Integer'), ('MAX_DURATION', 'Integer'), ('PA_LIMIT', 'BigDecimal'), ('CI_LIMIT', 'BigDecimal'), ('HCB_LIMIT', 'BigDecimal'), ('FLOATER_RELATION', 'String'), ('CF_FACTOR', 'BigDecimal'), ('TERRORISM_LOADING', 'BigDecimal'), ('GROUP_DISCOUNT', 'BigDecimal'), ('AOY_LIMIT_DISCOUNT', 'BigDecimal'), ('EXP_ADJUSTMENT', 'BigDecimal'), ('SPECIFIC_COND_FTR', 'BigDecimal'), ('REDUCE_COPAY', 'String'), ('REDUCE_COPAY_PERC', 'BigDecimal'), ('VER_NUM', 'String'), ('ELIMINATION_PERIOD', 'String'), ('TERRORISM_COVER', 'String'), ('PRE_POST_CLM_DETAIL', 'String'), ('PRE_POST_CLM_MIN_DAYS', 'Short'), ('PRE_POST_CLM_MAX_DAYS', 'Short'), ('PLAN_OPTION', 'BigDecimal'), ('INCLUDING_USA_CANADA', 'String'), ('DEDUCT_AMOUNT', 'BigDecimal'), ('CO_PAY', 'BigDecimal'), ('MATERNITY', 'String'), ('ZONE', 'String'), ('HOSPITAL_CASH', 'String'), ('VARIANT', 'BigDecimal'), ('BANK_NAME', 'String'), ('S_EXCL_WAIT_PERIOD', 'BigDecimal'), ('CI_WAITING_PERIOD', 'String'), ('PARENT_COVERED', 'Short'), ('GHI_CI_LIMIT', 'BigDecimal'), ('AH', 'String'), ('TTD', 'String'), ('CI_OPTION', 'String'), ('TTD_LIMIT', 'BigDecimal'), ('AH_LIMIT', 'BigDecimal'), ('GCC_PLAN_FLAG', 'String'), ('PA_COVERED', 'BigDecimal'), ('RENEWAL_PLAN_ID', 'String'), ('APPLICABLE_FLAG', 'String'), ('B2B2C_FLAG', 'String'), ('ROOM_MODIFIED_FLAG', 'String'), ('CI_COVERED', 'BigDecimal'), ('E_CONSULTANCY', 'String'), ('EFF_MEMBER', 'String'), ('OPTIONAL_COPAY', 'BigDecimal'), ('PREMIUM_WAIVER_OPTED', 'String'), ('IS_LIMIT_POLICY_LEVEL', 'String'), ('RATE_MECHANISM', 'String'), ('COVER_TYPE', 'String'), ('ADULT2_SI', 'BigDecimal'), ('ADULT1_EARNSTATUS', 'String'), ('ADULT2_EARNSTATUS', 'String'), ('AD_SPO', 'String'), ('ACUTE_CARE_OPTED', 'String'), ('ACUTE_CARE_LIMIT', 'BigDecimal'), ('DM_RIDER_OPTED', 'String'), ('PPN', 'String'), ('PLAN_TYPE_1', 'String'), ('SEGMENT', 'String'), ('FAST_FORWARD', 'String'), ('FUTURE_READY', 'String'), ('MAAGIC_SI', 'BigDecimal'), ('TREATMENT_OUTSIDE_INDIA', 'String'), ('REPLICATIONDATETIME', 'Date')])
    # --- tMap tMap_4
    _m = df_row22.alias('row22')
    df_copyOfout3 = _m.select(
    F.col("row22.PLAN_ID").alias('PLAN_ID'),
    F.col("row22.PLAN_DESC").alias('PLAN_DESC'),
    F.col("row22.EFF_DATE").alias('EFF_DATE'),
    F.col("row22.PROD_TYPE").alias('PROD_TYPE'),
    F.col("row22.CLS_ID").alias('CLS_ID'),
    F.col("row22.BED_TYPE").alias('BED_TYPE'),
    F.col("row22.CURRENCY").alias('CURRENCY'),
    F.col("row22.AREA_COVERAGE_ID").alias('AREA_COVERAGE_ID'),
    F.col("row22.BASE_CTRY_CODE").alias('BASE_CTRY_CODE'),
    F.col("row22.UNIFIED_POL_COMPLY").alias('UNIFIED_POL_COMPLY'),
    F.col("row22.MRECHARGE").alias('MRECHARGE'),
    F.col("row22.MREFER_MAIN").alias('MREFER_MAIN'),
    F.col("row22.MREFER_DEP").alias('MREFER_DEP'),
    F.col("row22.VIP_IND").alias('VIP_IND'),
    F.col("row22.CLAIM_TYPE").alias('CLAIM_TYPE'),
    F.col("row22.PLAN_LIMIT").alias('PLAN_LIMIT'),
    F.col("row22.PREAUTH_LIMIT").alias('PREAUTH_LIMIT'),
    F.col("row22.PROV_IND").alias('PROV_IND'),
    F.col("row22.SP_INSTRUCT").alias('SP_INSTRUCT'),
    F.col("row22.CRT_USER").alias('CRT_USER'),
    F.col("row22.CRT_DATE").alias('CRT_DATE'),
    F.col("row22.UPD_USER").alias('UPD_USER'),
    F.col("row22.UPD_DATE").alias('UPD_DATE'),
    F.col("row22.FAMILY_FLOATER_IND").alias('FAMILY_FLOATER_IND'),
    F.col("row22.CARD_TYPE").alias('CARD_TYPE'),
    F.col("row22.ADULT_COVERED").alias('ADULT_COVERED'),
    F.col("row22.CHILD_COVERED").alias('CHILD_COVERED'),
    F.col("row22.FLOATER_LIMIT").alias('FLOATER_LIMIT'),
    F.col("row22.FAMILY_FLOATER_BILL_IND").alias('FAMILY_FLOATER_BILL_IND'),
    F.col("row22.WAIVE_SPEC_WAIT_PERIOD_IND").alias('WAIVE_SPEC_WAIT_PERIOD_IND'),
    F.col("row22.NO_CLAIM_WAIT_PERIOD").alias('NO_CLAIM_WAIT_PERIOD'),
    F.col("row22.PREEXIST_WAIT_PERIOD").alias('PREEXIST_WAIT_PERIOD'),
    F.col("row22.LINE_OF_BUSINESS").alias('LINE_OF_BUSINESS'),
    F.col("row22.GL_PRODUCT").alias('GL_PRODUCT'),
    F.col("row22.BEN_ANNUM_IND").alias('BEN_ANNUM_IND'),
    F.col("row22.GTRM_FLOATER_CAP").alias('GTRM_FLOATER_CAP'),
    F.col("row22.CORP_FLOATER_OPTION").alias('CORP_FLOATER_OPTION'),
    F.col("row22.PLAN_TYPE").alias('PLAN_TYPE'),
    F.col("row22.GTRM_FLOATER_CAP_PER_MEMBER").alias('GTRM_FLOATER_CAP_PER_MEMBER'),
    F.col("row22.PRORATE_LIMIT").alias('PRORATE_LIMIT'),
    F.col("row22.MIN_DURATION").alias('MIN_DURATION'),
    F.col("row22.MAX_DURATION").alias('MAX_DURATION'),
    F.col("row22.PA_LIMIT").alias('PA_LIMIT'),
    F.col("row22.CI_LIMIT").alias('CI_LIMIT'),
    F.col("row22.HCB_LIMIT").alias('HCB_LIMIT'),
    F.col("row22.FLOATER_RELATION").alias('FLOATER_RELATION'),
    F.col("row22.CF_FACTOR").alias('CF_FACTOR'),
    F.col("row22.TERRORISM_LOADING").alias('TERRORISM_LOADING'),
    F.col("row22.GROUP_DISCOUNT").alias('GROUP_DISCOUNT'),
    F.col("row22.AOY_LIMIT_DISCOUNT").alias('AOY_LIMIT_DISCOUNT'),
    F.col("row22.EXP_ADJUSTMENT").alias('EXP_ADJUSTMENT'),
    F.col("row22.SPECIFIC_COND_FTR").alias('SPECIFIC_COND_FTR'),
    F.col("row22.REDUCE_COPAY").alias('REDUCE_COPAY'),
    F.col("row22.REDUCE_COPAY_PERC").alias('REDUCE_COPAY_PERC'),
    F.col("row22.VER_NUM").alias('VER_NUM'),
    F.col("row22.ELIMINATION_PERIOD").alias('ELIMINATION_PERIOD'),
    F.col("row22.TERRORISM_COVER").alias('TERRORISM_COVER'),
    F.col("row22.PRE_POST_CLM_DETAIL").alias('PRE_POST_CLM_DETAIL'),
    F.col("row22.PRE_POST_CLM_MIN_DAYS").alias('PRE_POST_CLM_MIN_DAYS'),
    F.col("row22.PRE_POST_CLM_MAX_DAYS").alias('PRE_POST_CLM_MAX_DAYS'),
    F.col("row22.PLAN_OPTION").alias('PLAN_OPTION'),
    F.col("row22.INCLUDING_USA_CANADA").alias('INCLUDING_USA_CANADA'),
    F.col("row22.DEDUCT_AMOUNT").alias('DEDUCT_AMOUNT'),
    F.col("row22.CO_PAY").alias('CO_PAY'),
    F.col("row22.MATERNITY").alias('MATERNITY'),
    F.col("row22.ZONE").alias('ZONE'),
    F.col("row22.HOSPITAL_CASH").alias('HOSPITAL_CASH'),
    F.col("row22.VARIANT").alias('VARIANT'),
    F.col("row22.BANK_NAME").alias('BANK_NAME'),
    F.col("row22.S_EXCL_WAIT_PERIOD").alias('S_EXCL_WAIT_PERIOD'),
    F.col("row22.CI_WAITING_PERIOD").alias('CI_WAITING_PERIOD'),
    F.col("row22.PARENT_COVERED").alias('PARENT_COVERED'),
    F.col("row22.GHI_CI_LIMIT").alias('GHI_CI_LIMIT'),
    F.col("row22.AH").alias('AH'),
    F.col("row22.TTD").alias('TTD'),
    F.col("row22.CI_OPTION").alias('CI_OPTION'),
    F.col("row22.TTD_LIMIT").alias('TTD_LIMIT'),
    F.col("row22.AH_LIMIT").alias('AH_LIMIT'),
    F.col("row22.GCC_PLAN_FLAG").alias('GCC_PLAN_FLAG'),
    F.col("row22.PA_COVERED").alias('PA_COVERED'),
    F.col("row22.RENEWAL_PLAN_ID").alias('RENEWAL_PLAN_ID'),
    F.col("row22.APPLICABLE_FLAG").alias('APPLICABLE_FLAG'),
    F.col("row22.B2B2C_FLAG").alias('B2B2C_FLAG'),
    F.col("row22.ROOM_MODIFIED_FLAG").alias('ROOM_MODIFIED_FLAG'),
    F.col("row22.CI_COVERED").alias('CI_COVERED'),
    F.col("row22.E_CONSULTANCY").alias('E_CONSULTANCY'),
    F.col("row22.EFF_MEMBER").alias('EFF_MEMBER'),
    F.col("row22.OPTIONAL_COPAY").alias('OPTIONAL_COPAY'),
    F.col("row22.PREMIUM_WAIVER_OPTED").alias('PREMIUM_WAIVER_OPTED'),
    F.col("row22.IS_LIMIT_POLICY_LEVEL").alias('IS_LIMIT_POLICY_LEVEL'),
    F.col("row22.RATE_MECHANISM").alias('RATE_MECHANISM'),
    F.col("row22.COVER_TYPE").alias('COVER_TYPE'),
    F.col("row22.ADULT2_SI").alias('ADULT2_SI'),
    F.col("row22.ADULT1_EARNSTATUS").alias('ADULT1_EARNSTATUS'),
    F.col("row22.ADULT2_EARNSTATUS").alias('ADULT2_EARNSTATUS'),
    F.col("row22.AD_SPO").alias('AD_SPO'),
    F.col("row22.ACUTE_CARE_OPTED").alias('ACUTE_CARE_OPTED'),
    F.col("row22.ACUTE_CARE_LIMIT").alias('ACUTE_CARE_LIMIT'),
    F.col("row22.DM_RIDER_OPTED").alias('DM_RIDER_OPTED'),
    F.col("row22.PPN").alias('PPN'),
    F.col("row22.PLAN_TYPE_1").alias('PLAN_TYPE_1'),
    F.col("row22.SEGMENT").alias('SEGMENT'),
    F.col("row22.FAST_FORWARD").alias('FAST_FORWARD'),
    F.col("row22.FUTURE_READY").alias('FUTURE_READY'),
    F.col("row22.MAAGIC_SI").alias('MAAGIC_SI'),
    F.col("row22.TREATMENT_OUTSIDE_INDIA").alias('TREATMENT_OUTSIDE_INDIA'),
    F.col("row22.REPLICATIONDATETIME").alias('REPLICATIONDATETIME')
)
    # --- tPostgresqlOutput tDBOutput_10 (policy_benefit_temp2)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.issuance_temp_table_name2}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_copyOfout3.select(F.col("PLAN_ID").alias("PLAN_ID"), F.col("PLAN_DESC").alias("PLAN_DESC"), F.col("EFF_DATE").alias("EFF_DATE"), F.col("PROD_TYPE").alias("PROD_TYPE"), F.col("CLS_ID").alias("CLS_ID"), F.col("BED_TYPE").alias("BED_TYPE"), F.col("CURRENCY").alias("CURRENCY"), F.col("AREA_COVERAGE_ID").alias("AREA_COVERAGE_ID"), F.col("BASE_CTRY_CODE").alias("BASE_CTRY_CODE"), F.col("UNIFIED_POL_COMPLY").alias("UNIFIED_POL_COMPLY"), F.col("MRECHARGE").alias("MRECHARGE"), F.col("MREFER_MAIN").alias("MREFER_MAIN"), F.col("MREFER_DEP").alias("MREFER_DEP"), F.col("VIP_IND").alias("VIP_IND"), F.col("CLAIM_TYPE").alias("CLAIM_TYPE"), F.col("PLAN_LIMIT").alias("PLAN_LIMIT"), F.col("PREAUTH_LIMIT").alias("PREAUTH_LIMIT"), F.col("PROV_IND").alias("PROV_IND"), F.col("SP_INSTRUCT").alias("SP_INSTRUCT"), F.col("CRT_USER").alias("CRT_USER"), F.col("CRT_DATE").alias("CRT_DATE"), F.col("UPD_USER").alias("UPD_USER"), F.col("UPD_DATE").alias("UPD_DATE"), F.col("FAMILY_FLOATER_IND").alias("FAMILY_FLOATER_IND"), F.col("CARD_TYPE").alias("CARD_TYPE"), F.col("ADULT_COVERED").alias("ADULT_COVERED"), F.col("CHILD_COVERED").alias("CHILD_COVERED"), F.col("FLOATER_LIMIT").alias("FLOATER_LIMIT"), F.col("FAMILY_FLOATER_BILL_IND").alias("FAMILY_FLOATER_BILL_IND"), F.col("WAIVE_SPEC_WAIT_PERIOD_IND").alias("WAIVE_SPEC_WAIT_PERIOD_IND"), F.col("NO_CLAIM_WAIT_PERIOD").alias("NO_CLAIM_WAIT_PERIOD"), F.col("PREEXIST_WAIT_PERIOD").alias("PREEXIST_WAIT_PERIOD"), F.col("LINE_OF_BUSINESS").alias("LINE_OF_BUSINESS"), F.col("GL_PRODUCT").alias("GL_PRODUCT"), F.col("BEN_ANNUM_IND").alias("BEN_ANNUM_IND"), F.col("GTRM_FLOATER_CAP").alias("GTRM_FLOATER_CAP"), F.col("CORP_FLOATER_OPTION").alias("CORP_FLOATER_OPTION"), F.col("PLAN_TYPE").alias("PLAN_TYPE"), F.col("GTRM_FLOATER_CAP_PER_MEMBER").alias("GTRM_FLOATER_CAP_PER_MEMBER"), F.col("PRORATE_LIMIT").alias("PRORATE_LIMIT"), F.col("MIN_DURATION").alias("MIN_DURATION"), F.col("MAX_DURATION").alias("MAX_DURATION"), F.col("PA_LIMIT").alias("PA_LIMIT"), F.col("CI_LIMIT").alias("CI_LIMIT"), F.col("HCB_LIMIT").alias("HCB_LIMIT"), F.col("FLOATER_RELATION").alias("FLOATER_RELATION"), F.col("CF_FACTOR").alias("CF_FACTOR"), F.col("TERRORISM_LOADING").alias("TERRORISM_LOADING"), F.col("GROUP_DISCOUNT").alias("GROUP_DISCOUNT"), F.col("AOY_LIMIT_DISCOUNT").alias("AOY_LIMIT_DISCOUNT"), F.col("EXP_ADJUSTMENT").alias("EXP_ADJUSTMENT"), F.col("SPECIFIC_COND_FTR").alias("SPECIFIC_COND_FTR"), F.col("REDUCE_COPAY").alias("REDUCE_COPAY"), F.col("REDUCE_COPAY_PERC").alias("REDUCE_COPAY_PERC"), F.col("VER_NUM").alias("VER_NUM"), F.col("ELIMINATION_PERIOD").alias("ELIMINATION_PERIOD"), F.col("TERRORISM_COVER").alias("TERRORISM_COVER"), F.col("PRE_POST_CLM_DETAIL").alias("PRE_POST_CLM_DETAIL"), F.col("PRE_POST_CLM_MIN_DAYS").alias("PRE_POST_CLM_MIN_DAYS"), F.col("PRE_POST_CLM_MAX_DAYS").alias("PRE_POST_CLM_MAX_DAYS"), F.col("PLAN_OPTION").alias("PLAN_OPTION"), F.col("INCLUDING_USA_CANADA").alias("INCLUDING_USA_CANADA"), F.col("DEDUCT_AMOUNT").alias("DEDUCT_AMOUNT"), F.col("CO_PAY").alias("CO_PAY"), F.col("MATERNITY").alias("MATERNITY"), F.col("ZONE").alias("ZONE"), F.col("HOSPITAL_CASH").alias("HOSPITAL_CASH"), F.col("VARIANT").alias("VARIANT"), F.col("BANK_NAME").alias("BANK_NAME"), F.col("S_EXCL_WAIT_PERIOD").alias("S_EXCL_WAIT_PERIOD"), F.col("CI_WAITING_PERIOD").alias("CI_WAITING_PERIOD"), F.col("PARENT_COVERED").alias("PARENT_COVERED"), F.col("GHI_CI_LIMIT").alias("GHI_CI_LIMIT"), F.col("AH").alias("AH"), F.col("TTD").alias("TTD"), F.col("CI_OPTION").alias("CI_OPTION"), F.col("TTD_LIMIT").alias("TTD_LIMIT"), F.col("AH_LIMIT").alias("AH_LIMIT"), F.col("GCC_PLAN_FLAG").alias("GCC_PLAN_FLAG"), F.col("PA_COVERED").alias("PA_COVERED"), F.col("RENEWAL_PLAN_ID").alias("RENEWAL_PLAN_ID"), F.col("APPLICABLE_FLAG").alias("APPLICABLE_FLAG"), F.col("B2B2C_FLAG").alias("B2B2C_FLAG"), F.col("ROOM_MODIFIED_FLAG").alias("ROOM_MODIFIED_FLAG"), F.col("CI_COVERED").alias("CI_COVERED"), F.col("E_CONSULTANCY").alias("E_CONSULTANCY"), F.col("EFF_MEMBER").alias("EFF_MEMBER"), F.col("OPTIONAL_COPAY").alias("OPTIONAL_COPAY"), F.col("PREMIUM_WAIVER_OPTED").alias("PREMIUM_WAIVER_OPTED"), F.col("IS_LIMIT_POLICY_LEVEL").alias("IS_LIMIT_POLICY_LEVEL"), F.col("RATE_MECHANISM").alias("RATE_MECHANISM"), F.col("COVER_TYPE").alias("COVER_TYPE"), F.col("ADULT2_SI").alias("ADULT2_SI"), F.col("ADULT1_EARNSTATUS").alias("ADULT1_EARNSTATUS"), F.col("ADULT2_EARNSTATUS").alias("ADULT2_EARNSTATUS"), F.col("AD_SPO").alias("AD_SPO"), F.col("ACUTE_CARE_OPTED").alias("ACUTE_CARE_OPTED"), F.col("ACUTE_CARE_LIMIT").alias("ACUTE_CARE_LIMIT"), F.col("DM_RIDER_OPTED").alias("DM_RIDER_OPTED"), F.col("PPN").alias("PPN"), F.col("PLAN_TYPE_1").alias("PLAN_TYPE_1"), F.col("SEGMENT").alias("SEGMENT"), F.col("FAST_FORWARD").alias("FAST_FORWARD"), F.col("FUTURE_READY").alias("FUTURE_READY"), F.col("MAAGIC_SI").alias("MAAGIC_SI"), F.col("TREATMENT_OUTSIDE_INDIA").alias("TREATMENT_OUTSIDE_INDIA"), F.col("REPLICATIONDATETIME").alias("REPLICATIONDATETIME")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    sj_tDBInput_15()  # SUBJOB_OK tDBInput_13 -> tDBInput_15

def sj_tDBInput_15():
    """Talend subjob starting at tDBInput_15."""
    globalMap["__current_component"] = 'tDBInput_15'
    # --- tPostgresqlInput tDBInput_15 (loop_count)
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
    df_row24 = by_position(read_sql(f"""
SELECT
  COUNT(*) AS cnt
FROM (
  SELECT DISTINCT
    LTRIM(RTRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1, LENGTH(`lookup`)))) AS `benefit_name`,
    SUBSTRING(`parameter`, 1, LOCATE('.', `parameter`) - 1) AS `schema_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) AS `table_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1 + LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))),
      LENGTH(`parameter`)
    ) AS `column_name`,
    `name`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'Benefit_Limit_Opted' AND `name` IN ('Policy.Opted', 'Policy.Limit')
) AS ab
WHERE
  `table_name` = 'BT_PLAN'
"""), ['cnt'])
    df_row24 = talend_schema(df_row24, [('cnt', 'Integer')])
    # --- tJavaRow tJavaRow_8
    _rows_out = []
    for _r in df_row24.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row24 = _r.asDict()
        output_row = {}
        context.cnt = input_row['cnt']
        print(jstr(jconcat('loop count: ', context.cnt)))
        _rows_out.append(tuple(output_row.get(c) for c in ['cnt']))
    sj_tLoop_3()  # SUBJOB_OK tDBInput_15 -> tLoop_3

def sj_tLoop_3():
    """Talend subjob starting at tLoop_3."""
    globalMap["__current_component"] = 'tLoop_3'
    # --- tLoop tLoop_3: the components after it run once per iteration
    i = 0
    _it_tLoop_3 = 0
    while (i < context.cnt):
        _it_tLoop_3 += 1
        globalMap["tLoop_3_CURRENT_ITERATION"] = _it_tLoop_3
        globalMap["tLoop_3_CURRENT_VALUE"] = i
        # --- tPostgresqlInput tDBInput_16 (parameter)
        # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
        df_row25 = by_position(read_sql(f"""
SELECT
  *,
  ROW_NUMBER() OVER (ORDER BY `benefit_name` NULLS LAST) AS rwn
FROM (
  SELECT DISTINCT
    LTRIM(RTRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1, LENGTH(`lookup`)))) AS `benefit_name`,
    SUBSTRING(`parameter`, 1, LOCATE('.', `parameter`) - 1) AS `schema_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) AS `table_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1 + LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))),
      LENGTH(`parameter`)
    ) AS `column_name`,
    `name`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'Benefit_Limit_Opted' AND `name` IN ('Policy.Opted', 'Policy.Limit')
) AS ab
WHERE
  `table_name` = 'BT_PLAN'
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'name', 'rwn'])
        df_row25 = talend_schema(df_row25, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('name', 'String'), ('rwn', 'Integer')])
        # --- tFilterRow tFilterRow_32
        _cond = F.coalesce((F.col("rwn") == F.lit(context.rwn)), F.lit(False))  # null comparisons are false, like Talend
        df_row29 = df_row25.filter(_cond)
        # --- tJavaRow tJavaRow_9
        _rows_out = []
        for _r in df_row29.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
            input_row = row29 = _r.asDict()
            output_row = {}
            context.benefit_name = input_row['benefit_name']
            context.schema_name = input_row['schema_name']
            context.p_table_name = input_row['table_name']
            context.column_name = input_row['column_name']
            context.name = input_row['name']
            print(jstr(jconcat('benefit_name: ', context.benefit_name)))
            print(jstr(jconcat('schema_name: ', context.schema_name)))
            print(jstr(jconcat('table_name: ', context.p_table_name)))
            print(jstr(jconcat('column_name: ', context.column_name)))
            print(jstr(jconcat('name: ', context.name)))
            print(jstr(jconcat('rwn: ', context.rwn)))
            _rows_out.append(tuple(output_row.get(c) for c in ['lookup', 'schema_name', 'table_name', 'column_name', 'name']))
        sj_tDBInput_17()  # COMPONENT_OK tJavaRow_9 -> tDBInput_17
        i += 1
    sj_tDBInput_18()  # SUBJOB_OK tLoop_3 -> tDBInput_18

def sj_tDBInput_17():
    """Talend subjob starting at tDBInput_17."""
    globalMap["__current_component"] = 'tDBInput_17'
    # --- tPostgresqlInput tDBInput_17 (policy_benefit_temp2)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row27 = by_position(read_sql(f"""
SELECT
  LTRIM(RTRIM('{context.benefit_name}')) AS `benefit_name`,
  LTRIM(RTRIM('{context.schema_name}')) AS `schema_name`,
  LTRIM(RTRIM('{context.p_table_name}')) AS `table_name`,
  LTRIM(RTRIM('{context.column_name}')) AS `column_name`,
  CAST(`{context.column_name}` AS STRING) AS `M1`,
  '{context.name}',
  `PLAN_ID` AS `key1`,
  '' AS `key2`
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.issuance_temp_table_name2}` /* where  \"{context.column_name}\" is not null */
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'M1', 'name', 'key1', 'key2'])
    df_row27 = talend_schema(df_row27, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('M1', 'String'), ('name', 'String'), ('key1', 'String'), ('key2', 'String')])
    # --- tPostgresqlOutput tDBOutput_11 (policy_benefit_limit_temp)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.issuance_temp_table_name1}"
    _res = write_delta(df_row27.select(F.col("benefit_name").alias("benefit_name"), F.col("schema_name").alias("schema_name"), F.col("table_name").alias("table_name"), F.col("column_name").alias("column_name"), F.col("M1").alias("M1"), F.col("name").alias("name"), F.col("key1").alias("key1"), F.col("key2").alias("key2")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    sj_tJava_14()  # COMPONENT_OK tDBOutput_11 -> tJava_14

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    context.rwn = (context.rwn + 1)

def sj_tDBInput_18():
    """Talend subjob starting at tDBInput_18."""
    globalMap["__current_component"] = 'tDBInput_18'
    # --- tPostgresqlInput tDBInput_18 (loop_count)
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
    df_row26 = by_position(read_sql(f"""
SELECT
  COUNT(*) AS cnt
FROM (
  SELECT DISTINCT
    LTRIM(RTRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1, LENGTH(`lookup`)))) AS `benefit_name`,
    SUBSTRING(`parameter`, 1, LOCATE('.', `parameter`) - 1) AS `schema_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) AS `table_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1 + LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))),
      LENGTH(`parameter`)
    ) AS `column_name`,
    `name`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'Benefit_Limit_Opted' AND `name` IN ('Policy.Opted', 'Policy.Limit')
) AS ab
WHERE
  `table_name` = 'MR_CONTRACT'
"""), ['cnt'])
    df_row26 = talend_schema(df_row26, [('cnt', 'Integer')])
    # --- tJavaRow tJavaRow_10
    _rows_out = []
    for _r in df_row26.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row26 = _r.asDict()
        output_row = {}
        context.cnt = input_row['cnt']
        print(jstr(jconcat('loop count: ', context.cnt)))
        _rows_out.append(tuple(output_row.get(c) for c in ['cnt']))
    sj_tLoop_4()  # SUBJOB_OK tDBInput_18 -> tLoop_4

def sj_tLoop_4():
    """Talend subjob starting at tLoop_4."""
    globalMap["__current_component"] = 'tLoop_4'
    # --- tLoop tLoop_4: the components after it run once per iteration
    i = 0
    _it_tLoop_4 = 0
    while (i < context.cnt):
        _it_tLoop_4 += 1
        globalMap["tLoop_4_CURRENT_ITERATION"] = _it_tLoop_4
        globalMap["tLoop_4_CURRENT_VALUE"] = i
        # --- tPostgresqlInput tDBInput_19 (parameter)
        # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema3
        df_row28 = by_position(read_sql(f"""
SELECT
  *,
  ROW_NUMBER() OVER (ORDER BY `benefit_name` NULLS LAST) AS rwn2
FROM (
  SELECT DISTINCT
    LTRIM(RTRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1, LENGTH(`lookup`)))) AS `benefit_name`,
    SUBSTRING(`parameter`, 1, LOCATE('.', `parameter`) - 1) AS `schema_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1,
      LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))) - 1
    ) AS `table_name`,
    SUBSTRING(
      `parameter`,
      LOCATE('.', `parameter`) + 1 + LOCATE('.', SUBSTRING(`parameter`, LOCATE('.', `parameter`) + 1, LENGTH(`parameter`))),
      LENGTH(`parameter`)
    ) AS `column_name`,
    `name`
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'Benefit_Limit_Opted' AND `name` IN ('Policy.Opted', 'Policy.Limit')
) AS ab
WHERE
  `table_name` = 'MR_CONTRACT'
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'name', 'rwn2'])
        df_row28 = talend_schema(df_row28, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('name', 'String'), ('rwn2', 'Integer')])
        # --- tFilterRow tFilterRow_37
        _cond = F.coalesce((F.col("rwn2") == F.lit(context.rwn2)), F.lit(False))  # null comparisons are false, like Talend
        df_row30 = df_row28.filter(_cond)
        # --- tJavaRow tJavaRow_11
        _rows_out = []
        for _r in df_row30.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
            input_row = row30 = _r.asDict()
            output_row = {}
            context.benefit_name = input_row['benefit_name']
            context.schema_name = input_row['schema_name']
            context.p_table_name = input_row['table_name']
            context.column_name = input_row['column_name']
            context.name = input_row['name']
            print(jstr(jconcat('benefit_name: ', context.benefit_name)))
            print(jstr(jconcat('schema_name: ', context.schema_name)))
            print(jstr(jconcat('table_name: ', context.p_table_name)))
            print(jstr(jconcat('column_name: ', context.column_name)))
            print(jstr(jconcat('name: ', context.name)))
            print(jstr(jconcat('rwn: ', context.rwn)))
            _rows_out.append(tuple(output_row.get(c) for c in ['lookup', 'schema_name', 'table_name', 'column_name', 'name']))
        sj_tDBInput_20()  # COMPONENT_OK tJavaRow_11 -> tDBInput_20
        i += 1
    sj_tDBClose_6()  # SUBJOB_OK tLoop_4 -> tDBClose_6

def sj_tDBInput_20():
    """Talend subjob starting at tDBInput_20."""
    globalMap["__current_component"] = 'tDBInput_20'
    # --- tPostgresqlInput tDBInput_20 (MR_CONTRACT)
    # table context.schema_name.context.p_table_name: Unity Catalog name mapped at run time
    # schema log_db resolved at translation time from context.sourcedblogschema
    df_row31 = by_position(read_sql(f"""
SELECT
  LTRIM(RTRIM('{context.benefit_name}')) AS `benefit_name`,
  LTRIM(RTRIM('{context.schema_name}')) AS `schema_name`,
  LTRIM(RTRIM('{context.p_table_name}')) AS `table_name`,
  LTRIM(RTRIM('{context.column_name}')) AS `column_name`,
  CAST(`{context.column_name}` AS STRING) AS `M1`,
  '{context.name}',
  '' AS `key1`,
  CONCAT(COALESCE(`CONT_NO`, ''), COALESCE(LEFT(`CONT_YYMM`, 4), '')) AS `key2`
FROM {uc_table(context.schema_name, context.p_table_name, env)} AS a
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.issuance_delta_table_name}` AS b
  ON CONCAT(
    COALESCE(a.`CONT_NO`, ''),
    COALESCE(SUBSTRING(a.`CONT_YYMM`, 1, 4), ''),
    COALESCE(a.`RENEW_YEAR_NO`, '')
  ) = b.policy_number /* where  a.\"{context.column_name}\" is not null */ /* and \"UPD_DATE\" >='2025-01-01 00:00:00' */ /* and \"UPD_DATE\">= '{context.last_load_date3}' */ /* AND CONCAT(\"CONT_NO\",left(\"CONT_YYMM\",4))='30075797202513' */ /* and   \"CONT_NO\" || substring(\"CONT_YYMM\", 1, 4) || \"RENEW_YEAR_NO\" in (select policy_number from \"{context.sourcedblogschema}\".\"{context.issuance_delta_table_name}\") */
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'M1', 'name', 'key1', 'key2'])
    df_row31 = talend_schema(df_row31, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('M1', 'String'), ('name', 'String'), ('key1', 'String'), ('key2', 'String')])
    # --- tPostgresqlOutput tDBOutput_12 (policy_benefit_limit_temp)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.issuance_temp_table_name1}"
    _res = write_delta(df_row31.select(F.col("benefit_name").alias("benefit_name"), F.col("schema_name").alias("schema_name"), F.col("table_name").alias("table_name"), F.col("column_name").alias("column_name"), F.col("M1").alias("M1"), F.col("name").alias("name"), F.col("key1").alias("key1"), F.col("key2").alias("key2")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    sj_tJava_15()  # COMPONENT_OK tDBOutput_12 -> tJava_15

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    context.rwn2 = (context.rwn2 + 1)

def sj_tDBInput_21():
    """Talend subjob starting at tDBInput_21."""
    globalMap["__current_component"] = 'tDBInput_21'
    # --- tPostgresqlInput tDBInput_21 (policy_product)
    df_row23 = by_position(read_sql(f"""
WITH product_master AS (
  SELECT
    UPPER(TRIM(pm.`product_code`)) AS product_code,
    pm.`Product_name`,
    TRIM(pa.benefit_name) AS benefit_name,
    pa.table_name,
    pa.column_name,
    pa.name
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.product_master_v2 AS pm
  INNER JOIN (
    SELECT
      UPPER(TRIM(SUBSTRING(`lookup`, 1, LOCATE('-', `lookup`) - 1))) AS product_name,
      TRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1)) AS benefit_name,
      SPLIT_PART(`parameter`, '.', 2) AS table_name,
      SPLIT_PART(`parameter`, '.', 3) AS column_name,
      `name`
    FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
    WHERE
      `key` = 'Benefit_Limit_Opted'
      AND `name` IN ('Policy.Opted', 'Policy.Limit')
      AND SPLIT_PART(`parameter`, '.', 2) = 'BT_PLAN'
  ) AS pa
    ON UPPER(TRIM(pm.`Product_name`)) = pa.product_name
)
SELECT
  pm.`Product_name`,
  dp.policy_number,
  COALESCE(dp.application_id, ''),
  pm.benefit_name AS benefit_name,
  CASE
    WHEN pm.name = 'Policy.Limit' AND bt.`M1` LIKE 'N%'
    THEN '0'
    WHEN pm.name = 'Policy.Limit'
    THEN bt.`M1`
    ELSE NULL
  END AS `limit`,
  CASE WHEN pm.name = 'Policy.Opted' THEN bt.`M1` ELSE NULL END AS `opted`,
  dp.create_datetime_src,
  dp.upd_datetime_src,
  dp.replicationdatetime
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.tmp_delta_pp AS dp
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_benefit_limit_issue_temp AS bt
  ON bt.`key1` = dp.`plan_id` AND bt.`table_name` = 'BT_PLAN'
INNER JOIN product_master AS pm
  ON pm.product_code = dp.`product_code`
  AND UPPER(TRIM(pm.benefit_name)) = UPPER(TRIM(bt.`benefit_name`))
  AND pm.column_name = bt.`column_name`
"""), ['product_name', 'policy_number', 'application_id', 'benefit_name', 'limit', 'opted', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime'])
    df_row23 = talend_schema(df_row23, [('product_name', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('benefit_name', 'String'), ('limit', 'String'), ('opted', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date')])
    # --- tPostgresqlOutput tDBOutput_15 (issuance_delta_tbl)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.issuance_delta_tbl}"
    _res = write_delta(df_row23.select(F.col("product_name").alias("product_name"), F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("benefit_name").alias("benefit_name"), F.col("limit").alias("limit"), F.col("opted").alias("opted"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_15_" + _k] = _v
    sj_tDBInput_22()  # SUBJOB_OK tDBInput_21 -> tDBInput_22

def sj_tDBInput_22():
    """Talend subjob starting at tDBInput_22."""
    globalMap["__current_component"] = 'tDBInput_22'
    # --- tPostgresqlInput tDBInput_22 (policy_product)
    df_row32 = by_position(read_sql(f"""
WITH product_master AS (
  SELECT
    UPPER(TRIM(pm.`product_code`)) AS product_code,
    pm.`Product_name`,
    TRIM(pa.benefit_name) AS benefit_name,
    pa.table_name,
    pa.column_name,
    pa.name
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.product_master_v2 AS pm
  INNER JOIN (
    SELECT
      UPPER(TRIM(SUBSTRING(`lookup`, 1, LOCATE('-', `lookup`) - 1))) AS product_name,
      TRIM(SUBSTRING(`lookup`, LOCATE('-', `lookup`) + 1)) AS benefit_name,
      SPLIT_PART(`parameter`, '.', 2) AS table_name,
      SPLIT_PART(`parameter`, '.', 3) AS column_name,
      `name`
    FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
    WHERE
      `key` = 'Benefit_Limit_Opted'
      AND `name` IN ('Policy.Opted', 'Policy.Limit')
      AND SPLIT_PART(`parameter`, '.', 2) = 'MR_CONTRACT'
  ) AS pa
    ON UPPER(TRIM(pm.`Product_name`)) = pa.product_name
)
SELECT
  pm.`Product_name`,
  dp.policy_number,
  COALESCE(dp.application_id, ''),
  pm.benefit_name AS benefit_name,
  CASE
    WHEN pm.name = 'Policy.Limit' AND bt.`M1` LIKE 'N%'
    THEN '0'
    WHEN pm.name = 'Policy.Limit'
    THEN bt.`M1`
    ELSE NULL
  END AS `limit`,
  CASE WHEN pm.name = 'Policy.Opted' THEN bt.`M1` ELSE NULL END AS `opted`,
  dp.create_datetime_src,
  dp.upd_datetime_src,
  dp.replicationdatetime
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.tmp_delta_pp AS dp
INNER JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_benefit_limit_issue_temp AS bt
  ON LEFT(dp.policy_number, 12) = bt.`key2` AND bt.`table_name` = 'MR_CONTRACT'
INNER JOIN product_master AS pm
  ON pm.product_code = dp.`product_code`
  AND UPPER(TRIM(pm.benefit_name)) = UPPER(TRIM(bt.`benefit_name`))
  AND pm.column_name = bt.`column_name`
"""), ['product_name', 'policy_number', 'application_id', 'benefit_name', 'limit', 'opted', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime'])
    df_row32 = talend_schema(df_row32, [('product_name', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('benefit_name', 'String'), ('limit', 'String'), ('opted', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date')])
    # --- tPostgresqlOutput tDBOutput_17 (issuance_delta_tbl)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.issuance_delta_tbl}"
    _res = write_delta(df_row32.select(F.col("product_name").alias("product_name"), F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("benefit_name").alias("benefit_name"), F.col("limit").alias("limit"), F.col("opted").alias("opted"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_17_" + _k] = _v
    sj_tDBInput_14()  # SUBJOB_OK tDBInput_22 -> tDBInput_14

def sj_tDBInput_23():
    """Talend subjob starting at tDBInput_23."""
    globalMap["__current_component"] = 'tDBInput_23'
    # --- tPostgresqlInput tDBInput_23 (policy_product)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row36 = by_position(read_sql(f"""
SELECT
  a.`policy_number`,
  a.plan_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS a
WHERE
  a.`product_code` IS NOT NULL
  AND a.`source_application` = 'maximus'
  AND a.policy_number LIKE '3%'
  AND /* and policy_number='37240336202500' */ /* and a.policy_number in ('33529675202501','33718531202501') */ /* and a.policy_number='33718531202501' */ `last_updated_date_and_time` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}' /* or \"replicationdatetime\" between '{context.last_load_date}' and '{context.incremental_end_datetime}' */
"""), ['policy_number', 'plan_id'])
    df_row36 = talend_schema(df_row36, [('policy_number', 'String'), ('plan_id', 'String')])
    # --- tMap tMap_6
    _m = df_row36.alias('row36')
    df_out2 = _m.select(
    F.col("row36.policy_number").alias('policy_number'),
    getCurrentDate().alias('insert_datetime'),
    F.col("row36.plan_id").alias('plan_id')
)
    df_out4 = _m.select(
    F.col("row36.policy_number").alias('policy_number'),
    getCurrentDate().alias('insert_datetime'),
    F.col("row36.plan_id").alias('plan_id')
)
    # --- tPostgresqlOutput tDBOutput_14 (policy_benefit_limit_issuance_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.issuance_delta_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out2.select(F.col("policy_number").alias("policy_number"), F.col("insert_datetime").alias("insert_datetime"), F.col("plan_id").alias("plan_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_14_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_16 (policy_benefit_limit_issuance_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.issuance_delta_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out4.select(F.col("policy_number").alias("policy_number"), F.col("insert_datetime").alias("insert_datetime"), F.col("plan_id").alias("plan_id")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_16_" + _k] = _v
    sj_tDBInput_13()  # SUBJOB_OK tDBInput_23 -> tDBInput_13

def sj_tDBConnection_5():
    """Talend subjob starting at tDBConnection_5."""
    globalMap["__current_component"] = 'tDBConnection_5'
    # --- tPostgresqlConnection tDBConnection_5 (stg_log_db)
    # tPostgresqlConnection tDBConnection_5: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBRow_1()  # SUBJOB_OK tDBConnection_5 -> tDBRow_1

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2 (policy_master_hist)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.hist_table_name}` (
  product_key,
  policy_number,
  benefit_code,
  benefit_name,
  benefit_opted_flag,
  benefit_limit,
  application_id,
  benefit_service_provider,
  processarea,
  source_application,
  deletion_status,
  creation_date_and_time,
  last_updated_date_and_time,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  policy_application_key
)
SELECT
  product_key,
  policy_number,
  benefit_code,
  benefit_name,
  benefit_opted_flag,
  benefit_limit,
  application_id,
  benefit_service_provider,
  processarea,
  source_application,
  deletion_status,
  creation_date_and_time,
  last_updated_date_and_time,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  policy_application_key
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  processarea = 'Issuance' AND last_updated_date_and_time > '{context.last_load_date}'
""")

def sj_tDBClose_5():
    """Talend subjob starting at tDBClose_5."""
    globalMap["__current_component"] = 'tDBClose_5'
    # --- tPostgresqlClose tDBClose_5 (log_db)
    # tPostgresqlClose tDBClose_5: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_7()  # SUBJOB_OK tDBClose_5 -> tDBConnection_7

def sj_tDBConnection_7():
    """Talend subjob starting at tDBConnection_7."""
    globalMap["__current_component"] = 'tDBConnection_7'
    # --- tPostgresqlConnection tDBConnection_7 (log_db)
    # tPostgresqlConnection tDBConnection_7: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_12()  # SUBJOB_OK tDBConnection_7 -> tJava_12

def sj_tDBInput_14():
    """Talend subjob starting at tDBInput_14."""
    globalMap["__current_component"] = 'tDBInput_14'
    # --- tPostgresqlInput tDBInput_14 (issuance_delta_tbl)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row33 = by_position(read_sql(f"""
SELECT
  product_name,
  policy_number,
  application_id,
  benefit_name,
  `limit`,
  CASE
    WHEN opted IN ('YES', 'Yes', 'yes', 'y', 'Y', 'HC')
    THEN 'Y'
    WHEN opted IN ('NO', 'No', 'no', 'n', 'N')
    THEN 'N'
    ELSE opted
  END AS opted, /* opted, */
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.issuance_delta_tbl}`
"""), ['Product_name', 'policy_number', 'application_id', 'benefit_name', 'limit', 'opted', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime'])
    df_row33 = talend_schema(df_row33, [('Product_name', 'String'), ('policy_number', 'String'), ('application_id', 'String'), ('benefit_name', 'String'), ('limit', 'String'), ('opted', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date')])
    # --- tPostgresqlInput tDBInput_24 (policy_benefit_limit)
    df_row37 = by_position(read_sql(f"""
SELECT
  policy_application_key,
  benefit_name /* policy_number || '-' || 'Issuance' as policy_application_key, */
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_benefit_limit
WHERE
  policy_number IN (
    SELECT DISTINCT
      policy_number
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_benefit_limit_issuance_delta_tbl
  )
"""), ['policy_application_key', 'benefit_name'])
    df_row37 = talend_schema(df_row37, [('policy_application_key', 'String'), ('benefit_name', 'String')])
    # --- tAggregateRow tAggregateRow_2
    df_row34 = df_row33.groupBy(F.col("Product_name").alias("Product_name"), F.col("policy_number").alias("policy_number"), F.col("application_id").alias("application_id"), F.col("benefit_name").alias("benefit_name")).agg(F.max("limit").alias("limit"), F.max("opted").alias("opted"), F.min("create_datetime_src").alias("create_datetime_src"), F.min("upd_datetime_src").alias("upd_datetime_src"), F.min("replicationdatetime").alias("replicationdatetime")).select(['Product_name', 'policy_number', 'application_id', 'benefit_name', 'limit', 'opted', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime'])
    # --- tMap tMap_7
    _m = df_row34.alias('row34')
    _m = _m.withColumn("__var_insert_var", F.when((F.col("row34.limit").isNull() | (F.length(TRIM(F.col("row34.limit"))) == F.lit(0))), F.when(((F.col("row34.opted").isNotNull() & (F.length(TRIM(F.col("row34.opted"))) > F.lit(0))) & (~((F.coalesce(F.lower(F.lit('N')) == F.lower(TRIM(F.col("row34.opted"))), F.lit(False)) | F.coalesce(F.lower(F.lit('NO')) == F.lower(TRIM(F.col("row34.opted"))), F.lit(False))) | TRIM(F.col("row34.opted")).startswith(F.lit('0'))))), TRIM(F.col("row34.opted"))).otherwise(F.lit(None))).otherwise(F.when(((F.col("row34.opted").isNotNull() & (F.length(TRIM(F.col("row34.opted"))) > F.lit(0))) & (~(F.coalesce(F.lower(F.lit('N')) == F.lower(TRIM(F.col("row34.opted"))), F.lit(False)) | F.coalesce(F.lower(F.lit('NO')) == F.lower(TRIM(F.col("row34.opted"))), F.lit(False))))), TRIM(F.col("row34.opted"))).otherwise(F.when(((F.col("row34.limit").isNotNull() & (F.length(TRIM(F.col("row34.limit"))) > F.lit(0))) & (~TRIM(F.col("row34.limit")).rlike("^(?:" + '^[+-]?0.*' + ")$"))), F.when(TRIM(F.col("row34.limit")).rlike("^(?:" + '^[+-]?\\d+(?:\\.\\d+)?$' + ")$"), F.when((jcompare_col(TRIM(F.col("row34.limit")).cast("decimal(38,10)"), F.lit(Decimal(0))) >= F.lit(0)), TRIM(F.col("row34.limit"))).otherwise(F.lit(None))).otherwise(TRIM(F.col("row34.limit")))).otherwise(F.lit(None)))))
    df_insert = _m.filter(~(F.coalesce(F.col("__var_insert_var").isNull(), F.lit(False)))).filter(F.coalesce(F.col("__var_insert_var").isNotNull(), F.lit(False))).select(
    F.col("row34.Product_name").alias('product_key'),
    F.col("row34.policy_number").alias('policy_number'),
    F.lit('N/A').alias('benefit_code'),
    F.col("row34.benefit_name").alias('benefit_name'),
    F.col("row34.opted").alias('benefit_opted_flag'),
    F.col("row34.limit").alias('benefit_limit'),
    F.col("row34.application_id").alias('application_id'),
    F.lit('N/A').alias('benefit_service_provider'),
    F.lit('Issuance').alias('processarea'),
    F.lit(context.source_system2).alias('source_application'),
    F.lit(None).alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row34.create_datetime_src").alias('create_datetime_src'),
    F.col("row34.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row34.replicationdatetime").alias('replicationdatetime'),
    concat_java(concat_java(F.col("row34.policy_number"), F.lit('-')), F.lit('Issuance')).alias('policy_application_key')
)
    df_update_flow = _m.filter(F.col("__var_insert_var").isNull()).select(
    F.col("row34.Product_name").alias('Product_name'),
    F.col("row34.policy_number").alias('policy_number'),
    F.col("row34.application_id").alias('application_id'),
    F.col("row34.benefit_name").alias('benefit_name'),
    F.col("row34.limit").alias('limit'),
    F.col("row34.opted").alias('opted'),
    F.col("row34.create_datetime_src").alias('create_datetime_src'),
    F.col("row34.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row34.replicationdatetime").alias('replicationdatetime'),
    concat_java(concat_java(F.col("row34.policy_number"), F.lit('-')), F.lit('Issuance')).alias('policy_application_key')
)
    # --- tPostgresqlOutput tDBOutput_18 (policy_benefit_limit)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_insert.select(F.col("product_key").alias("product_key"), F.col("policy_number").alias("policy_number"), F.col("benefit_code").alias("benefit_code"), F.col("benefit_name").alias("benefit_name"), F.col("benefit_opted_flag").alias("benefit_opted_flag"), F.col("benefit_limit").alias("benefit_limit"), F.col("application_id").alias("application_id"), F.col("benefit_service_provider").alias("benefit_service_provider"), F.col("processarea").alias("processarea"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("policy_application_key").alias("policy_application_key")), _t, 'UPDATE_OR_INSERT', keys=['benefit_name', 'policy_application_key'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_18_" + _k] = _v
    # --- tMap tMap_8
    _m = df_update_flow.alias('update_flow')
    _lk = df_row37.alias('row37')
    _lk = dedupe_lookup(_lk, ['policy_application_key', 'benefit_name'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("update_flow.policy_application_key")).eqNullSafe(F.col("row37.policy_application_key")) & (F.col("update_flow.benefit_name")).eqNullSafe(F.col("row37.benefit_name")), 'inner')
    df_updates = _m.select(
    F.col("update_flow.Product_name").alias('product_key'),
    F.col("update_flow.policy_number").alias('policy_number'),
    F.lit('N/A').alias('benefit_code'),
    F.col("update_flow.benefit_name").alias('benefit_name'),
    F.col("update_flow.opted").alias('benefit_opted_flag'),
    F.col("update_flow.limit").alias('benefit_limit'),
    F.col("update_flow.application_id").alias('application_id'),
    F.lit('N/A').alias('benefit_service_provider'),
    F.lit('Issuance').alias('processarea'),
    F.lit(context.source_system2).alias('source_application'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("update_flow.create_datetime_src").alias('create_datetime_src'),
    F.col("update_flow.upd_datetime_src").alias('upd_datetime_src'),
    F.col("update_flow.replicationdatetime").alias('replicationdatetime'),
    concat_java(concat_java(F.col("update_flow.policy_number"), F.lit('-')), F.lit('Issuance')).alias('policy_application_key')
)
    # --- tPostgresqlOutput tDBOutput_19 (policy_benefit_limit)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_updates.select(F.col("product_key").alias("product_key"), F.col("policy_number").alias("policy_number"), F.col("benefit_code").alias("benefit_code"), F.col("benefit_name").alias("benefit_name"), F.col("benefit_opted_flag").alias("benefit_opted_flag"), F.col("benefit_limit").alias("benefit_limit"), F.col("application_id").alias("application_id"), F.col("benefit_service_provider").alias("benefit_service_provider"), F.col("processarea").alias("processarea"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("policy_application_key").alias("policy_application_key")), _t, 'UPDATE', keys=['benefit_name', 'policy_application_key'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_19_" + _k] = _v

def sj_tDBClose_6():
    """Talend subjob starting at tDBClose_6."""
    globalMap["__current_component"] = 'tDBClose_6'
    # --- tPostgresqlClose tDBClose_6 (log_db)
    # tPostgresqlClose tDBClose_6: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_6()  # COMPONENT_OK tDBClose_6 -> tDBConnection_6

def sj_tDBConnection_6():
    """Talend subjob starting at tDBConnection_6."""
    globalMap["__current_component"] = 'tDBConnection_6'
    # --- tPostgresqlConnection tDBConnection_6 (log_db)
    # tPostgresqlConnection tDBConnection_6: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBRow_3()  # COMPONENT_OK tDBConnection_6 -> tDBRow_3

def sj_tDBRow_3():
    """Talend subjob starting at tDBRow_3."""
    globalMap["__current_component"] = 'tDBRow_3'
    # --- tPostgresqlRow tDBRow_3 (temp_data)
    # 3 statements, run in order
    run_sql(f"""
DROP TABLE IF EXISTS `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.tmp_delta_pp
""")
    run_sql(f"""
CREATE TABLE `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.tmp_delta_pp
USING DELTA AS
SELECT
  pp.policy_number,
  pp.application_id,
  pp.plan_id,
  pp.product_code,
  pp.create_datetime_src,
  pp.upd_datetime_src,
  pp.replicationdatetime
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.policy_benefit_limit_issuance_delta AS pbid
INNER JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS pp
  ON pp.policy_number = pbid.policy_number
""")
    # CREATE INDEX idx_tmp_delta_pp ...: Postgres performance only, nothing to do on Delta
    sj_tDBInput_21()  # COMPONENT_OK tDBRow_3 -> tDBInput_21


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
