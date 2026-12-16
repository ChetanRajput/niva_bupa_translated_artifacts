# Databricks notebook source
# Translated from Talend job member_benefit_limit 1.4 (member_benefit_limit/process/member_benefit_limit_1.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'member_benefit_limit'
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
 'temp_target_table_name1': 'String',
 'temp_target_table_name': 'String'}
CONTEXT_DEFAULTS = {'dbdatabase': '',
 'dbschema': '',
 'dbservicename': '',
 'saltkey': '',
 'dayscount': None,
 'enddateload': '',
 'endtime': None,
 'fromemail': '',
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '',
 'source_system': '',
 'source_system2': '',
 'source_table_name': '',
 'sourcedbdatabase': '',
 'sourcedbmainschema': '',
 'sourcedbmainschema2': '',
 'startdateload': '',
 'starttime': None,
 'table_name': '',
 'target_table_name': '',
 'targetdbdatabase': '',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': '',
 'targetdbserver': '',
 'toemail': '',
 'last_load_date': '',
 'issuance_temp_table_name1': '',
 'sourcedbmainschema3': '',
 'cnt': None,
 'rwn': '1',
 'benefit_name': '',
 'schema_name': '',
 'p_table_name': '',
 'column_name': '',
 'name': '',
 'rwn2': '1',
 'issuance_temp_table_name2': '',
 'last_load_date2': '',
 'last_load_date3': '',
 'incremental_end_datetime': '',
 'ods_data_load_status_table': '',
 'control_table': '',
 'error_logs_table': '',
 'config_file_path': '"/home/nivanewbi/context_member_benefit_limit_preprod.csv"',
 'sourcedblogschema': '',
 'issuance_delta_table_name': '',
 'hist_table_name': '',
 'temp_target_table_name1': '',
 'temp_target_table_name': ''}  # non-secret values from the Talend context file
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

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tJava_16()  # COMPONENT_OK tJava_9 -> tJava_16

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
    sj_tDBRow_2()  # COMPONENT_OK tJava_16 -> tDBRow_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_16 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_1_NB_LINE_UPDATED')

def sj_tDBInput_15():
    """Talend subjob starting at tDBInput_15."""
    globalMap["__current_component"] = 'tDBInput_15'
    # --- tPostgresqlInput tDBInput_15 (loop_count)
    df_row24 = by_position(read_sql(f"""
SELECT
  COUNT(*) AS cnt
FROM (
  SELECT DISTINCT
    `name` AS benefit_name,
    CASE
      WHEN LOCATE('.', `lookup`) > 0
      THEN SUBSTRING(`lookup`, 1, LOCATE('.', `lookup`) - 1)
      ELSE NULL
    END AS schema_name,
    SPLIT_PART(`lookup`, '.', 2) AS table_name,
    `parameter` AS column_name
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'member_Benefit_Limit'
) AS ab
WHERE
  `schema_name` = 'log_db'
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
        df_row25 = by_position(read_sql(f"""
SELECT
  *,
  ROW_NUMBER() OVER (ORDER BY `benefit_name` NULLS LAST) AS rwn
FROM (
  SELECT DISTINCT
    `name` AS `benefit_name`,
    CASE
      WHEN LOCATE('.', `lookup`) > 0
      THEN SUBSTRING(`lookup`, 1, LOCATE('.', `lookup`) - 1)
      ELSE NULL
    END AS `schema_name`,
    SPLIT_PART(`lookup`, '.', 2) AS `table_name`,
    `parameter` AS column_name
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'member_Benefit_Limit'
) AS ab
WHERE
  `schema_name` = 'log_db'
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'rwn'])
        df_row25 = talend_schema(df_row25, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('rwn', 'Integer')])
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
            print(jstr(jconcat('benefit_name: ', context.benefit_name)))
            print(jstr(jconcat('schema_name: ', context.schema_name)))
            print(jstr(jconcat('table_name: ', context.p_table_name)))
            print(jstr(jconcat('column_name: ', context.column_name)))
            print(jstr(jconcat('rwn: ', context.rwn)))
            _rows_out.append(tuple(output_row.get(c) for c in ['lookup', 'schema_name', 'table_name', 'column_name', 'name']))
        sj_tDBInput_17()  # COMPONENT_OK tJavaRow_9 -> tDBInput_17
        i += 1
    sj_tDBInput_18()  # SUBJOB_OK tLoop_3 -> tDBInput_18

def sj_tDBInput_17():
    """Talend subjob starting at tDBInput_17."""
    globalMap["__current_component"] = 'tDBInput_17'
    # --- tPostgresqlInput tDBInput_17 (policy_benefit_temp2)
    # table context.schema_name.context.p_table_name: Unity Catalog name mapped at run time
    df_row27 = by_position(read_sql(f"""
SELECT
  LTRIM(RTRIM('{context.benefit_name}')) AS `benefit_name`,
  LTRIM(RTRIM('{context.schema_name}')) AS `schema_name`,
  LTRIM(RTRIM('{context.p_table_name}')) AS `table_name`,
  LTRIM(RTRIM('{context.column_name}')) AS `column_name`,
  CAST(`{context.column_name}` AS STRING) AS `M1`,
  `PLAN_ID` AS `key1`,
  `MBR_TYPE` AS `key2`
FROM {uc_table(context.schema_name, context.p_table_name, env)} AS a
WHERE
  a.`{context.column_name}` IS NOT NULL
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'M1', 'key1', 'key2'])
    df_row27 = talend_schema(df_row27, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('M1', 'String'), ('key1', 'String'), ('key2', 'String')])
    # --- tPostgresqlOutput tDBOutput_11 (policy_benefit_limit_temp)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.temp_target_table_name1}"
    _res = write_delta(df_row27.select(F.col("benefit_name").alias("benefit_name"), F.col("schema_name").alias("schema_name"), F.col("table_name").alias("table_name"), F.col("column_name").alias("column_name"), F.col("M1").alias("M1"), F.col("key1").alias("key1"), F.col("key2").alias("key2")), _t, 'INSERT')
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
    df_row26 = by_position(read_sql(f"""
SELECT
  COUNT(*) AS cnt
FROM (
  SELECT DISTINCT
    `name` AS benefit_name,
    CASE
      WHEN LOCATE('.', `lookup`) > 0
      THEN SUBSTRING(`lookup`, 1, LOCATE('.', `lookup`) - 1)
      ELSE NULL
    END AS schema_name,
    SPLIT_PART(`lookup`, '.', 2) AS table_name,
    `parameter` AS column_name
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'member_Benefit_Limit'
) AS ab
WHERE
  `schema_name` = 'MAXIMUS'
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
        df_row28 = by_position(read_sql(f"""
SELECT
  *,
  ROW_NUMBER() OVER (ORDER BY `benefit_name` NULLS LAST) AS rwn2
FROM (
  SELECT DISTINCT
    `name` AS `benefit_name`,
    CASE
      WHEN LOCATE('.', `lookup`) > 0
      THEN SUBSTRING(`lookup`, 1, LOCATE('.', `lookup`) - 1)
      ELSE NULL
    END AS `schema_name`,
    SPLIT_PART(`lookup`, '.', 2) AS `table_name`,
    `parameter` AS column_name
  FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.parameter
  WHERE
    `key` = 'member_Benefit_Limit'
) AS ab
WHERE
  `schema_name` = 'MAXIMUS'
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'rwn2'])
        df_row28 = talend_schema(df_row28, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('rwn2', 'Integer')])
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
            print(jstr(jconcat('benefit_name: ', context.benefit_name)))
            print(jstr(jconcat('schema_name: ', context.schema_name)))
            print(jstr(jconcat('table_name: ', context.p_table_name)))
            print(jstr(jconcat('column_name: ', context.column_name)))
            print(jstr(jconcat('rwn: ', context.rwn)))
            _rows_out.append(tuple(output_row.get(c) for c in ['lookup', 'schema_name', 'table_name', 'column_name', 'name']))
        sj_tDBInput_20()  # COMPONENT_OK tJavaRow_11 -> tDBInput_20
        i += 1
    sj_tDBInput_21()  # SUBJOB_OK tLoop_4 -> tDBInput_21

def sj_tDBInput_20():
    """Talend subjob starting at tDBInput_20."""
    globalMap["__current_component"] = 'tDBInput_20'
    # --- tPostgresqlInput tDBInput_20 (MR_CONTRACT)
    # table context.schema_name.context.p_table_name: Unity Catalog name mapped at run time
    df_row31 = by_position(read_sql(f"""
SELECT
  LTRIM(RTRIM('{context.benefit_name}')) AS `benefit_name`,
  LTRIM(RTRIM('{context.schema_name}')) AS `schema_name`,
  LTRIM(RTRIM('{context.p_table_name}')) AS `table_name`,
  LTRIM(RTRIM('{context.column_name}')) AS `column_name`,
  CAST(`{context.column_name}` AS STRING) AS `M1`,
  `CONT_NO` AS `key1`,
  `CONT_YYMM` AS `key2`
FROM {uc_table(context.schema_name, context.p_table_name, env)} AS a
WHERE
  a.`{context.column_name}` IS NOT NULL
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'M1', 'key1', 'key2'])
    df_row31 = talend_schema(df_row31, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('M1', 'String'), ('key1', 'String'), ('key2', 'String')])
    # --- tPostgresqlOutput tDBOutput_12 (policy_benefit_limit_temp)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.temp_target_table_name1}"
    _res = write_delta(df_row31.select(F.col("benefit_name").alias("benefit_name"), F.col("schema_name").alias("schema_name"), F.col("table_name").alias("table_name"), F.col("column_name").alias("column_name"), F.col("M1").alias("M1"), F.col("key1").alias("key1"), F.col("key2").alias("key2")), _t, 'INSERT')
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
    # --- tPostgresqlInput tDBInput_1
    df_row2 = by_position(read_sql(f"""
SELECT
  `MBR_TYPE`,
  `MBR_NO`,
  `CONT_NO`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER
"""), ['MBR_TYPE', 'MBR_NO', 'CONT_NO'])
    df_row2 = talend_schema(df_row2, [('MBR_TYPE', 'String'), ('MBR_NO', 'String'), ('CONT_NO', 'String')])
    # --- tPostgresqlInput tDBInput_21 (policy_member_master)
    df_row1 = by_position(read_sql(f"""
SELECT
  a.policy_number,
  a.member_no,
  a.create_date_src,
  a.upd_date_src,
  a.replicationdatetime,
  b.plan_id,
  b.cont_no,
  b.cont_yymm
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master AS a
INNER JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS b
  ON a.policy_number = b.policy_number
WHERE
  a.source_application = 'MAXIMUS' AND a.last_updated_date_and_time >= '{context.last_load_date}'
"""), ['policy_number', 'member_no', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'plan_id', 'cont_no', 'cont_yymm'])
    df_row1 = talend_schema(df_row1, [('policy_number', 'String'), ('member_no', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('plan_id', 'String'), ('cont_no', 'String'), ('cont_yymm', 'String')])
    # --- tPostgresqlInput tDBInput_3
    df_row3 = by_position(read_sql(f"""
SELECT
  benefit_name,
  schema_name,
  table_name,
  column_name,
  `M1`,
  key1,
  key2
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.gpa_sum_limits_temp
"""), ['benefit_name', 'schema_name', 'table_name', 'column_name', 'M1', 'key1', 'key2'])
    df_row3 = talend_schema(df_row3, [('benefit_name', 'String'), ('schema_name', 'String'), ('table_name', 'String'), ('column_name', 'String'), ('M1', 'String'), ('key1', 'String'), ('key2', 'String')])
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['MBR_NO', 'CONT_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.member_no")).eqNullSafe(F.col("row2.MBR_NO")) & (F.col("row1.cont_no")).eqNullSafe(F.col("row2.CONT_NO")), 'inner')
    df_out2 = _m.select(
    F.col("row1.policy_number").alias('policy_number'),
    F.col("row1.member_no").alias('member_no'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row1.plan_id").alias('plan_id'),
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row1.cont_yymm").alias('cont_yymm'),
    F.col("row2.MBR_TYPE").alias('mbr_type'),
    F.lit(None).alias('benefit_code'),
    F.lit('Benefit').alias('benefit_type'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('N').alias('deletion_status'),
    F.lit('MAXIMUS').alias('source_application'),
    F.lit('BT_PLAN_LIMIT').alias('source_table')
)
    # --- tMap tMap_4
    _m = df_out2.alias('out2')
    _lk = df_row3.alias('row3')
    _m = _m.join(_lk, (F.col("out2.plan_id")).eqNullSafe(F.col("row3.key1")) & (F.col("out2.mbr_type")).eqNullSafe(F.col("row3.key2")), 'inner')
    df_out3 = _m.select(
    F.col("out2.policy_number").alias('policy_number'),
    F.col("out2.member_no").alias('member_no'),
    F.col("out2.create_datetime_src").alias('create_datetime_src'),
    F.col("out2.upd_datetime_src").alias('upd_datetime_src'),
    F.col("out2.replicationdatetime").alias('replicationdatetime'),
    F.col("out2.benefit_code").alias('benefit_code'),
    F.col("out2.benefit_type").alias('benefit_type'),
    F.col("row3.benefit_name").alias('benefit_name'),
    F.col("row3.M1").alias('benefit_limit'),
    F.col("out2.creation_date_and_time").alias('creation_date_and_time'),
    F.col("out2.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("out2.deletion_status").alias('deletion_status'),
    F.col("out2.source_application").alias('source_application'),
    F.col("out2.source_table").alias('source_table')
)
    # --- tPostgresqlOutput tDBOutput_1
    # @@STUB:N23a11887a9@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("N23a11887a9: tPostgresqlOutput tDBOutput_1, see todo.json")
    sj_tDBRow_1()  # SUBJOB_OK tDBInput_21 -> tDBRow_1

def sj_tDBConnection_5():
    """Talend subjob starting at tDBConnection_5."""
    globalMap["__current_component"] = 'tDBConnection_5'
    # --- tPostgresqlConnection tDBConnection_5 (stg_log_db)
    # tPostgresqlConnection tDBConnection_5: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_5 -> tDBInput_4
    sj_tJava_9()  # SUBJOB_OK tJava_5 -> tJava_9

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4
    df_row4 = by_position(read_sql(f"""
WITH plan_benefits AS (
  SELECT
    `PLAN_ID`,
    `ITEM_NO`,
    `BENEFIT`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN_BENEFIT
  WHERE
    `BENEFIT` IN ('T01', 'T03', 'T14', 'T33', 'T34', 'T35', 'T36', 'T37', 'T38', 'T39', 'T40')
    AND `NET_CAT` = 'H'
), plan_limits AS (
  SELECT
    `PLAN_ID`,
    `ITEM_NO`,
    `AMT_YR_PERC`,
    `MBR_TYPE`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BT_PLAN_LIMIT
  WHERE
    `LIMIT_TYPE` = 'H' AND `MBR_TYPE` IS NOT NULL
), joined_data AS (
  SELECT
    pb.`PLAN_ID`,
    pl.`MBR_TYPE`,
    pb.`BENEFIT`,
    pl.`AMT_YR_PERC`
  FROM plan_benefits AS pb
  JOIN plan_limits AS pl
    ON pb.`PLAN_ID` = pl.`PLAN_ID` AND pb.`ITEM_NO` = pl.`ITEM_NO`
)
SELECT
  `PLAN_ID`,
  `MBR_TYPE`,
  MAX(CASE WHEN `BENEFIT` = 'T01' THEN `AMT_YR_PERC` END) AS `T01`,
  MAX(CASE WHEN `BENEFIT` = 'T03' THEN `AMT_YR_PERC` END) AS `T03`,
  MAX(CASE WHEN `BENEFIT` = 'T14' THEN `AMT_YR_PERC` END) AS `T14`,
  MAX(CASE WHEN `BENEFIT` = 'T33' THEN `AMT_YR_PERC` END) AS `T33`,
  MAX(CASE WHEN `BENEFIT` = 'T34' THEN `AMT_YR_PERC` END) AS `T34`,
  MAX(CASE WHEN `BENEFIT` = 'T35' THEN `AMT_YR_PERC` END) AS `T35`,
  MAX(CASE WHEN `BENEFIT` = 'T36' THEN `AMT_YR_PERC` END) AS `T36`,
  MAX(CASE WHEN `BENEFIT` = 'T37' THEN `AMT_YR_PERC` END) AS `T37`,
  MAX(CASE WHEN `BENEFIT` = 'T38' THEN `AMT_YR_PERC` END) AS `T38`,
  MAX(CASE WHEN `BENEFIT` = 'T39' THEN `AMT_YR_PERC` END) AS `T39`,
  MAX(CASE WHEN `BENEFIT` = 'T40' THEN `AMT_YR_PERC` END) AS `T40`
FROM joined_data
GROUP BY
  `PLAN_ID`,
  `MBR_TYPE`
"""), ['PLAN_ID', 'MBR_TYPE', 'T01', 'T03', 'T14', 'T33', 'T34', 'T35', 'T36', 'T37', 'T38', 'T39', 'T40'])
    df_row4 = talend_schema(df_row4, [('PLAN_ID', 'String'), ('MBR_TYPE', 'String'), ('T01', 'BigDecimal'), ('T03', 'BigDecimal'), ('T14', 'BigDecimal'), ('T33', 'BigDecimal'), ('T34', 'BigDecimal'), ('T35', 'BigDecimal'), ('T36', 'BigDecimal'), ('T37', 'BigDecimal'), ('T38', 'BigDecimal'), ('T39', 'BigDecimal'), ('T40', 'BigDecimal')])
    # --- tPostgresqlOutput tDBOutput_2 (temp_data)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.temp_target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row4.select(F.col("PLAN_ID").alias("PLAN_ID"), F.col("MBR_TYPE").alias("MBR_TYPE"), F.col("T01").alias("T01"), F.col("T03").alias("T03"), F.col("T14").alias("T14"), F.col("T33").alias("T33"), F.col("T34").alias("T34"), F.col("T35").alias("T35"), F.col("T36").alias("T36"), F.col("T37").alias("T37"), F.col("T38").alias("T38"), F.col("T39").alias("T39"), F.col("T40").alias("T40")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.member_benefit_limit_hist (
  policy_number,
  member_no,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  benefit_code,
  benefit_type,
  benefit_name,
  benefit_limit,
  creation_date_and_time,
  last_updated_date_and_time,
  deletion_status,
  source_application,
  source_table
)
SELECT
  policy_number,
  member_no,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  benefit_code,
  benefit_type,
  benefit_name,
  benefit_limit,
  creation_date_and_time,
  last_updated_date_and_time,
  deletion_status,
  source_application,
  source_table
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.member_benefit_limit
WHERE
  source_application = 'MAXIMUS' AND last_updated_date_and_time >= '{context.last_load_date}'
""")
    sj_tJava_10()  # SUBJOB_OK tDBRow_1 -> tJava_10

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2
    # TRUNCATE -> DELETE FROM (same effect on Delta)
    run_sql(f"""
DELETE FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.temp_target_table_name1}`
""")
    sj_tDBInput_15()  # COMPONENT_OK tDBRow_2 -> tDBInput_15

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    # tJava tJava_6 is deactivated in Talend
    pass

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_7 -> tDBInput_2
    sj_tJava_8()  # SUBJOB_OK tJava_7 -> tJava_8

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_8 -> tJava_5

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row5 = by_position(read_sql(f"""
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
) AS ab /* select '2026-04-20 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row5 = talend_schema(df_row5, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row5 = _r.asDict()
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
    sj_tDBInput_5()  # COMPONENT_OK tJavaRow_1 -> tDBInput_5

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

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
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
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
    df_row6 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row6.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (policy_member_master)
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(a.last_updated_date_and_time) AS last_load_date2
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_master AS a
INNER JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS b
  ON a.policy_number = b.policy_number
WHERE
  a.source_application = 'MAXIMUS'
"""), ['last_load_date2'])
    df_row7 = talend_schema(df_row7, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))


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
