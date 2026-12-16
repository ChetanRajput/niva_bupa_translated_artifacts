# Databricks notebook source
# Translated from Talend job main_policy_master_maximus_global 0.28 (main_policy_master_maximus_global/process/main_policy_master_maximus_global_0.28.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'main_policy_master_maximus_global'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'config_file_path': 'String',
 'last_load_date': 'String',
 'saltkey': 'String',
 'endtime': 'Date',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'proceed_flag': 'Boolean',
 'last_load_date_control_lookup': 'String',
 'last_load_date_control_main': 'String',
 'where': 'String',
 'lookup_table_data_change': 'Boolean',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'max_rejection_id': 'Integer',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbserver': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbmainschema2': 'String',
 'targetdbmainschema3': 'String',
 'targetdbmainschema4': 'String',
 'targetdbserver': 'String',
 'toemail': 'String',
 'targetdbdatabase1': 'String',
 'targetdbmainschema1': 'String',
 'targetdblogschema1': 'String',
 'incremental_end_datetime': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'maximus',
 'source_table_name': '',
 'table_name': '',
 'target_table_name': 'policy_master',
 'config_file_path': '"/home/nivanewbi/context_policy_master.csv"',
 'last_load_date': '',
 'saltkey': '',
 'endtime': None,
 'source_system2': 'phoenix',
 'sourcedbmainschema2': 'PHOENIX',
 'proceed_flag': None,
 'last_load_date_control_lookup': '',
 'last_load_date_control_main': '',
 'where': '',
 'lookup_table_data_change': None,
 'dayscount': None,
 'enddateload': '',
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'max_rejection_id': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbserver': '172.23.119.185',
 'startdateload': '',
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbmainschema2': 'cur_mdm_master',
 'targetdbmainschema3': '',
 'targetdbmainschema4': '',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'targetdbdatabase1': 'postgres',
 'targetdbmainschema1': 'cur_sales',
 'targetdblogschema1': 'log_db',
 'incremental_end_datetime': '',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'hist_table_name': 'policy_master_hist'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.secretkey = get_secret(dbutils, 'secretkey', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword1 = get_secret(dbutils, 'targetdbpassword1', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # only comments
    if (not context.incrementalload):  # RunIf tJava_2 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_2 -> tJava_8
        sj_tJava_8()
    sj_tJava_5()  # SUBJOB_OK tJava_2 -> tJava_5

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
    _m = df_row3.alias('row3')
    df_copyOfout1 = _m.select(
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
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tJavaRow tJavaRow_1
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
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_13()  # SUBJOB_OK tJava_3 -> tJava_13

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_9_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_2
    sj_tJava_1()  # SUBJOB_OK tJava_5 -> tJava_1

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_7 -> tDBInput_4
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = True
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_INSERTED'] = int('0')
    globalMap['recordCount'] = int('0')
    context.source_table_name = 'MR_CONTRACT'
    context.proceed_flag = False
    context.lookup_table_data_change = False
    globalMap['tDBOutput_3_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_10_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_11_NB_LINE_INSERTED'] = int('0')
    globalMap['rejectionCount'] = int('0')
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tLibraryLoad_1()  # COMPONENT_OK tJava_10 -> tLibraryLoad_1
    sj_tJava_3()  # SUBJOB_OK tJava_10 -> tJava_3

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_1 -> tJava_11
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_ods)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_12()  # COMPONENT_ERROR tDBConnection_3 -> tJava_12
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_4 -> tDBConnection_2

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

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_11 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_12 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
/* select max(last_load_date) as last_load_date from \"log_db\".\"control\" */
/* where \"job_name\" = '{jobName}' and \"table_name\" = '{context.source_table_name}' and \"status\" = 'success' */
SELECT
  MIN(last_load_date) AS last_load_date
FROM (
  SELECT
    MAX(created_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  /* \"log_db\".\"control\" */
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
  UNION ALL
  SELECT
    MAX(last_load_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  /* \"log_db\".\"control\" */
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
) AS ab
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_4()  # COMPONENT_OK tJavaRow_2 -> tJava_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat('Source table : ', context.source_table_name)))
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.target_table_name), ' :'), context.last_load_date)))
    print(jstr(jconcat('incremental load : ', context.incrementalload)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_3

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_1
    sj_tJava_9()  # SUBJOB_OK tJava_6 -> tJava_9

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_1 -> tDBRow_1

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_1 -> tDBInput_2
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    # COMPONENT_OK -> tDBInput_16 is deactivated
    sj_tJava_2()  # SUBJOB_OK tJava_13 -> tJava_2

def sj_tDBInput_16():
    """Talend subjob starting at tDBInput_16."""
    globalMap["__current_component"] = 'tDBInput_16'
    # --- tPostgresqlInput tDBInput_16 (rejected_records)
    # tPostgresqlInput tDBInput_16 is deactivated in Talend
    # --- tJavaRow tJavaRow_4 (max_rejection_id)
    # tJavaRow tJavaRow_4 is deactivated in Talend
    pass

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    # --- tPostgresqlConnection tDBConnection_2 (postgre_ods_101)
    # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_5()  # COMPONENT_OK tDBConnection_2 -> tDBConnection_5

def sj_tDBConnection_5():
    """Talend subjob starting at tDBConnection_5."""
    globalMap["__current_component"] = 'tDBConnection_5'
    # --- tPostgresqlConnection tDBConnection_5 (test_log_db)
    # tPostgresqlConnection tDBConnection_5: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_12
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_employee_master_f = by_position(read_sql(f"""
SELECT
  UPPER(`employee_master`.`employee_code`) AS `employee_code`,
  CASE
    WHEN REGEXP_LIKE(`employee_master`.`sub_channel_id`, '^\\\\d+(\\\\.\\\\d+)?$')
    THEN CAST(CAST(`employee_master`.`sub_channel_id` AS INT) AS STRING)
    ELSE `employee_master`.`sub_channel_id`
  END AS sub_channel_id
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master /* LIMIT 100 */
"""), ['employee_code', 'sub_channel_id'])
    df_employee_master_f = talend_schema(df_employee_master_f, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_14
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_excel = by_position(read_sql(f"""
SELECT
  COALESCE(`agent_code`, '') AS `agent_code`, /*  \"agent_to_channel_temp\".\"agent_code\", */
  CASE
    WHEN REGEXP_LIKE(`agent_to_channel_temp`.`sub_channel_id`, '^\\\\d+(\\\\.\\\\d+)?$')
    THEN CAST(CAST(`agent_to_channel_temp`.`sub_channel_id` AS INT) AS STRING)
    ELSE `agent_to_channel_temp`.`sub_channel_id`
  END AS sub_channel_id
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
"""), ['agent_code', 'sub_channel_id'])
    df_excel = talend_schema(df_excel, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    # --- tPostgresqlInput tDBInput_20
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row23 = by_position(read_sql(f"""
SELECT
  NB.`CONT_NO` AS cont_no,
  NB.`EFF_DATE` AS eff_date
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS NB
WHERE
  NB.`RENEW_YEAR_NO` = '00' AND NB.`CONT_NO` NOT LIKE '3%'
"""), ['cont_no', 'eff_date'])
    df_row23 = talend_schema(df_row23, [('cont_no', 'String'), ('eff_date', 'Date')])
    # --- tPostgresqlInput tDBInput_21
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row22 = by_position(read_sql(f"""
SELECT
  prev.`CONT_NO` AS cont_no,
  CAST(prev.`RENEW_YEAR_NO` AS INT) AS renew_year_no,
  prev.`CONT_YYMM` AS contyymm,
  prev.`CONT_NO` || SUBSTRING(prev.`CONT_YYMM`, 1, 4) || prev.`RENEW_YEAR_NO` AS previous_policy_no
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS prev
WHERE
  prev.`CONT_NO` NOT LIKE '3%'
"""), ['cont_no', 'renew_year_no', 'contyymm', 'previous_policy_no'])
    df_row22 = talend_schema(df_row22, [('cont_no', 'String'), ('renew_year_no', 'Integer'), ('contyymm', 'String'), ('previous_policy_no', 'String')])
    # --- tPostgresqlInput tDBInput_24 (channel_master_f)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row27 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN REGEXP_LIKE(`sub_channel_id`, '^[0-9]+$')
    THEN TRIM(LEADING '0' FROM `sub_channel_id`)
    ELSE `sub_channel_id`
  END AS sub_channel_id,
  `channel_name`,
  `sub_channel_name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row27 = talend_schema(df_row27, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_4
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  `MR_CONTRACT`.`CONT_NO`, /* Base Table: MR_CONTRACT */
  `MR_CONTRACT`.`CONT_YYMM`,
  `MR_CONTRACT`.`EFF_DATE`,
  `MR_CONTRACT`.`END_DATE`,
  `MR_CONTRACT`.`AGT_BRK_CODE`,
  `MR_CONTRACT`.`CRT_DATE`,
  `MR_CONTRACT`.`UPD_DATE`,
  `MR_CONTRACT`.`REPLICATIONDATETIME`,
  `MR_CONTRACT`.`RENEW_YEAR_NO`,
  `MR_CONTRACT`.`PIVOTAL_APP_ID`,
  `MR_CONTRACT`.`APP_NO`,
  `MR_CONTRACT`.`EFF_PERIOD`,
  `MR_CONTRACT`.`SRVC_AGT_BRK_CODE`,
  `MR_CONTRACT`.`STATUS`,
  `MR_CONTRACT`.`PROD_TYPE`,
  `MR_CONTRACT`.`TERM_REINST_PROC_DATE`,
  `MR_CONTRACT`.`TERM_DATE`,
  `MR_CONTRACT`.`TERM_REASON`,
  `MR_CONTRACT`.`CONT_NO` || SUBSTRING(`MR_CONTRACT`.`CONT_YYMM`, 1, 4) || `MR_CONTRACT`.`RENEW_YEAR_NO` AS concat_key,
  CASE
    WHEN `MR_CUSTOMER_TBL`.`IS_MASTER_POLICY_CONCEPT` IN (2, 4)
    THEN 'B2O'
    WHEN `MR_CUSTOMER_TBL`.`IS_MASTER_POLICY_CONCEPT` IS NULL
    THEN 'B2B'
  END AS business_model_s002, /* Lookup Table 1: MR_CUSTOMER_TBL */
  `MR_CUSTOMER_TBL`.`PIVOTAL_ID`,
  `MR_CUSTOMER_TBL`.`IS_MASTER_POLICY_CONCEPT`,
  `MR_CUSTOMER_TBL`.`CUST_NAME`,
  `BF_TXN_TYPE_GL`.`TXN_TYPE`, /* Lookup Table 2: BF_TXN_TYPE_GL */
  CASE
    WHEN REGEXP_LIKE(`AGT_BRK_CHANNEL`, '^\\\\d+(\\\\.\\\\d+)?$')
    THEN CAST(CAST(`AGT_BRK_CHANNEL` AS INT) AS STRING)
    ELSE `AGT_BRK_CHANNEL`
  END AS `AGT_BRK_CHANNEL`,
  `MR_CONTRACT`.`BILL_CYCLE`,
  CAST(`MR_CONTRACT`.`RENEW_YEAR_NO` AS INT) - 1 AS renew_year_no_upd,
  CASE
    WHEN `MR_CONTRACT`.`ISMHP` = 'Y' AND `MR_CONTRACT`.`PROD_TYPE` = 'GTPA'
    THEN 'MHP'
    WHEN `MR_CONTRACT`.`ISMHP` IS NULL AND `MR_CONTRACT`.`PROD_TYPE` = 'GTPA'
    THEN 'GTPA'
    WHEN `MR_CONTRACT`.`ISMHP` = 'Y' AND `MR_CONTRACT`.`PROD_TYPE` IN ('GTRM', 'GTCC')
    THEN 'MHP'
    WHEN `MR_CONTRACT`.`ISGCC` = 'Y' AND `MR_CONTRACT`.`PROD_TYPE` IN ('GTRM', 'GTCC')
    THEN 'GCC'
    WHEN `MR_CONTRACT`.`ISGCI` = 'Y' AND `MR_CONTRACT`.`PROD_TYPE` IN ('GTRM', 'GTCC')
    THEN 'GCI'
    WHEN `MR_CONTRACT`.`ISGHS` = 'Y' AND `MR_CONTRACT`.`PROD_TYPE` IN ('GTRM', 'GTCC')
    THEN 'GHS'
    WHEN `MR_CONTRACT`.`PROD_TYPE` IN ('GTRM', 'GTCC')
    THEN 'GHI'
    ELSE NULL
  END AS `product_code_mrr`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS `MR_CONTRACT`
/* Join with MR_CUSTOMER_TBL */
LEFT JOIN (
  SELECT
    `CONT_NO`,
    `IS_MASTER_POLICY_CONCEPT`,
    `CUST_NAME`,
    `PIVOTAL_ID`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL
) AS `MR_CUSTOMER_TBL`
  ON `MR_CONTRACT`.`CONT_NO` = `MR_CUSTOMER_TBL`.`CONT_NO`
/* Join with BF_TXN_TYPE_GL */
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_TXN_TYPE_GL AS `BF_TXN_TYPE_GL`
  ON `MR_CONTRACT`.`TERM_REASON` = `BF_TXN_TYPE_GL`.`TXN_TYPE_CODE`
WHERE
  `MR_CONTRACT`.`CONT_NO` NOT LIKE '3%'
  AND `MR_CONTRACT`.`CRT_DATE` >= '2020-04-01 00:00:00' /*  AND \"MR_CONTRACT\".\"UPD_DATE\" <= '2024-09-25' */ /* ORDER BY */ /* \"MR_CONTRACT\".\"CONT_NO\", \"MR_CONTRACT\".\"CRT_DATE\" ASC */
"""), ['CONT_NO', 'CONT_YYMM', 'EFF_DATE', 'END_DATE', 'AGT_BRK_CODE', 'CRT_DATE', 'UPD_DATE', 'REPLICATIONDATETIME', 'RENEW_YEAR_NO', 'PIVOTAL_APP_ID', 'APP_NO', 'EFF_PERIOD', 'SRVC_AGT_BRK_CODE', 'STATUS', 'PROD_TYPE', 'TERM_REINST_PROC_DATE', 'TERM_DATE', 'TERM_REASON', 'concat_key', 'business_model_s002', 'PIVOTAL_ID', 'IS_MASTER_POLICY_CONCEPT', 'CUST_NAME', 'TXN_TYPE', 'AGT_BRK_CHANNEL', 'BILL_CYCLE', 'renew_year_no_upd', 'product_code_mrr'])
    df_row1 = talend_schema(df_row1, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('EFF_DATE', 'Date'), ('END_DATE', 'Date'), ('AGT_BRK_CODE', 'String'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('REPLICATIONDATETIME', 'Date'), ('RENEW_YEAR_NO', 'String'), ('PIVOTAL_APP_ID', 'String'), ('APP_NO', 'String'), ('EFF_PERIOD', 'String'), ('SRVC_AGT_BRK_CODE', 'String'), ('STATUS', 'String'), ('PROD_TYPE', 'String'), ('TERM_REINST_PROC_DATE', 'Date'), ('TERM_DATE', 'Date'), ('TERM_REASON', 'String'), ('concat_key', 'String'), ('business_model_s002', 'String'), ('PIVOTAL_ID', 'String'), ('IS_MASTER_POLICY_CONCEPT', 'String'), ('CUST_NAME', 'String'), ('TXN_TYPE', 'String'), ('AGT_BRK_CHANNEL', 'String'), ('BILL_CYCLE', 'String'), ('renew_year_no_upd', 'Integer'), ('product_code_mrr', 'String')])
    # --- tPostgresqlInput tDBInput_5
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row2 = by_position(read_sql(f"""
SELECT
  UPPER(`agent_hierarchy`.`agent_code`) AS `agent_code`,
  UPPER(`agent_hierarchy`.`agent_supervisor`) AS `agent_supervisor`,
  `agent_hierarchy`.`agent_sales_branch`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_hierarchy /* LIMIT 100 */
"""), ['agent_code', 'agent_supervisor', 'agent_sales_branch'])
    df_row2 = talend_schema(df_row2, [('agent_code', 'String'), ('agent_supervisor', 'String'), ('agent_sales_branch', 'String')])
    # --- tPostgresqlInput tDBInput_6 (policy_member_premium)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MIN(`transaction_date`) AS transaction_date,
  `cont_no`,
  `cont_yymm`,
  SUM(policy_nol) AS policy_nol,
  SUM(policy_gwp) AS net_premium,
  SUM(gross_premium) AS gross_premium
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
WHERE
  source_application = 'Maximus'
  AND COALESCE(UPPER(transaction_status), 'F') = 'F'
  AND (
    deletion_status <> 'Y' OR deletion_status IS NULL
  )
GROUP BY
  `cont_no`,
  `cont_yymm`
"""), ['transaction_date', 'cont_no', 'cont_yymm', 'policy_nol', 'net_premium', 'gross_premium'])
    df_row7 = talend_schema(df_row7, [('transaction_date', 'Date'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('policy_nol', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('gross_premium', 'BigDecimal')])
    # --- tPostgresqlInput tDBInput_7 (channel_master_f)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_channel_master_f = by_position(read_sql(f"""
SELECT
  CASE
    WHEN REGEXP_LIKE(`sub_channel_id`, '^[0-9]+$')
    THEN TRIM(LEADING '0' FROM `sub_channel_id`)
    ELSE `sub_channel_id`
  END AS sub_channel_id,
  `channel_name`,
  `sub_channel_name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_channel_master_f = talend_schema(df_channel_master_f, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    # --- tPostgresqlInput tDBInput_8
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row12 = by_position(read_sql(f"""
SELECT
  UPPER(`agent_master`.`agent_code`) AS `agent_code`,
  `agent_master`.`agent_channel`,
  `agent_master`.`agent_name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_master /* LIMIT 100 */
"""), ['agent_code', 'agent_channel', 'agent_name'])
    df_row12 = talend_schema(df_row12, [('agent_code', 'String'), ('agent_channel', 'String'), ('agent_name', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['cont_no', 'cont_yymm'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.CONT_NO")).eqNullSafe(F.col("row7.cont_no")) & (F.col("row1.CONT_YYMM")).eqNullSafe(F.col("row7.cont_yymm")), 'left')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.AGT_BRK_CODE")).eqNullSafe(F.col("row12.agent_code")), 'left')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.AGT_BRK_CODE")).eqNullSafe(F.col("row2.agent_code")), 'left')
    _lk = df_employee_master_f.alias('employee_master_f')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.agent_supervisor")).eqNullSafe(F.col("employee_master_f.employee_code")), 'left')
    _lk = df_excel.alias('excel')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row1.AGT_BRK_CODE")), F.lit('')).otherwise(F.col("row1.AGT_BRK_CODE"))).eqNullSafe(F.col("excel.agent_code")), 'left')
    _lk = df_channel_master_f.alias('channel_master_f')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(((~ISNULL(F.col("excel.sub_channel_id"))) & (~F.coalesce(F.lit('') == F.col("excel.sub_channel_id"), F.lit(False)))), F.when(F.col("excel.sub_channel_id").rlike("^(?:" + '^0+\\d+$' + ")$"), F.regexp_replace(F.col("excel.sub_channel_id"), '^((?s:.*?))(?:^0+)', '$1')).otherwise(F.col("excel.sub_channel_id"))).otherwise(F.when(((F.col("row1.AGT_BRK_CHANNEL").isNotNull() & (F.length(TRIM(F.col("row1.AGT_BRK_CHANNEL"))) != F.lit(0))) & (ISNULL(F.col("row2.agent_supervisor")) | F.coalesce(F.lit('') == F.col("row2.agent_supervisor"), F.lit(False)))), F.when(F.col("row1.AGT_BRK_CHANNEL").rlike("^(?:" + '^0+\\d+$' + ")$"), F.regexp_replace(F.col("row1.AGT_BRK_CHANNEL"), '^((?s:.*?))(?:^0+)', '$1')).otherwise(F.col("row1.AGT_BRK_CHANNEL"))).otherwise(F.when(((~ISNULL(F.col("employee_master_f.sub_channel_id"))) & (~F.coalesce(F.lit('') == F.col("employee_master_f.sub_channel_id"), F.lit(False)))), F.when(F.col("employee_master_f.sub_channel_id").rlike("^(?:" + '^0+\\d+$' + ")$"), F.regexp_replace(F.col("employee_master_f.sub_channel_id"), '^((?s:.*?))(?:^0+)', '$1')).otherwise(F.col("employee_master_f.sub_channel_id"))).otherwise(F.lit(None))))).eqNullSafe(F.col("channel_master_f.sub_channel_id")), 'left')
    _lk = df_row22.alias('row22')
    _lk = dedupe_lookup(_lk, ['cont_no', 'renew_year_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.CONT_NO")).eqNullSafe(F.col("row22.cont_no")) & (F.col("row1.renew_year_no_upd")).eqNullSafe(F.col("row22.renew_year_no")), 'left')
    _lk = df_row23.alias('row23')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.CONT_NO")).eqNullSafe(F.col("row23.cont_no")), 'left')
    _lk = df_row27.alias('row27')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when((F.col("row1.AGT_BRK_CHANNEL").isNotNull() & (F.length(TRIM(F.col("row1.AGT_BRK_CHANNEL"))) != F.lit(0))), F.when(F.col("row1.AGT_BRK_CHANNEL").rlike("^(?:" + '^0+\\d+$' + ")$"), F.regexp_replace(F.col("row1.AGT_BRK_CHANNEL"), '^((?s:.*?))(?:^0+)', '$1')).otherwise(F.col("row1.AGT_BRK_CHANNEL"))).otherwise(F.col("row1.AGT_BRK_CHANNEL"))).eqNullSafe(F.col("row27.sub_channel_id")), 'left')
    _m = _m.withColumn("__var_policy_status_s157", F.when((~ISNULL(F.col("row1.STATUS"))), F.when(F.coalesce(F.col("row1.STATUS") == F.lit('A'), F.lit(False)), F.lit('Active')).otherwise(F.when(F.col("row1.STATUS").isNull(), F.lit('Active')).otherwise(F.when(F.coalesce(F.col("row1.STATUS") == F.lit('T'), F.lit(False)), F.lit('Cancelled')).otherwise(F.when(F.coalesce(F.col("row1.STATUS") == F.lit('I'), F.lit(False)), F.lit('Inactive')).otherwise(F.lit('')))))).otherwise(F.lit('Active')))
    _m = _m.withColumn("__var_business_type_s005", F.when((F.col("row1.RENEW_YEAR_NO").isNotNull() | (~F.coalesce(F.lit('') == F.col("row1.RENEW_YEAR_NO"), F.lit(False)))), F.when(F.coalesce(F.lit('00') == F.col("row1.RENEW_YEAR_NO"), F.lit(False)), F.lit('NEW')).otherwise(F.lit('RENEWAL'))).otherwise(F.lit('RENEWAL')))
    _m = _m.withColumn("__var_policy_inception_date_s146", F.lit(None).cast('timestamp'))  # empty Var: null like Talend
    _m = _m.withColumn("__var_policy_issuance_date_s153", F.when(F.col("row7.transaction_date").isNotNull(), formatDate('yyyy-MM-dd HH:mm:ss', F.col("row7.transaction_date"))).otherwise(F.lit(None)))
    _m = _m.withColumn("__var_agent_channel", F.when((~ISNULL(F.col("row1.AGT_BRK_CODE"))), F.col("row12.agent_channel")).otherwise(F.lit('Direct')))
    _m = _m.withColumn("__var_net_premium", F.when((~ISNULL(F.col("row7.net_premium"))), F.col("row7.net_premium")).otherwise(F.lit(Decimal(0))))
    _m = _m.withColumn("__var_gross_premium", F.when((~ISNULL(F.col("row7.gross_premium"))), F.col("row7.gross_premium")).otherwise(F.lit(Decimal(0))))
    _m = _m.withColumn("__var_policy_nol", F.when((~ISNULL(F.col("row7.policy_nol"))), F.col("row7.policy_nol")).otherwise(F.lit(Decimal(0))))
    _m = _m.withColumn("__var_entity", F.when((F.col("row1.IS_MASTER_POLICY_CONCEPT").isNotNull() | (~F.coalesce(F.lit('') == F.col("row1.IS_MASTER_POLICY_CONCEPT"), F.lit(False)))), F.when((F.coalesce(F.lit('2') == F.col("row1.IS_MASTER_POLICY_CONCEPT"), F.lit(False)) | F.coalesce(F.lit('4') == F.col("row1.IS_MASTER_POLICY_CONCEPT"), F.lit(False))), F.col("row12.agent_name")).otherwise(F.col("row1.CUST_NAME"))).otherwise(F.col("row1.CUST_NAME")))
    df_copyOfnxt = _m.select(
    F.col("row1.concat_key").alias('policy_number_s141'),
    F.col("row1.concat_key").alias('master_policy_number_s143'),
    F.col("row1.PIVOTAL_APP_ID").alias('application_id_s007'),
    F.col("row1.APP_NO").alias('application_no_s006'),
    F.lit(None).alias('lob_s001'),
    F.col("row1.business_model_s002").alias('business_model_s002'),
    F.lit(None).alias('si_type_s003'),
    F.lit('GROUP').alias('product_type_s004'),
    F.col("__var_business_type_s005").alias('business_type_s005'),
    F.col("row1.PIVOTAL_ID").alias('customer_id_s013'),
    F.col("row1.CONT_NO").alias('cont_no_s302'),
    F.col("row1.CONT_YYMM").alias('cont_yymm_s303'),
    F.col("row1.RENEW_YEAR_NO").alias('renew_year_no_s304'),
    F.when((~F.coalesce(F.col("row1.RENEW_YEAR_NO") == F.lit('00'), F.lit(False))), F.col("row22.previous_policy_no")).otherwise(F.lit(None)).alias('Previous_Policy_No'),
    F.lit(None).alias('Renewed__Policy_No'),
    F.col("__var_policy_status_s157").alias('policy_status_s157'),
    F.col("row23.eff_date").alias('policy_inception_date_s146'),
    F.col("row1.EFF_PERIOD").alias('policy_tenure_s147'),
    F.col("row1.EFF_DATE").alias('policy_start_date_s148'),
    F.col("row1.END_DATE").alias('policy_end_date_s150'),
    F.col("row1.PROD_TYPE").alias('product_code_s231'),
    F.lit(None).alias('sourcing_segment_name_s081'),
    F.lit(None).alias('sourcing_sub_segment_name_s082'),
    F.col("__var_policy_issuance_date_s153").alias('policy_issuance_date_s153'),
    F.lit(None).alias('port_flag_s018'),
    F.lit(None).alias('payment_frequency_s128'),
    F.col("row1.AGT_BRK_CODE").alias('agent_code_s063'),
    F.col("row2.agent_supervisor").alias('emp_code_s092'),
    F.lit(None).alias('split_flag_s360'),
    F.lit(None).alias('service_agent_code'),
    F.lit(None).alias('e_branch_code_s281'),
    F.lit(None).alias('partner_fls_s102'),
    F.lit(None).alias('sp_code_s103'),
    F.lit(None).alias('plan_id_s234'),
    F.lit(None).alias('city_name_s172'),
    F.when(((~ISNULL(F.col("channel_master_f.channel_name"))) & (F.length(TRIM(F.col("channel_master_f.channel_name"))) != F.lit(0))), F.col("channel_master_f.channel_name")).otherwise(F.col("row27.channel_name")).alias('channel_name_s079'),
    F.when(((~ISNULL(F.col("channel_master_f.sub_channel_name"))) & (F.length(TRIM(F.col("channel_master_f.sub_channel_name"))) != F.lit(0))), F.col("channel_master_f.sub_channel_name")).otherwise(F.col("row27.sub_channel_name")).alias('sub_channel_name_s080'),
    F.lit(None).alias('i_branch_name_s083'),
    F.lit(None).alias('i_branch_code_s084'),
    F.lit(None).alias('logical_unit_code_s085'),
    F.lit(None).alias('policy_si_s296'),
    F.col("__var_agent_channel").alias('agent_channel_s065'),
    F.col("__var_net_premium").alias('net_premium_s299'),
    F.col("__var_gross_premium").alias('gross_premium_s286'),
    F.col("__var_policy_nol").alias('policy_nol_s297'),
    F.when(F.col("row1.TERM_REINST_PROC_DATE").isNotNull(), F.col("row1.TERM_REINST_PROC_DATE")).otherwise(F.lit(None)).alias('policy_cancellation_date'),
    F.col("row1.TERM_DATE").alias('policy_cancellation_effective_date'),
    F.col("row1.TXN_TYPE").alias('policy_termination_reason'),
    F.lit(None).alias('email_start_date'),
    F.lit('Y').alias('is_master_policy_o007'),
    F.col("row1.CRT_DATE").alias('Create_DateTime_src'),
    F.col("row1.UPD_DATE").alias('Upd_DateTime_Src'),
    F.col("row1.REPLICATIONDATETIME").alias('replicationdatetime'),
    getCurrentDate().alias('created_date'),
    F.col("__var_entity").alias('entity'),
    getCurrentDate().alias('updated_date'),
    F.lit(None).alias('deletion_status'),
    F.lit('MAXIMUS').alias('source_application'),
    F.lit(None).alias('transaction_reporting_date'),
    F.col("row1.CRT_DATE").alias('create_date_source'),
    F.col("row1.CUST_NAME").alias('proposer_name'),
    F.col("row1.BILL_CYCLE").alias('BILL_CYCLE'),
    F.col("row1.product_code_mrr").alias('product_code_mrr')
)
    # --- tMap tMap_4 (segregating_input)
    _m = df_copyOfnxt.alias('copyOfnxt')
    _m = _m.withColumn("__var_policy_number_s141_flg", F.when(ISNULL(F.col("copyOfnxt.policy_number_s141")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_id_s007_flg", F.when(ISNULL(F.col("copyOfnxt.application_id_s007")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_no_s006_flg", F.when(ISNULL(F.col("copyOfnxt.application_no_s006")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_lob_s001_flg", F.when(ISNULL(F.col("copyOfnxt.lob_s001")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_business_model_flg", F.when(ISNULL(F.col("copyOfnxt.business_model_s002")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_si_type_s003", F.when(ISNULL(F.col("copyOfnxt.si_type_s003")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_product_type_s004", F.when(ISNULL(F.col("copyOfnxt.product_type_s004")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_business_type_s005", F.when(ISNULL(F.col("copyOfnxt.business_type_s005")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_customer_id_s013", F.when(ISNULL(F.col("copyOfnxt.customer_id_s013")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_cont_no_s302", F.when(ISNULL(F.col("copyOfnxt.cont_no_s302")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_cont_yymm_s303", F.when(ISNULL(F.col("copyOfnxt.cont_yymm_s303")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_renew_year_no_s304", F.when(ISNULL(F.col("copyOfnxt.renew_year_no_s304")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_status_s157", F.when(ISNULL(F.col("copyOfnxt.policy_status_s157")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_inception_date_s146", F.when(ISNULL(F.col("copyOfnxt.policy_inception_date_s146")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_tenure_s147", F.when(ISNULL(F.col("copyOfnxt.policy_tenure_s147")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_start_date_s148", F.when(ISNULL(F.col("copyOfnxt.policy_start_date_s148")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_end_date_s150", F.when(ISNULL(F.col("copyOfnxt.policy_end_date_s150")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_product_code_s231", F.when(ISNULL(F.col("copyOfnxt.product_code_s231")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_issuance_date_s153", F.when(ISNULL(F.col("copyOfnxt.policy_issuance_date_s153")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_payment_frequency_s128", F.when(ISNULL(F.col("copyOfnxt.payment_frequency_s128")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_agent_code_s063", F.when(ISNULL(F.col("copyOfnxt.agent_code_s063")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_emp_code_s092", F.when(ISNULL(F.col("copyOfnxt.emp_code_s092")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_service_agent_code", F.when(ISNULL(F.col("copyOfnxt.service_agent_code")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_e_branch_code_s281", F.when(ISNULL(F.col("copyOfnxt.e_branch_code_s281")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_plan_id_s234", F.when(ISNULL(F.col("copyOfnxt.plan_id_s234")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_channel_name_s079", F.when(ISNULL(F.col("copyOfnxt.channel_name_s079")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_sub_channel_name_s080", F.when(ISNULL(F.col("copyOfnxt.sub_channel_name_s080")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_i_branch_name_s083", F.when(ISNULL(F.col("copyOfnxt.i_branch_name_s083")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_i_branch_code_s084", F.when(ISNULL(F.col("copyOfnxt.i_branch_code_s084")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_si_s296", F.when(ISNULL(F.col("copyOfnxt.policy_si_s296")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_agent_channel_s065", F.when(ISNULL(F.col("copyOfnxt.agent_channel_s065")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_net_premium_s299", F.when(ISNULL(F.col("copyOfnxt.net_premium_s299")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_gross_premium_s286", F.when(ISNULL(F.col("copyOfnxt.gross_premium_s286")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_nol_s297", F.when(ISNULL(F.col("copyOfnxt.policy_nol_s297")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_entity", F.when(ISNULL(F.col("copyOfnxt.entity")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_mess_1", F.when((F.col("__var_policy_number_s141_flg") == F.lit(False)), F.lit('policy_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_2", F.when((F.col("__var_application_id_s007_flg") == F.lit(False)), F.lit('application_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_3", F.when((F.col("__var_application_no_s006_flg") == F.lit(False)), F.lit('application_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_4", F.when((F.col("__var_business_model_flg") == F.lit(False)), F.lit('business_model')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_5", F.when((F.col("__var_lob_s001_flg") == F.lit(False)), F.lit('lob')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_6", F.when((F.col("__var_si_type_s003") == F.lit(False)), F.lit('si_type')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_7", F.when((F.col("__var_product_type_s004") == F.lit(False)), F.lit('product_type')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_8", F.when((F.col("__var_business_type_s005") == F.lit(False)), F.lit('business_type')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_9", F.when((F.col("__var_customer_id_s013") == F.lit(False)), F.lit('customer_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_10", F.when((F.col("__var_cont_no_s302") == F.lit(False)), F.lit('cont_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_11", F.when((F.col("__var_cont_yymm_s303") == F.lit(False)), F.lit('cont_yymm')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_12", F.when((F.col("__var_renew_year_no_s304") == F.lit(False)), F.lit('renew_year_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_13", F.when((F.col("__var_policy_status_s157") == F.lit(False)), F.lit('policy_status')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_14", F.when((F.col("__var_policy_inception_date_s146") == F.lit(False)), F.lit('policy_inception_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_15", F.when((F.col("__var_policy_tenure_s147") == F.lit(False)), F.lit('policy_tenure')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_16", F.when((F.col("__var_policy_start_date_s148") == F.lit(False)), F.lit('policy_start_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_17", F.when((F.col("__var_policy_end_date_s150") == F.lit(False)), F.lit('policy_end_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_18", F.when((F.col("__var_product_code_s231") == F.lit(False)), F.lit('product_code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_19", F.when((F.col("__var_policy_issuance_date_s153") == F.lit(False)), F.lit('policy_issuance_date_s153')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_20", F.when((F.col("__var_payment_frequency_s128") == F.lit(False)), F.lit('payment_frequency_s128')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_21", F.when((F.col("__var_agent_code_s063") == F.lit(False)), F.lit('agent_code_s063')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_22", F.when((F.col("__var_emp_code_s092") == F.lit(False)), F.lit('emp_code_s092')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_23", F.when((F.col("__var_service_agent_code") == F.lit(False)), F.lit('service_agent_code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_24", F.when((F.col("__var_e_branch_code_s281") == F.lit(False)), F.lit('e_branch_code_s281')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_25", F.when((F.col("__var_plan_id_s234") == F.lit(False)), F.lit('plan_id_s234')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_26", F.when((F.col("__var_channel_name_s079") == F.lit(False)), F.lit('channel_name_s079')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_27", F.when((F.col("__var_sub_channel_name_s080") == F.lit(False)), F.lit('sub_channel_name_s080')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_28", F.when((F.col("__var_i_branch_name_s083") == F.lit(False)), F.lit('i_branch_name_s083')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_29", F.when((F.col("__var_i_branch_code_s084") == F.lit(False)), F.lit('i_branch_code_s084')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_30", F.when((F.col("__var_policy_si_s296") == F.lit(False)), F.lit('policy_si_s296')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_31", F.when((F.col("__var_agent_channel_s065") == F.lit(False)), F.lit('agent_channel_s065')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_32", F.when((F.col("__var_net_premium_s299") == F.lit(False)), F.lit('net_premium_s299')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_33", F.when((F.col("__var_gross_premium_s286") == F.lit(False)), F.lit('gross_premium_s286')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_34", F.when((F.col("__var_policy_nol_s297") == F.lit(False)), F.lit('policy_nol_s297')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_35", F.when((F.col("__var_entity") == F.lit(False)), F.lit('entity')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.lit(None).cast('boolean'))  # empty Var: null like Talend
    _m = _m.withColumn("__var_rejection_reason", F.lit(None).cast('string'))  # empty Var: null like Talend
    _m = _m.withColumn("__var_flg", F.lit(None).cast('boolean'))  # empty Var: null like Talend
    _m = _m.withColumn("__var_source_field", F.lit(None).cast('string'))  # empty Var: null like Talend
    _m = _m.withColumn("__var_rejection_id", F.lit(None).cast('int'))  # empty Var: null like Talend
    df_copyOfcopyOfmain_flow = _m.select(
    F.col("copyOfnxt.policy_number_s141").alias('policy_number'),
    F.col("copyOfnxt.master_policy_number_s143").alias('master_policy_number'),
    F.col("copyOfnxt.application_id_s007").alias('application_id'),
    F.col("copyOfnxt.application_no_s006").alias('application_no'),
    F.col("copyOfnxt.lob_s001").alias('lob'),
    F.col("copyOfnxt.business_model_s002").alias('business_model'),
    F.col("copyOfnxt.si_type_s003").alias('si_type'),
    F.col("copyOfnxt.product_type_s004").alias('product_type'),
    F.col("copyOfnxt.business_type_s005").alias('business_type'),
    F.col("copyOfnxt.customer_id_s013").alias('customer_id'),
    F.col("copyOfnxt.cont_no_s302").alias('cont_no'),
    F.col("copyOfnxt.cont_yymm_s303").alias('cont_yymm'),
    F.col("copyOfnxt.renew_year_no_s304").alias('renew_year_no'),
    F.col("copyOfnxt.Previous_Policy_No").alias('previous_policy_no'),
    F.lit(None).alias('renewed__policy_no'),
    F.col("copyOfnxt.policy_status_s157").alias('policy_status'),
    F.col("copyOfnxt.policy_inception_date_s146").alias('policy_inception_date'),
    F.when(ISNULL(F.col("copyOfnxt.policy_tenure_s147")), F.lit(jint(0))).otherwise(F.col("copyOfnxt.policy_tenure_s147").cast("long")).alias('policy_tenure'),
    F.col("copyOfnxt.policy_start_date_s148").alias('policy_start_date'),
    F.col("copyOfnxt.policy_end_date_s150").alias('policy_end_date'),
    F.col("copyOfnxt.product_code_s231").alias('product_code'),
    F.col("copyOfnxt.sourcing_segment_name_s081").alias('sourcing_segment_name'),
    F.col("copyOfnxt.sourcing_sub_segment_name_s082").alias('sourcing_sub_segment_name'),
    F.when(ISNULL(F.col("copyOfnxt.policy_issuance_date_s153")), F.lit(None)).otherwise(parseDate('yyyy-MM-dd HH:mm:ss', F.col("copyOfnxt.policy_issuance_date_s153"))).alias('policy_issuance_date'),
    F.when((F.col("copyOfnxt.port_flag_s018").isNotNull() & (~F.coalesce(F.lit('') == F.col("copyOfnxt.port_flag_s018"), F.lit(False)))), F.lit(True)).otherwise(F.lit(False)).alias('port_flag'),
    F.col("copyOfnxt.payment_frequency_s128").alias('payment_frequency'),
    F.col("copyOfnxt.agent_code_s063").alias('agent_code'),
    F.col("copyOfnxt.emp_code_s092").alias('emp_code'),
    F.col("copyOfnxt.split_flag_s360").alias('split_flag'),
    F.col("copyOfnxt.service_agent_code").alias('service_agent_code'),
    F.col("copyOfnxt.e_branch_code_s281").alias('e_branch_code'),
    F.col("copyOfnxt.partner_fls_s102").alias('partner_fls'),
    F.col("copyOfnxt.sp_code_s103").alias('sp_code'),
    F.col("copyOfnxt.plan_id_s234").alias('plan_id'),
    F.col("copyOfnxt.channel_name_s079").alias('channel_name'),
    F.col("copyOfnxt.sub_channel_name_s080").alias('sub_channel_name'),
    F.col("copyOfnxt.i_branch_name_s083").alias('i_branch_name'),
    F.col("copyOfnxt.i_branch_code_s084").alias('i_branch_code'),
    F.col("copyOfnxt.logical_unit_code_s085").alias('logical_unit_code'),
    F.col("copyOfnxt.policy_si_s296").alias('policy_si'),
    F.col("copyOfnxt.agent_channel_s065").alias('agent_channel'),
    F.col("copyOfnxt.net_premium_s299").alias('net_premium'),
    F.col("copyOfnxt.gross_premium_s286").alias('gross_premium'),
    F.col("copyOfnxt.policy_nol_s297").alias('policy_nol'),
    F.col("copyOfnxt.policy_cancellation_date").alias('policy_cancellation_date'),
    F.col("copyOfnxt.policy_cancellation_effective_date").alias('policy_cancellation_effective_date'),
    F.col("copyOfnxt.policy_termination_reason").alias('policy_termination_reason'),
    F.lit(None).alias('email_start_dat'),
    F.col("copyOfnxt.is_master_policy_o007").alias('is_master_policy'),
    F.col("copyOfnxt.Create_DateTime_src").alias('create_datetime_src'),
    F.col("copyOfnxt.Upd_DateTime_Src").alias('upd_datetime_src'),
    F.col("copyOfnxt.replicationdatetime").alias('replicationdatetime'),
    F.col("copyOfnxt.created_date").alias('creation_date_and_time'),
    F.col("copyOfnxt.entity").alias('entity_name'),
    F.col("copyOfnxt.updated_date").alias('upd_date'),
    F.col("copyOfnxt.deletion_status").alias('deletion_status'),
    F.col("copyOfnxt.source_application").alias('source_application'),
    F.col("copyOfnxt.proposer_name").alias('proposer_name'),
    F.col("copyOfnxt.BILL_CYCLE").alias('bill_cycle'),
    F.col("copyOfnxt.product_code_mrr").alias('product_code_mrr')
)
    # output copyOfcopyOfmandatory_rejected_flow is not connected
    # --- tPostgresqlOutput tDBOutput_1
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfcopyOfmain_flow.select(F.col("policy_number").alias("policy_number"), F.col("master_policy_number").alias("master_policy_number"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("lob").alias("lob"), F.col("business_model").alias("business_model"), F.col("si_type").alias("si_type"), F.col("product_type").alias("product_type"), F.col("business_type").alias("business_type"), F.col("customer_id").alias("customer_id"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("renew_year_no").alias("renew_year_no"), F.col("previous_policy_no").alias("previous_policy_no"), F.col("renewed__policy_no").alias("renewed__policy_no"), F.col("policy_status").alias("policy_status"), F.col("policy_inception_date").alias("policy_inception_date"), F.col("policy_tenure").alias("policy_tenure"), F.col("policy_start_date").alias("policy_start_date"), F.col("policy_end_date").alias("policy_end_date"), F.col("product_code").alias("product_code"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("port_flag").alias("port_flag"), F.col("payment_frequency").alias("payment_frequency"), F.col("agent_code").alias("agent_code"), F.col("emp_code").alias("emp_code"), F.col("split_flag").alias("split_flag"), F.col("service_agent_code").alias("service_agent_code"), F.col("e_branch_code").alias("e_branch_code"), F.col("partner_fls").alias("partner_fls"), F.col("sp_code").alias("sp_code"), F.col("plan_id").alias("plan_id"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("i_branch_name").alias("i_branch_name"), F.col("i_branch_code").alias("i_branch_code"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("policy_si").alias("policy_si"), F.col("agent_channel").alias("agent_channel"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("policy_nol").alias("policy_nol"), F.col("policy_cancellation_date").alias("policy_cancellation_date"), F.col("policy_cancellation_effective_date").alias("policy_cancellation_effective_date"), F.col("policy_termination_reason").alias("policy_termination_reason"), F.col("email_start_dat").alias("email_start_dat"), F.col("is_master_policy").alias("is_master_policy"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("entity_name").alias("entity_name"), F.col("upd_date").alias("upd_date"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("proposer_name").alias("proposer_name"), F.col("bill_cycle").alias("bill_cycle"), F.col("product_code_mrr").alias("product_code_mrr")), _t, 'INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tWriteJSONField_2():
    """Talend subjob starting at tWriteJSONField_2."""
    globalMap["__current_component"] = 'tWriteJSONField_2'
    # --- tPostgresqlOutput tDBOutput_3 (mandatory_rejected_records)
    # tPostgresqlOutput tDBOutput_3 is deactivated in Talend
    # --- tMap tMap_6 (invalid_record_without_data)
    # tMap tMap_6 is deactivated in Talend
    # --- tWriteJSONField tWriteJSONField_2 (mandatory_record_json)
    # tWriteJSONField tWriteJSONField_2 is deactivated in Talend
    pass

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (max_date)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row26 = by_position(read_sql(f"""
SELECT
  MAX(upd_datetime_src) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  source_application = 'MAXIMUS' AND is_master_policy = 'Y'
"""), ['last_load_date'])
    df_row26 = talend_schema(df_row26, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row26.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row26 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_10 (policy_member_premium)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row15 = by_position(read_sql(f"""
SELECT
  MIN(`transaction_date`) AS transaction_date,
  `cont_no`,
  `cont_yymm`,
  SUM(policy_nol) AS policy_nol,
  SUM(policy_gwp) AS net_premium,
  SUM(gross_premium) AS gross_premium
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_member_premium
WHERE
  source_application = 'Maximus' AND COALESCE(UPPER(transaction_status), 'F') = 'F'
GROUP BY
  `cont_no`,
  `cont_yymm`
"""), ['transaction_date', 'cont_no', 'cont_yymm', 'policy_nol', 'net_premium', 'gross_premium'])
    df_row15 = talend_schema(df_row15, [('transaction_date', 'Date'), ('cont_no', 'String'), ('cont_yymm', 'String'), ('policy_nol', 'BigDecimal'), ('net_premium', 'BigDecimal'), ('gross_premium', 'BigDecimal')])
    df_row15 = java_trim(df_row15, ['cont_no', 'cont_yymm'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_11 (channel_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row17 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN REGEXP_LIKE(`sub_channel_id`, '^[0-9]+$')
    THEN TRIM(LEADING '0' FROM `sub_channel_id`)
    ELSE `sub_channel_id`
  END AS sub_channel_id,
  `channel_name`,
  `sub_channel_name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row17 = talend_schema(df_row17, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    df_row17 = java_trim(df_row17, ['sub_channel_id', 'channel_name', 'sub_channel_name'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_13
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row19 = by_position(read_sql(f"""
SELECT
  UPPER(`agent_master`.`agent_code`) AS `agent_code`,
  `agent_master`.`agent_channel`,
  `agent_master`.`agent_name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_master /* LIMIT 100 */
"""), ['agent_code', 'agent_channel', 'agent_name'])
    df_row19 = talend_schema(df_row19, [('agent_code', 'String'), ('agent_channel', 'String'), ('agent_name', 'String')])
    df_row19 = java_trim(df_row19, ['agent_code', 'agent_channel', 'agent_name'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_15
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row20 = by_position(read_sql(f"""
SELECT
  UPPER(`employee_master`.`employee_code`) AS `employee_code`,
  CASE
    WHEN REGEXP_LIKE(`employee_master`.`sub_channel_id`, '^\\\\d+(\\\\.\\\\d+)?$')
    THEN CAST(CAST(`employee_master`.`sub_channel_id` AS INT) AS STRING)
    ELSE `employee_master`.`sub_channel_id`
  END AS sub_channel_id /*  \"employee_master\".\"sub_channel_id\" */
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.employee_master /* LIMIT 100 */
"""), ['employee_code', 'sub_channel_id'])
    df_row20 = talend_schema(df_row20, [('employee_code', 'String'), ('sub_channel_id', 'String')])
    df_row20 = java_trim(df_row20, ['employee_code', 'sub_channel_id'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_17
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row21 = by_position(read_sql(f"""
SELECT
  COALESCE(`agent_code`, '') AS `agent_code`, /*  \"agent_to_channel_temp\".\"agent_code\", */
  CASE
    WHEN REGEXP_LIKE(`agent_to_channel_temp`.`sub_channel_id`, '^\\\\d+(\\\\.\\\\d+)?$')
    THEN CAST(CAST(`agent_to_channel_temp`.`sub_channel_id` AS INT) AS STRING)
    ELSE `agent_to_channel_temp`.`sub_channel_id`
  END AS sub_channel_id /*  \"agent_to_channel_temp\".\"sub_channel_id\" */
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.agent_to_channel_temp
"""), ['agent_code', 'sub_channel_id'])
    df_row21 = talend_schema(df_row21, [('agent_code', 'String'), ('sub_channel_id', 'String')])
    df_row21 = java_trim(df_row21, ['agent_code', 'sub_channel_id'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_18 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row11 = by_position(read_sql(f"""
SELECT
  cont_no,
  policy_start_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
WHERE
  business_model <> 'B2C'
  AND source_application = 'MAXIMUS'
  AND is_master_policy = 'Y'
  AND deletion_status = 'N'
  AND business_type = 'NEW'
  AND policy_start_date IS NOT NULL
"""), ['cont_no', 'policy_start_date'])
    df_row11 = talend_schema(df_row11, [('cont_no', 'String'), ('policy_start_date', 'Date')])
    df_row11 = java_trim(df_row11, ['cont_no'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_22
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row24 = by_position(read_sql(f"""
SELECT
  prev.`CONT_NO` AS cont_no,
  CAST(prev.`RENEW_YEAR_NO` AS INT) AS renew_year_no,
  prev.`CONT_YYMM` AS contyymm,
  prev.`CONT_NO` || SUBSTRING(prev.`CONT_YYMM`, 1, 4) || prev.`RENEW_YEAR_NO` AS previous_policy_no
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS prev
WHERE
  prev.`CONT_NO` NOT LIKE '3%'
"""), ['cont_no', 'renew_year_no', 'contyymm', 'previous_policy_no'])
    df_row24 = talend_schema(df_row24, [('cont_no', 'String'), ('renew_year_no', 'Integer'), ('contyymm', 'String'), ('previous_policy_no', 'String')])
    df_row24 = java_trim(df_row24, ['cont_no', 'contyymm', 'previous_policy_no'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_23
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row25 = by_position(read_sql(f"""
SELECT
  NB.`CONT_NO` AS cont_no,
  NB.`EFF_DATE` AS eff_date
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS NB
WHERE
  NB.`RENEW_YEAR_NO` = '00' AND NB.`CONT_NO` NOT LIKE '3%'
"""), ['cont_no', 'eff_date'])
    df_row25 = talend_schema(df_row25, [('cont_no', 'String'), ('eff_date', 'Date')])
    df_row25 = java_trim(df_row25, ['cont_no'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_25 (channel_master_f)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row28 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN REGEXP_LIKE(`sub_channel_id`, '^[0-9]+$')
    THEN TRIM(LEADING '0' FROM `sub_channel_id`)
    ELSE `sub_channel_id`
  END AS sub_channel_id,
  `channel_name`,
  `sub_channel_name`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.channel_master
"""), ['sub_channel_id', 'channel_name', 'sub_channel_name'])
    df_row28 = talend_schema(df_row28, [('sub_channel_id', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String')])
    df_row28 = java_trim(df_row28, ['sub_channel_id', 'channel_name', 'sub_channel_name'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_3
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  `MR_CONTRACT`.`CONT_NO`, /* Base Table: MR_CONTRACT */
  `MR_CONTRACT`.`CONT_YYMM`,
  `MR_CONTRACT`.`EFF_DATE`,
  `MR_CONTRACT`.`END_DATE`,
  `MR_CONTRACT`.`AGT_BRK_CODE`,
  `MR_CONTRACT`.`CRT_DATE`,
  `MR_CONTRACT`.`UPD_DATE`,
  `MR_CONTRACT`.`REPLICATIONDATETIME`,
  `MR_CONTRACT`.`RENEW_YEAR_NO`,
  `MR_CONTRACT`.`PIVOTAL_APP_ID`,
  `MR_CONTRACT`.`APP_NO`,
  `MR_CONTRACT`.`EFF_PERIOD`,
  `MR_CONTRACT`.`SRVC_AGT_BRK_CODE`,
  `MR_CONTRACT`.`STATUS`,
  `MR_CONTRACT`.`PROD_TYPE`,
  `MR_CONTRACT`.`TERM_REINST_PROC_DATE`,
  `MR_CONTRACT`.`TERM_DATE`,
  `MR_CONTRACT`.`TERM_REASON`,
  `MR_CONTRACT`.`CONT_NO` || SUBSTRING(`MR_CONTRACT`.`CONT_YYMM`, 1, 4) || `MR_CONTRACT`.`RENEW_YEAR_NO` AS concat_key,
  CASE
    WHEN `MR_CUSTOMER_TBL`.`IS_MASTER_POLICY_CONCEPT` IN (2, 4)
    THEN 'B2O'
    WHEN `MR_CUSTOMER_TBL`.`IS_MASTER_POLICY_CONCEPT` IS NULL
    THEN 'B2B'
  END AS business_model_s002, /* Lookup Table 1: MR_CUSTOMER_TBL */
  `MR_CUSTOMER_TBL`.`PIVOTAL_ID`,
  `MR_CUSTOMER_TBL`.`IS_MASTER_POLICY_CONCEPT`,
  `MR_CUSTOMER_TBL`.`CUST_NAME`,
  `BF_TXN_TYPE_GL`.`TXN_TYPE`, /* Lookup Table 2: BF_TXN_TYPE_GL */
  CASE
    WHEN REGEXP_LIKE(`AGT_BRK_CHANNEL`, '^\\\\d+(\\\\.\\\\d+)?$')
    THEN CAST(CAST(`AGT_BRK_CHANNEL` AS INT) AS STRING)
    ELSE `AGT_BRK_CHANNEL`
  END AS `AGT_BRK_CHANNEL`, /* \"MR_CONTRACT\".\"AGT_BRK_CHANNEL\", */
  CASE
    WHEN `MR_CONTRACT`.`STATUS` = 'A'
    THEN 'Active'
    WHEN `MR_CONTRACT`.`STATUS` = 'T'
    THEN 'Cancelled'
    WHEN `MR_CONTRACT`.`STATUS` = 'I'
    THEN 'Inactive'
    WHEN `MR_CONTRACT`.`STATUS` IS NULL
    THEN 'Active'
    ELSE 'Active'
  END AS `status_label`,
  CASE WHEN `MR_CONTRACT`.`RENEW_YEAR_NO` = '00' THEN 'NEW' ELSE 'RENEWAL' END AS `business_type`,
  `MR_CONTRACT`.`BILL_CYCLE`,
  CAST(`MR_CONTRACT`.`RENEW_YEAR_NO` AS INT) - 1 AS renew_year_no_upd,
  CASE
    WHEN `MR_CONTRACT`.`ISMHP` = 'Y' AND `MR_CONTRACT`.`PROD_TYPE` = 'GTPA'
    THEN 'MHP'
    WHEN `MR_CONTRACT`.`ISMHP` IS NULL AND `MR_CONTRACT`.`PROD_TYPE` = 'GTPA'
    THEN 'GTPA'
    WHEN `MR_CONTRACT`.`ISMHP` = 'Y' AND `MR_CONTRACT`.`PROD_TYPE` IN ('GTRM', 'GTCC')
    THEN 'MHP'
    WHEN `MR_CONTRACT`.`ISGCC` = 'Y' AND `MR_CONTRACT`.`PROD_TYPE` IN ('GTRM', 'GTCC')
    THEN 'GCC'
    WHEN `MR_CONTRACT`.`ISGCI` = 'Y' AND `MR_CONTRACT`.`PROD_TYPE` IN ('GTRM', 'GTCC')
    THEN 'GCI'
    WHEN `MR_CONTRACT`.`ISGHS` = 'Y' AND `MR_CONTRACT`.`PROD_TYPE` IN ('GTRM', 'GTCC')
    THEN 'GHS'
    WHEN `MR_CONTRACT`.`PROD_TYPE` IN ('GTRM', 'GTCC')
    THEN 'GHI'
    ELSE NULL
  END AS `product_code_mrr`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT AS `MR_CONTRACT`
/* Join with MR_CUSTOMER_TBL */
LEFT JOIN (
  SELECT
    `CONT_NO`,
    `IS_MASTER_POLICY_CONCEPT`,
    `CUST_NAME`,
    `PIVOTAL_ID`,
    `UPD_DATE`,
    `REPLICATIONDATETIME`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL
) AS `MR_CUSTOMER_TBL`
  ON `MR_CONTRACT`.`CONT_NO` = `MR_CUSTOMER_TBL`.`CONT_NO`
/* Join with BF_TXN_TYPE_GL */
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.BF_TXN_TYPE_GL AS `BF_TXN_TYPE_GL`
  ON `MR_CONTRACT`.`TERM_REASON` = `BF_TXN_TYPE_GL`.`TXN_TYPE_CODE`
WHERE
  `MR_CONTRACT`.`CONT_NO` NOT LIKE '3%'
  AND /*  AND \"MR_CONTRACT\".\"CRT_DATE\" >= '2020-04-01 00:00:00' */ (
    `MR_CONTRACT`.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `MR_CONTRACT`.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `MR_CUSTOMER_TBL`.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `MR_CUSTOMER_TBL`.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['CONT_NO', 'CONT_YYMM', 'EFF_DATE', 'END_DATE', 'AGT_BRK_CODE', 'CRT_DATE', 'UPD_DATE', 'REPLICATIONDATETIME', 'RENEW_YEAR_NO', 'PIVOTAL_APP_ID', 'APP_NO', 'EFF_PERIOD', 'SRVC_AGT_BRK_CODE', 'STATUS', 'PROD_TYPE', 'TERM_REINST_PROC_DATE', 'TERM_DATE', 'TERM_REASON', 'concat_key', 'business_model_s002', 'PIVOTAL_ID', 'IS_MASTER_POLICY_CONCEPT', 'CUST_NAME', 'TXN_TYPE', 'AGT_BRK_CHANNEL', 'status_label', 'business_type', 'BILL_CYCLE', 'renew_year_no_upd', 'product_code_mrr'])
    df_row8 = talend_schema(df_row8, [('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('EFF_DATE', 'Date'), ('END_DATE', 'Date'), ('AGT_BRK_CODE', 'String'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('REPLICATIONDATETIME', 'Date'), ('RENEW_YEAR_NO', 'String'), ('PIVOTAL_APP_ID', 'String'), ('APP_NO', 'String'), ('EFF_PERIOD', 'String'), ('SRVC_AGT_BRK_CODE', 'String'), ('STATUS', 'String'), ('PROD_TYPE', 'String'), ('TERM_REINST_PROC_DATE', 'Date'), ('TERM_DATE', 'Date'), ('TERM_REASON', 'String'), ('concat_key', 'String'), ('business_model_s002', 'String'), ('PIVOTAL_ID', 'String'), ('IS_MASTER_POLICY_CONCEPT', 'String'), ('CUST_NAME', 'String'), ('TXN_TYPE', 'String'), ('AGT_BRK_CHANNEL', 'String'), ('status_label', 'String'), ('business_type', 'String'), ('BILL_CYCLE', 'String'), ('renew_year_no_upd', 'Integer'), ('product_code_mrr', 'String')])
    df_row8 = java_trim(df_row8, ['CONT_NO', 'CONT_YYMM', 'AGT_BRK_CODE', 'RENEW_YEAR_NO', 'PIVOTAL_APP_ID', 'APP_NO', 'EFF_PERIOD', 'SRVC_AGT_BRK_CODE', 'STATUS', 'PROD_TYPE', 'TERM_REASON', 'concat_key', 'business_model_s002', 'PIVOTAL_ID', 'IS_MASTER_POLICY_CONCEPT', 'CUST_NAME', 'TXN_TYPE', 'AGT_BRK_CHANNEL', 'status_label', 'business_type', 'BILL_CYCLE', 'product_code_mrr'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_9
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema2
    df_row13 = by_position(read_sql(f"""
SELECT
  UPPER(`agent_hierarchy`.`agent_code`) AS `agent_code`,
  UPPER(`agent_hierarchy`.`agent_supervisor`) AS `agent_supervisor`,
  `agent_hierarchy`.`agent_sales_branch`
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_hierarchy /* LIMIT 100 */
"""), ['agent_code', 'agent_supervisor', 'agent_sales_branch'])
    df_row13 = talend_schema(df_row13, [('agent_code', 'String'), ('agent_supervisor', 'String'), ('agent_sales_branch', 'String')])
    df_row13 = java_trim(df_row13, ['agent_code', 'agent_supervisor', 'agent_sales_branch'])  # Talend trims these on read
    # --- tMap tMap_3
    _m = df_row8.alias('row8')
    _lk = df_row15.alias('row15')
    _lk = dedupe_lookup(_lk, ['cont_no', 'cont_yymm'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row8.CONT_NO")), F.lit('NA')).otherwise(F.col("row8.CONT_NO"))).eqNullSafe(F.col("row15.cont_no")) & (F.when(ISNULL(F.col("row8.CONT_YYMM")), F.lit('NA')).otherwise(F.col("row8.CONT_YYMM"))).eqNullSafe(F.col("row15.cont_yymm")), 'left')
    _lk = df_row19.alias('row19')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row8.AGT_BRK_CODE")), F.lit('NA')).otherwise(F.col("row8.AGT_BRK_CODE"))).eqNullSafe(F.col("row19.agent_code")), 'left')
    _lk = df_row13.alias('row13')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row8.AGT_BRK_CODE")), F.lit('NA')).otherwise(F.col("row8.AGT_BRK_CODE"))).eqNullSafe(F.col("row13.agent_code")), 'left')
    _lk = df_row20.alias('row20')
    _lk = dedupe_lookup(_lk, ['employee_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row13.agent_supervisor")), F.lit('NA')).otherwise(F.col("row13.agent_supervisor"))).eqNullSafe(F.col("row20.employee_code")), 'left')
    _lk = df_row21.alias('row21')
    _lk = dedupe_lookup(_lk, ['agent_code'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(ISNULL(F.col("row8.AGT_BRK_CODE")), F.lit('')).otherwise(F.col("row8.AGT_BRK_CODE"))).eqNullSafe(F.col("row21.agent_code")), 'left')
    _lk = df_row17.alias('row17')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when(((~ISNULL(F.col("row21.sub_channel_id"))) & (~F.coalesce(F.lit('') == F.col("row21.sub_channel_id"), F.lit(False)))), F.when(F.col("row21.sub_channel_id").rlike("^(?:" + '^0+\\d+$' + ")$"), F.regexp_replace(F.col("row21.sub_channel_id"), '^((?s:.*?))(?:^0+)', '$1')).otherwise(F.col("row21.sub_channel_id"))).otherwise(F.when(((F.col("row8.AGT_BRK_CHANNEL").isNotNull() & (F.length(TRIM(F.col("row8.AGT_BRK_CHANNEL"))) != F.lit(0))) & (ISNULL(F.col("row13.agent_supervisor")) | F.coalesce(F.lit('') == F.col("row13.agent_supervisor"), F.lit(False)))), F.when(F.col("row8.AGT_BRK_CHANNEL").rlike("^(?:" + '^0+\\d+$' + ")$"), F.regexp_replace(F.col("row8.AGT_BRK_CHANNEL"), '^((?s:.*?))(?:^0+)', '$1')).otherwise(F.col("row8.AGT_BRK_CHANNEL"))).otherwise(F.when(((~ISNULL(F.col("row20.sub_channel_id"))) & (~F.coalesce(F.lit('') == F.col("row20.sub_channel_id"), F.lit(False)))), F.when(F.col("row20.sub_channel_id").rlike("^(?:" + '^0+\\d+$' + ")$"), F.regexp_replace(F.col("row20.sub_channel_id"), '^((?s:.*?))(?:^0+)', '$1')).otherwise(F.col("row20.sub_channel_id"))).otherwise(F.lit(None))))).eqNullSafe(F.col("row17.sub_channel_id")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.CONT_NO")).eqNullSafe(F.col("row11.cont_no")), 'left')
    _lk = df_row24.alias('row24')
    _lk = dedupe_lookup(_lk, ['cont_no', 'renew_year_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.CONT_NO")).eqNullSafe(F.col("row24.cont_no")) & (F.col("row8.renew_year_no_upd")).eqNullSafe(F.col("row24.renew_year_no")), 'left')
    _lk = df_row25.alias('row25')
    _lk = dedupe_lookup(_lk, ['cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row8.CONT_NO")).eqNullSafe(F.col("row25.cont_no")), 'left')
    _lk = df_row28.alias('row28')
    _lk = dedupe_lookup(_lk, ['sub_channel_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.when((F.col("row8.AGT_BRK_CHANNEL").isNotNull() & (F.length(TRIM(F.col("row8.AGT_BRK_CHANNEL"))) != F.lit(0))), F.when(F.col("row8.AGT_BRK_CHANNEL").rlike("^(?:" + '^0+\\d+$' + ")$"), F.regexp_replace(F.col("row8.AGT_BRK_CHANNEL"), '^((?s:.*?))(?:^0+)', '$1')).otherwise(F.col("row8.AGT_BRK_CHANNEL"))).otherwise(F.col("row8.AGT_BRK_CHANNEL"))).eqNullSafe(F.col("row28.sub_channel_id")), 'left')
    _m = _m.withColumn("__var_policy_status_s157", F.col("row8.status_label"))
    _m = _m.withColumn("__var_business_type_s005", F.col("row8.business_type"))
    _m = _m.withColumn("__var_policy_inception_date_s146", F.lit(None).cast('timestamp'))  # empty Var: null like Talend
    _m = _m.withColumn("__var_policy_issuance_date_s153", F.when(ISNULL(F.col("row15.transaction_date")), F.lit(None)).otherwise(formatDate('yyyy-MM-dd HH:mm:ss', F.col("row15.transaction_date"))))
    _m = _m.withColumn("__var_agent_channel", F.when(ISNULL(F.col("row8.AGT_BRK_CODE")), F.lit('Direct')).otherwise(F.col("row19.agent_channel")))
    _m = _m.withColumn("__var_net_premium", F.when((~ISNULL(F.col("row15.net_premium"))), F.col("row15.net_premium")).otherwise(F.lit(Decimal(0))))
    _m = _m.withColumn("__var_gross_premium", F.when((~ISNULL(F.col("row15.gross_premium"))), F.col("row15.gross_premium")).otherwise(F.lit(Decimal(0))))
    _m = _m.withColumn("__var_policy_nol", F.when((~ISNULL(F.col("row15.policy_nol"))), F.col("row15.policy_nol")).otherwise(F.lit(Decimal(0))))
    _m = _m.withColumn("__var_entity", F.when((~ISNULL(F.col("row8.IS_MASTER_POLICY_CONCEPT"))), F.when((F.coalesce(F.col("row8.IS_MASTER_POLICY_CONCEPT") == F.lit('2'), F.lit(False)) | F.coalesce(F.col("row8.IS_MASTER_POLICY_CONCEPT") == F.lit('4'), F.lit(False))), F.col("row19.agent_name")).otherwise(F.col("row8.CUST_NAME"))).otherwise(F.col("row8.CUST_NAME")))
    df_copyOfcopyOfnxt = _m.select(
    F.col("row8.concat_key").alias('policy_number_s141'),
    F.col("row8.concat_key").alias('master_policy_number_s143'),
    F.col("row8.PIVOTAL_APP_ID").alias('application_id_s007'),
    F.col("row8.APP_NO").alias('application_no_s006'),
    F.lit(None).alias('lob_s001'),
    F.col("row8.business_model_s002").alias('business_model_s002'),
    F.lit(None).alias('si_type_s003'),
    F.lit('GROUP').alias('product_type_s004'),
    F.col("__var_business_type_s005").alias('business_type_s005'),
    F.col("row8.PIVOTAL_ID").alias('customer_id_s013'),
    F.col("row8.CONT_NO").alias('cont_no_s302'),
    F.col("row8.CONT_YYMM").alias('cont_yymm_s303'),
    F.col("row8.RENEW_YEAR_NO").alias('renew_year_no_s304'),
    F.when((~F.coalesce(F.col("row8.RENEW_YEAR_NO") == F.lit('00'), F.lit(False))), F.col("row24.previous_policy_no")).otherwise(F.lit(None)).alias('Previous_Policy_No'),
    F.lit(None).alias('Renewed__Policy_No'),
    F.col("__var_policy_status_s157").alias('policy_status_s157'),
    F.col("row25.eff_date").alias('policy_inception_date_s146'),
    F.col("row8.EFF_PERIOD").alias('policy_tenure_s147'),
    F.col("row8.EFF_DATE").alias('policy_start_date_s148'),
    F.col("row8.END_DATE").alias('policy_end_date_s150'),
    F.col("row8.PROD_TYPE").alias('product_code_s231'),
    F.lit(None).alias('sourcing_segment_name_s081'),
    F.lit(None).alias('sourcing_sub_segment_name_s082'),
    F.col("__var_policy_issuance_date_s153").alias('policy_issuance_date_s153'),
    F.lit(None).alias('port_flag_s018'),
    F.lit(None).alias('payment_frequency_s128'),
    F.col("row8.AGT_BRK_CODE").alias('agent_code_s063'),
    F.col("row13.agent_supervisor").alias('emp_code_s092'),
    F.lit(None).alias('split_flag_s360'),
    F.lit(None).alias('service_agent_code'),
    F.lit(None).alias('e_branch_code_s281'),
    F.lit(None).alias('partner_fls_s102'),
    F.lit(None).alias('sp_code_s103'),
    F.lit(None).alias('plan_id_s234'),
    F.lit(None).alias('city_name_s172'),
    F.when(((~ISNULL(F.col("row17.channel_name"))) & (F.length(TRIM(F.col("row17.channel_name"))) != F.lit(0))), F.col("row17.channel_name")).otherwise(F.col("row28.channel_name")).alias('channel_name_s079'),
    F.when(((~ISNULL(F.col("row17.sub_channel_name"))) & (F.length(TRIM(F.col("row17.sub_channel_name"))) != F.lit(0))), F.col("row17.sub_channel_name")).otherwise(F.col("row28.sub_channel_name")).alias('sub_channel_name_s080'),
    F.lit(None).alias('i_branch_name_s083'),
    F.lit(None).alias('i_branch_code_s084'),
    F.lit(None).alias('logical_unit_code_s085'),
    F.lit(None).alias('policy_si_s296'),
    F.col("__var_agent_channel").alias('agent_channel_s065'),
    F.col("__var_net_premium").alias('net_premium_s299'),
    F.col("__var_gross_premium").alias('gross_premium_s286'),
    F.col("__var_policy_nol").alias('policy_nol_s297'),
    F.when(ISNULL(F.col("row8.TERM_REINST_PROC_DATE")), F.lit(None)).otherwise(F.col("row8.TERM_REINST_PROC_DATE")).alias('policy_cancellation_date'),
    F.col("row8.TERM_DATE").alias('policy_cancellation_effective_date'),
    F.col("row8.TXN_TYPE").alias('policy_termination_reason'),
    F.lit(None).alias('email_start_date'),
    F.lit('Y').alias('is_master_policy_o007'),
    F.col("row8.CRT_DATE").alias('Create_DateTime_src'),
    F.col("row8.UPD_DATE").alias('Upd_DateTime_Src'),
    F.col("row8.REPLICATIONDATETIME").alias('replicationdatetime'),
    getCurrentDate().alias('created_date'),
    F.col("__var_entity").alias('entity'),
    getCurrentDate().alias('updated_date'),
    F.lit(None).alias('deletion_status'),
    F.lit('MAXIMUS').alias('source_application'),
    F.lit(None).alias('transaction_reporting_date'),
    F.col("row8.CRT_DATE").alias('create_date_source'),
    F.col("row8.CUST_NAME").alias('proposer_name'),
    F.col("row8.BILL_CYCLE").alias('BILL_CYCLE'),
    F.col("row8.product_code_mrr").alias('product_code_mrr')
)
    # --- tMap tMap_5 (segregating_input)
    _m = df_copyOfcopyOfnxt.alias('copyOfcopyOfnxt')
    _m = _m.withColumn("__var_policy_number_s141_flg", F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_number_s141")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_id_s007_flg", F.when(ISNULL(F.col("copyOfcopyOfnxt.application_id_s007")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_no_s006_flg", F.when(ISNULL(F.col("copyOfcopyOfnxt.application_no_s006")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_lob_s001_flg", F.when(ISNULL(F.col("copyOfcopyOfnxt.lob_s001")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_business_model_flg", F.when(ISNULL(F.col("copyOfcopyOfnxt.business_model_s002")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_si_type_s003", F.when(ISNULL(F.col("copyOfcopyOfnxt.si_type_s003")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_product_type_s004", F.when(ISNULL(F.col("copyOfcopyOfnxt.product_type_s004")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_business_type_s005", F.when(ISNULL(F.col("copyOfcopyOfnxt.business_type_s005")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_customer_id_s013", F.when(ISNULL(F.col("copyOfcopyOfnxt.customer_id_s013")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_cont_no_s302", F.when(ISNULL(F.col("copyOfcopyOfnxt.cont_no_s302")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_cont_yymm_s303", F.when(ISNULL(F.col("copyOfcopyOfnxt.cont_yymm_s303")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_renew_year_no_s304", F.when(ISNULL(F.col("copyOfcopyOfnxt.renew_year_no_s304")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_status_s157", F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_status_s157")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_inception_date_s146", F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_inception_date_s146")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_tenure_s147", F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_tenure_s147")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_start_date_s148", F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_start_date_s148")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_end_date_s150", F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_end_date_s150")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_product_code_s231", F.when(ISNULL(F.col("copyOfcopyOfnxt.product_code_s231")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_issuance_date_s153", F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_issuance_date_s153")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_payment_frequency_s128", F.when(ISNULL(F.col("copyOfcopyOfnxt.payment_frequency_s128")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_agent_code_s063", F.when(ISNULL(F.col("copyOfcopyOfnxt.agent_code_s063")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_emp_code_s092", F.when(ISNULL(F.col("copyOfcopyOfnxt.emp_code_s092")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_service_agent_code", F.when(ISNULL(F.col("copyOfcopyOfnxt.service_agent_code")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_e_branch_code_s281", F.when(ISNULL(F.col("copyOfcopyOfnxt.e_branch_code_s281")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_plan_id_s234", F.when(ISNULL(F.col("copyOfcopyOfnxt.plan_id_s234")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_channel_name_s079", F.when(ISNULL(F.col("copyOfcopyOfnxt.channel_name_s079")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_sub_channel_name_s080", F.when(ISNULL(F.col("copyOfcopyOfnxt.sub_channel_name_s080")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_i_branch_name_s083", F.when(ISNULL(F.col("copyOfcopyOfnxt.i_branch_name_s083")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_i_branch_code_s084", F.when(ISNULL(F.col("copyOfcopyOfnxt.i_branch_code_s084")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_si_s296", F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_si_s296")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_agent_channel_s065", F.when(ISNULL(F.col("copyOfcopyOfnxt.agent_channel_s065")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_net_premium_s299", F.when(ISNULL(F.col("copyOfcopyOfnxt.net_premium_s299")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_gross_premium_s286", F.when(ISNULL(F.col("copyOfcopyOfnxt.gross_premium_s286")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_policy_nol_s297", F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_nol_s297")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_entity", F.when(ISNULL(F.col("copyOfcopyOfnxt.entity")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_mess_1", F.when((F.col("__var_policy_number_s141_flg") == F.lit(False)), F.lit('policy_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_2", F.when((F.col("__var_application_id_s007_flg") == F.lit(False)), F.lit('application_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_3", F.when((F.col("__var_application_no_s006_flg") == F.lit(False)), F.lit('application_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_4", F.when((F.col("__var_business_model_flg") == F.lit(False)), F.lit('business_model')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_5", F.when((F.col("__var_lob_s001_flg") == F.lit(False)), F.lit('lob')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_6", F.when((F.col("__var_si_type_s003") == F.lit(False)), F.lit('si_type')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_7", F.when((F.col("__var_product_type_s004") == F.lit(False)), F.lit('product_type')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_8", F.when((F.col("__var_business_type_s005") == F.lit(False)), F.lit('business_type')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_9", F.when((F.col("__var_customer_id_s013") == F.lit(False)), F.lit('customer_id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_10", F.when((F.col("__var_cont_no_s302") == F.lit(False)), F.lit('cont_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_11", F.when((F.col("__var_cont_yymm_s303") == F.lit(False)), F.lit('cont_yymm')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_12", F.when((F.col("__var_renew_year_no_s304") == F.lit(False)), F.lit('renew_year_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_13", F.when((F.col("__var_policy_status_s157") == F.lit(False)), F.lit('policy_status')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_14", F.when((F.col("__var_policy_inception_date_s146") == F.lit(False)), F.lit('policy_inception_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_15", F.when((F.col("__var_policy_tenure_s147") == F.lit(False)), F.lit('policy_tenure')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_16", F.when((F.col("__var_policy_start_date_s148") == F.lit(False)), F.lit('policy_start_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_17", F.when((F.col("__var_policy_end_date_s150") == F.lit(False)), F.lit('policy_end_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_18", F.when((F.col("__var_product_code_s231") == F.lit(False)), F.lit('product_code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_19", F.when((F.col("__var_policy_issuance_date_s153") == F.lit(False)), F.lit('policy_issuance_date_s153')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_20", F.when((F.col("__var_payment_frequency_s128") == F.lit(False)), F.lit('payment_frequency_s128')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_21", F.when((F.col("__var_agent_code_s063") == F.lit(False)), F.lit('agent_code_s063')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_22", F.when((F.col("__var_emp_code_s092") == F.lit(False)), F.lit('emp_code_s092')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_23", F.when((F.col("__var_service_agent_code") == F.lit(False)), F.lit('service_agent_code')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_24", F.when((F.col("__var_e_branch_code_s281") == F.lit(False)), F.lit('e_branch_code_s281')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_25", F.when((F.col("__var_plan_id_s234") == F.lit(False)), F.lit('plan_id_s234')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_26", F.when((F.col("__var_channel_name_s079") == F.lit(False)), F.lit('channel_name_s079')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_27", F.when((F.col("__var_sub_channel_name_s080") == F.lit(False)), F.lit('sub_channel_name_s080')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_28", F.when((F.col("__var_i_branch_name_s083") == F.lit(False)), F.lit('i_branch_name_s083')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_29", F.when((F.col("__var_i_branch_code_s084") == F.lit(False)), F.lit('i_branch_code_s084')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_30", F.when((F.col("__var_policy_si_s296") == F.lit(False)), F.lit('policy_si_s296')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_31", F.when((F.col("__var_agent_channel_s065") == F.lit(False)), F.lit('agent_channel_s065')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_32", F.when((F.col("__var_net_premium_s299") == F.lit(False)), F.lit('net_premium_s299')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_33", F.when((F.col("__var_gross_premium_s286") == F.lit(False)), F.lit('gross_premium_s286')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_34", F.when((F.col("__var_policy_nol_s297") == F.lit(False)), F.lit('policy_nol_s297')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mess_35", F.when((F.col("__var_entity") == F.lit(False)), F.lit('entity')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.lit(None).cast('boolean'))  # empty Var: null like Talend
    _m = _m.withColumn("__var_rejection_reason", F.lit(None).cast('string'))  # empty Var: null like Talend
    _m = _m.withColumn("__var_flg", F.lit(None).cast('boolean'))  # empty Var: null like Talend
    _m = _m.withColumn("__var_source_field", F.lit(None).cast('string'))  # empty Var: null like Talend
    _m = _m.withColumn("__var_rejection_id", F.lit(None).cast('int'))  # empty Var: null like Talend
    df_copyOfcopyOfcopyOfmain_flow = _m.select(
    F.col("copyOfcopyOfnxt.policy_number_s141").alias('policy_number'),
    F.col("copyOfcopyOfnxt.master_policy_number_s143").alias('master_policy_number'),
    F.col("copyOfcopyOfnxt.application_id_s007").alias('application_id'),
    F.col("copyOfcopyOfnxt.application_no_s006").alias('application_no'),
    F.col("copyOfcopyOfnxt.lob_s001").alias('lob'),
    F.col("copyOfcopyOfnxt.business_model_s002").alias('business_model'),
    F.col("copyOfcopyOfnxt.si_type_s003").alias('si_type'),
    F.col("copyOfcopyOfnxt.product_type_s004").alias('product_type'),
    F.col("copyOfcopyOfnxt.business_type_s005").alias('business_type'),
    F.col("copyOfcopyOfnxt.customer_id_s013").alias('customer_id'),
    F.col("copyOfcopyOfnxt.cont_no_s302").alias('cont_no'),
    F.col("copyOfcopyOfnxt.cont_yymm_s303").alias('cont_yymm'),
    F.col("copyOfcopyOfnxt.renew_year_no_s304").alias('renew_year_no'),
    F.col("copyOfcopyOfnxt.Previous_Policy_No").alias('previous_policy_no'),
    F.lit(None).alias('renewed__policy_no'),
    F.col("copyOfcopyOfnxt.policy_status_s157").alias('policy_status'),
    F.col("copyOfcopyOfnxt.policy_inception_date_s146").alias('policy_inception_date'),
    F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_tenure_s147")), F.lit(jint(0))).otherwise(F.col("copyOfcopyOfnxt.policy_tenure_s147").cast("long")).alias('policy_tenure'),
    F.col("copyOfcopyOfnxt.policy_start_date_s148").alias('policy_start_date'),
    F.col("copyOfcopyOfnxt.policy_end_date_s150").alias('policy_end_date'),
    F.col("copyOfcopyOfnxt.product_code_s231").alias('product_code'),
    F.col("copyOfcopyOfnxt.sourcing_segment_name_s081").alias('sourcing_segment_name'),
    F.col("copyOfcopyOfnxt.sourcing_sub_segment_name_s082").alias('sourcing_sub_segment_name'),
    F.when(ISNULL(F.col("copyOfcopyOfnxt.policy_issuance_date_s153")), F.lit(None)).otherwise(parseDate('yyyy-MM-dd HH:mm:ss', F.col("copyOfcopyOfnxt.policy_issuance_date_s153"))).alias('policy_issuance_date'),
    F.when((F.col("copyOfcopyOfnxt.port_flag_s018").isNotNull() & (~F.coalesce(F.lit('') == F.col("copyOfcopyOfnxt.port_flag_s018"), F.lit(False)))), F.lit(True)).otherwise(F.lit(False)).alias('port_flag'),
    F.col("copyOfcopyOfnxt.payment_frequency_s128").alias('payment_frequency'),
    F.col("copyOfcopyOfnxt.agent_code_s063").alias('agent_code'),
    F.col("copyOfcopyOfnxt.emp_code_s092").alias('emp_code'),
    F.col("copyOfcopyOfnxt.split_flag_s360").alias('split_flag'),
    F.col("copyOfcopyOfnxt.service_agent_code").alias('service_agent_code'),
    F.col("copyOfcopyOfnxt.e_branch_code_s281").alias('e_branch_code'),
    F.col("copyOfcopyOfnxt.partner_fls_s102").alias('partner_fls'),
    F.col("copyOfcopyOfnxt.sp_code_s103").alias('sp_code'),
    F.col("copyOfcopyOfnxt.plan_id_s234").alias('plan_id'),
    F.col("copyOfcopyOfnxt.channel_name_s079").alias('channel_name'),
    F.col("copyOfcopyOfnxt.sub_channel_name_s080").alias('sub_channel_name'),
    F.col("copyOfcopyOfnxt.i_branch_name_s083").alias('i_branch_name'),
    F.col("copyOfcopyOfnxt.i_branch_code_s084").alias('i_branch_code'),
    F.col("copyOfcopyOfnxt.logical_unit_code_s085").alias('logical_unit_code'),
    F.col("copyOfcopyOfnxt.policy_si_s296").alias('policy_si'),
    F.col("copyOfcopyOfnxt.agent_channel_s065").alias('agent_channel'),
    F.col("copyOfcopyOfnxt.net_premium_s299").alias('net_premium'),
    F.col("copyOfcopyOfnxt.gross_premium_s286").alias('gross_premium'),
    F.col("copyOfcopyOfnxt.policy_nol_s297").alias('policy_nol'),
    F.col("copyOfcopyOfnxt.policy_cancellation_date").alias('policy_cancellation_date'),
    F.col("copyOfcopyOfnxt.policy_cancellation_effective_date").alias('policy_cancellation_effective_date'),
    F.col("copyOfcopyOfnxt.policy_termination_reason").alias('policy_termination_reason'),
    F.lit(None).alias('email_start_dat'),
    F.col("copyOfcopyOfnxt.is_master_policy_o007").alias('is_master_policy'),
    F.col("copyOfcopyOfnxt.Create_DateTime_src").alias('create_datetime_src'),
    F.col("copyOfcopyOfnxt.Upd_DateTime_Src").alias('upd_datetime_src'),
    F.col("copyOfcopyOfnxt.replicationdatetime").alias('replicationdatetime'),
    F.col("copyOfcopyOfnxt.created_date").alias('creation_date_and_time'),
    F.col("copyOfcopyOfnxt.entity").alias('entity_name'),
    F.col("copyOfcopyOfnxt.updated_date").alias('upd_date'),
    F.col("copyOfcopyOfnxt.deletion_status").alias('deletion_status'),
    F.col("copyOfcopyOfnxt.source_application").alias('source_application'),
    F.col("copyOfcopyOfnxt.proposer_name").alias('proposer_name'),
    F.col("copyOfcopyOfnxt.BILL_CYCLE").alias('bill_cycle'),
    F.col("copyOfcopyOfnxt.product_code_mrr").alias('product_code_mrr'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # output copyOfcopyOfcopyOfmandatory_rejected_flow is not connected
    # --- tPostgresqlOutput tDBOutput_9
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfcopyOfcopyOfmain_flow.select(F.col("policy_number").alias("policy_number"), F.col("master_policy_number").alias("master_policy_number"), F.col("application_id").alias("application_id"), F.col("application_no").alias("application_no"), F.col("lob").alias("lob"), F.col("business_model").alias("business_model"), F.col("si_type").alias("si_type"), F.col("product_type").alias("product_type"), F.col("business_type").alias("business_type"), F.col("customer_id").alias("customer_id"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("renew_year_no").alias("renew_year_no"), F.col("previous_policy_no").alias("previous_policy_no"), F.col("renewed__policy_no").alias("renewed__policy_no"), F.col("policy_status").alias("policy_status"), F.col("policy_inception_date").alias("policy_inception_date"), F.col("policy_tenure").alias("policy_tenure"), F.col("policy_start_date").alias("policy_start_date"), F.col("policy_end_date").alias("policy_end_date"), F.col("product_code").alias("product_code"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("port_flag").alias("port_flag"), F.col("payment_frequency").alias("payment_frequency"), F.col("agent_code").alias("agent_code"), F.col("emp_code").alias("emp_code"), F.col("split_flag").alias("split_flag"), F.col("service_agent_code").alias("service_agent_code"), F.col("e_branch_code").alias("e_branch_code"), F.col("partner_fls").alias("partner_fls"), F.col("sp_code").alias("sp_code"), F.col("plan_id").alias("plan_id"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("i_branch_name").alias("i_branch_name"), F.col("i_branch_code").alias("i_branch_code"), F.col("logical_unit_code").alias("logical_unit_code"), F.col("policy_si").alias("policy_si"), F.col("agent_channel").alias("agent_channel"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("policy_nol").alias("policy_nol"), F.col("policy_cancellation_date").alias("policy_cancellation_date"), F.col("policy_cancellation_effective_date").alias("policy_cancellation_effective_date"), F.col("policy_termination_reason").alias("policy_termination_reason"), F.col("email_start_dat").alias("email_start_dat"), F.col("is_master_policy").alias("is_master_policy"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("entity_name").alias("entity_name"), F.col("upd_date").alias("upd_date"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("proposer_name").alias("proposer_name"), F.col("bill_cycle").alias("bill_cycle"), F.col("product_code_mrr").alias("product_code_mrr"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE_OR_INSERT', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v
    sj_tDBInput_19()  # SUBJOB_OK tDBInput_3 -> tDBInput_19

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
    globalMap['recordCount'] = globalMap.get('tDBOutput_9_NB_LINE_INSERTED')

def sj_tLibraryLoad_1():
    """Talend subjob starting at tLibraryLoad_1."""
    globalMap["__current_component"] = 'tLibraryLoad_1'
    # --- tLibraryLoad tLibraryLoad_1
    # tLibraryLoad tLibraryLoad_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tLibraryLoad_2()  # COMPONENT_OK tLibraryLoad_1 -> tLibraryLoad_2

def sj_tLibraryLoad_2():
    """Talend subjob starting at tLibraryLoad_2."""
    globalMap["__current_component"] = 'tLibraryLoad_2'
    # --- tLibraryLoad tLibraryLoad_2
    # tLibraryLoad tLibraryLoad_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_1()  # COMPONENT_OK tLibraryLoad_2 -> tDBConnection_1

def sj_tDBInput_19():
    """Talend subjob starting at tDBInput_19."""
    globalMap["__current_component"] = 'tDBInput_19'
    # --- tPostgresqlInput tDBInput_19 (MR_CONTRACT_history)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row18 = by_position(read_sql(f"""
SELECT
  `CONT_NO` || SUBSTRING(`CONT_YYMM`, 1, 4) || `RENEW_YEAR_NO` AS policy_number
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CONTRACT_history
WHERE
  header_change_oper = 'D'
  AND `CONT_NO` NOT LIKE '3%'
  AND `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
"""), ['policy_number'])
    df_row18 = talend_schema(df_row18, [('policy_number', 'String')])
    # --- tMap tMap_7
    _m = df_row18.alias('row18')
    df_out1 = _m.select(
    F.col("row18.policy_number").alias('policy_number'),
    F.lit('Y').alias('deletion_status'),
    getCurrentDate().alias('updated_date')
)
    # --- tPostgresqlOutput tDBOutput_10 (context.target_table_name)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("policy_number").alias("policy_number"), F.col("deletion_status").alias("deletion_status"), F.col("updated_date").alias("updated_date")), _t, 'UPDATE', keys=['policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (policy_master_hist)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.hist_table_name}` (
  policy_number,
  master_policy_number,
  application_id,
  application_no,
  lob,
  business_model,
  si_type,
  product_type,
  business_type,
  customer_id,
  cont_no,
  cont_yymm,
  renew_year_no,
  previous_policy_no,
  renewed__policy_no,
  policy_status,
  policy_inception_date,
  policy_tenure,
  policy_start_date,
  policy_end_date,
  product_code,
  sourcing_segment_name,
  sourcing_sub_segment_name,
  policy_issuance_date,
  port_flag,
  payment_frequency,
  agent_code,
  emp_code,
  split_flag,
  service_agent_code,
  e_branch_code,
  partner_fls,
  sp_code,
  plan_id,
  channel_name,
  sub_channel_name,
  i_branch_name,
  i_branch_code,
  logical_unit_code,
  policy_si,
  agent_channel,
  net_premium,
  gross_premium,
  policy_nol,
  policy_cancellation_date,
  policy_cancellation_effective_date,
  policy_termination_reason,
  email_start_dat,
  is_master_policy,
  creation_date_and_time,
  entity_name,
  upd_date,
  deletion_status,
  source_application,
  replicationdatetime,
  create_datetime_src,
  upd_datetime_src,
  certificate_number,
  proposer_name,
  emi_flag,
  policy_split_reissue_date,
  split_date,
  reinstated_date,
  sme_lc_tagging,
  bill_cycle,
  product_code_mrr
)
SELECT
  policy_number,
  master_policy_number,
  application_id,
  application_no,
  lob,
  business_model,
  si_type,
  product_type,
  business_type,
  customer_id,
  cont_no,
  cont_yymm,
  renew_year_no,
  previous_policy_no,
  renewed__policy_no,
  policy_status,
  policy_inception_date,
  policy_tenure,
  policy_start_date,
  policy_end_date,
  product_code,
  sourcing_segment_name,
  sourcing_sub_segment_name,
  policy_issuance_date,
  port_flag,
  payment_frequency,
  agent_code,
  emp_code,
  split_flag,
  service_agent_code,
  e_branch_code,
  partner_fls,
  sp_code,
  plan_id,
  channel_name,
  sub_channel_name,
  i_branch_name,
  i_branch_code,
  logical_unit_code,
  policy_si,
  agent_channel,
  net_premium,
  gross_premium,
  policy_nol,
  policy_cancellation_date,
  policy_cancellation_effective_date,
  policy_termination_reason,
  email_start_dat,
  is_master_policy,
  creation_date_and_time,
  entity_name,
  upd_date,
  deletion_status,
  source_application,
  replicationdatetime,
  create_datetime_src,
  upd_datetime_src,
  certificate_number,
  proposer_name,
  emi_flag,
  policy_split_reissue_date,
  split_date,
  reinstated_date,
  sme_lc_tagging,
  bill_cycle,
  product_code_mrr
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  upd_date > '{context.last_load_date}' AND source_application = 'MAXIMUS' AND is_master_policy = 'Y'
""")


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
