# Databricks notebook source
# Translated from Talend job entity_bank_master_infinity 0.8 (entity_bank_master_infinity/process/entity_bank_master_infinity_0.8.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'entity_bank_master_infinity'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'dbclass': 'String',
 'dbdriver': 'String',
 'dbusername': 'String',
 'javaurl': 'String',
 'last_load_date': 'String',
 'saltkey': 'String',
 'secretkey': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'source_system2': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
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
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'hist_table_name': 'String',
 'rejected_records_table': 'String',
 'config_file_path': 'String',
 'incremental_day_count': 'Integer',
 'incremental_end_datetime': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1990-01-01 00:00:00',
 'source_system': 'INFINITY',
 'source_table_name': 'infinity_app_merged_tbl',
 'table_name': None,
 'target_table_name': 'entity_bank_master_infinity',
 'dbclass': None,
 'dbdriver': None,
 'dbusername': None,
 'javaurl': None,
 'last_load_date': None,
 'saltkey': None,
 'secretkey': None,
 'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'source_system2': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'INFINITY',
 'sourcedbmainschema2': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?keepalives_idle=60&keepalives_interval=30&keepalives_count=10',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'max_rejection_id': '0',
 'rejection_reason': None,
 'rejected_count': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'hist_table_name': None,
 'rejected_records_table': 'rejected_records',
 'config_file_path': '"/home/nivanewbi/context_entity_bank_master_infinity.txt"',
 'incremental_day_count': '1',
 'incremental_end_datetime': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    if context.incrementalload:  # RunIf tJava_2 -> tJava_8
        sj_tJava_8()
    if (not context.incrementalload):  # RunIf tJava_2 -> tJava_7
        sj_tJava_7()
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
    F.lit(context.source_system2).alias('sourcesystem'),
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
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_2()  # SUBJOB_OK tJava_3 -> tJava_2

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
/* select max(last_load_date) as last_load_date from \"{context.targetdblogschema}\".\"{context.control_table}\" */
/* where \"job_name\" = '{jobName}' and \"table_name\" = '{context.target_table_name}' and \"status\" = 'success' */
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

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_3

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_2
    sj_tJava_9()  # SUBJOB_OK tJava_5 -> tJava_9

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tSetGlobalVar_3():
    """Talend subjob starting at tSetGlobalVar_3."""
    globalMap["__current_component"] = 'tSetGlobalVar_3'
    # --- tSetGlobalVar tSetGlobalVar_3
    globalMap['recordCount'] = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_3_NB_LINE_UPDATED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_7 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_8 -> tDBInput_3
    sj_tSetGlobalVar_3()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_3

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4
    sj_tJava_1()  # SUBJOB_OK tJava_9 -> tJava_1

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (stg_tb_fl)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`upd_date`) AS last_load_date
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.target_table_name}`
WHERE
  `source_application` LIKE 'INFINITY%'
"""), ['last_load_date'])
    df_row7 = talend_schema(df_row7, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = True
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_15_NB_LINE_INSERTED'] = int('0')
    context.max_rejection_id = 0
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_10 -> tDBConnection_1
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
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_3 -> tDBConnection_2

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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_2()  # COMPONENT_OK tJava_11 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (infinity_app_merged_tbl)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row15 = by_position(read_sql(f"""
SELECT
  TRIM(`application_id`) AS application_id,
  TRIM(`application_number`) AS application_number,
  TRIM(`coinumber`) AS coi_number,
  TRIM(`account_number`) AS bank_account_number,
  TRIM(`ifsc`) AS bank_ifsc_code,
  TRIM(`bank_name`) AS bank_name,
  TRIM(`account_type`) AS account_type,
  `create_datetime_src` AS create_date,
  `upd_datetime_src` AS upd_date,
  TRIM(`loan_account_number`) AS loan_account_no,
  `replicationdatetime` AS replicationdatetime,
  `partner_code` AS partner_code
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_app_merged_tbl
WHERE
  CAST(create_datetime_src AS DATE) >= '2020-04-01'
  AND `application_number` IS NOT NULL
  AND TRIM(`application_number`) <> '' /* and cast(create_datetime_src as date)<cast(now() as date) */
"""), ['application_id', 'application_number', 'coi_number', 'bank_account_number', 'bank_ifsc_code', 'bank_name', 'account_type', 'create_date', 'upd_date', 'loan_account_no', 'replicationdatetime', 'partner_code'])
    df_row15 = talend_schema(df_row15, [('application_id', 'String'), ('application_number', 'String'), ('coi_number', 'String'), ('bank_account_number', 'String'), ('bank_ifsc_code', 'String'), ('bank_name', 'String'), ('account_type', 'String'), ('create_date', 'Date'), ('upd_date', 'Date'), ('loan_account_no', 'String'), ('replicationdatetime', 'Date'), ('partner_code', 'String')])
    # --- tMap tMap_1
    _m = df_row15.alias('row15')
    _m = _m.withColumn("__var_application_number_flag", F.when(ISNULL(F.col("row15.application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_coi_number_flag", F.when(ISNULL(F.col("row15.coi_number")), F.lit(True)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_number_msg", F.when((F.col("__var_application_number_flag") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_coi_number_msg", F.when((F.col("__var_coi_number_flag") == F.lit(False)), F.lit('coi_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((F.col("__var_application_number_flag") == F.lit(True)) & (F.col("__var_coi_number_flag") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_application_number_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_coi_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_coi_number_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_application_number_msg")), F.when((F.col("__var_coi_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_coi_number_msg")))))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    _m = _m.withColumn("__var_source_application", concat_java(F.lit('INFINITY '), F.when(((F.col("row15.partner_code").isNull() | (F.col("row15.partner_code") == F.lit(''))) | (F.length(TRIM(F.col("row15.partner_code"))) == F.lit(0))), F.lit('NA')).otherwise(F.col("row15.partner_code"))))
    df_copyOfoutput = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.lit('NA').alias('membership_id'),
    F.col("row15.bank_account_number").alias('bank_account_number'),
    F.lit(None).alias('bank_account_name'),
    F.col("row15.bank_ifsc_code").alias('bank_ifsc_code'),
    F.col("row15.bank_name").alias('bank_name'),
    F.lit(None).alias('branch_name'),
    F.col("row15.replicationdatetime").alias('replicationdatetime'),
    F.lit('NA').alias('cont_no'),
    F.lit(None).alias('crt_date'),
    F.when(ISNULL(F.col("row15.application_id")), F.lit('NA')).otherwise(F.col("row15.application_id")).alias('application_id'),
    F.lit('NA').alias('application_form_id'),
    F.col("row15.loan_account_no").alias('loan_account_no'),
    F.lit('NA').alias('partner_fls_name'),
    UPCASE(F.col("__var_source_application")).alias('source_application'),
    F.lit('N').alias('deletion_status'),
    F.col("row15.create_date").alias('create_date'),
    F.col("row15.upd_date").alias('upd_date'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row15.account_type").alias('account_type'),
    F.when(ISNULL(F.col("row15.application_number")), F.lit('NA')).otherwise(F.col("row15.application_number")).alias('application_number'),
    F.when(ISNULL(F.col("row15.coi_number")), F.lit('NA')).otherwise(F.col("row15.coi_number")).alias('coinumber')
)
    df_mandatory_rejected_ = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row15.application_number").alias('application_number'),
    F.col("row15.coi_number").alias('coi_number')
)
    df_invalid_rejected_ = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("__var_source_field").alias('source_field'),
    F.col("row15.application_number").alias('application_number'),
    F.col("row15.coi_number").alias('coi_number')
)
    # --- tPostgresqlOutput tDBOutput_1 (entity_bank_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfoutput.select(F.col("membership_id").alias("membership_id"), F.col("bank_account_number").alias("bank_account_number"), F.col("bank_account_name").alias("bank_account_name"), F.col("bank_ifsc_code").alias("bank_ifsc_code"), F.col("bank_name").alias("bank_name"), F.col("branch_name").alias("branch_name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("cont_no").alias("cont_no"), F.col("crt_date").alias("crt_date"), F.col("application_id").alias("application_id"), F.col("application_form_id").alias("application_form_id"), F.col("loan_account_no").alias("loan_account_no"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("account_type").alias("account_type"), F.col("application_number").alias("application_number"), F.col("coinumber").alias("coinumber")), _t, 'INSERT', keys=['source_application', 'application_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_4
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row13 = write_json_field(df_invalid_rejected_, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('coi_number', 'coi_number', False)], groups=[('rejection_id', 'rejection_id'), ('rejection_reason', 'rejection_reason'), ('source_field', 'source_field')]).select(['root', 'rejection_reason', 'rejection_id', 'source_field'])
    # --- tMap tMap_7
    _m = df_row13.alias('row13')
    df_copyOfout2 = _m.select(
    F.col("row13.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row13.source_field").alias('source_field'),
    F.col("row13.root").alias('rejected_record'),
    F.col("row13.rejection_reason").alias('rejection_reason'),
    F.lit('entity_bank_master_infinity_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_10 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout2.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_3
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row11 = write_json_field(df_mandatory_rejected_, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('coi_number', 'coi_number', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_5
    _m = df_row11.alias('row11')
    df_copyOfout3 = _m.select(
    F.col("row11.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row11.source_field").alias('source_field'),
    F.col("row11.root").alias('rejected_record'),
    F.col("row11.rejection_reason").alias('rejection_reason'),
    F.lit('entity_bank_master_infinity_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_12 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout3.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (log_db)
    # tPostgresqlInput tDBInput_5 is deactivated in Talend
    # --- tJavaRow tJavaRow_4 (max_rejection_id)
    # tJavaRow tJavaRow_4 is deactivated in Talend
    pass

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (infinity_app_merged_tbl)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  TRIM(`application_id`) AS application_id,
  TRIM(`application_number`) AS application_number,
  TRIM(`coinumber`) AS coi_number,
  TRIM(`account_number`) AS bank_account_number,
  TRIM(`ifsc`) AS bank_ifsc_code,
  TRIM(`bank_name`) AS bank_name,
  TRIM(`account_type`) AS account_type,
  `create_datetime_src` AS create_date,
  `upd_datetime_src` AS upd_date,
  TRIM(`loan_account_number`) AS loan_account_no,
  `replicationdatetime` AS replicationdatetime,
  `partner_code` AS partner_code
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_app_merged_tbl
/* where \"upd_datetime_src\" >= '{context.last_load_date}' */
/* where cast(upd_datetime_src as date)>=CURRENT_DATE - {context.incremental_day_count} */
/* or cast(create_datetime_src as date)>=CURRENT_DATE - {context.incremental_day_count} */
WHERE
  `application_number` IS NOT NULL
  AND (
    `upd_datetime_src` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `replicationdatetime` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `creation_date_and_time` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['application_id', 'application_number', 'coi_number', 'bank_account_number', 'bank_ifsc_code', 'bank_name', 'account_type', 'create_date', 'upd_date', 'loan_account_no', 'replicationdatetime', 'partner_code'])
    df_row1 = talend_schema(df_row1, [('application_id', 'String'), ('application_number', 'String'), ('coi_number', 'String'), ('bank_account_number', 'String'), ('bank_ifsc_code', 'String'), ('bank_name', 'String'), ('account_type', 'String'), ('create_date', 'Date'), ('upd_date', 'Date'), ('loan_account_no', 'String'), ('replicationdatetime', 'Date'), ('partner_code', 'String')])
    # --- tMap tMap_3
    _m = df_row1.alias('row1')
    _m = _m.withColumn("__var_application_number_flag", F.when(ISNULL(F.col("row1.application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_coi_number_flag", F.when(ISNULL(F.col("row1.coi_number")), F.lit(True)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_application_number_msg", F.when((F.col("__var_application_number_flag") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_coi_number_msg", F.when((F.col("__var_coi_number_flag") == F.lit(False)), F.lit('coi_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((F.col("__var_application_number_flag") == F.lit(True)) & (F.col("__var_coi_number_flag") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_application_number_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_coi_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_coi_number_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_application_number_msg")), F.when((F.col("__var_coi_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_coi_number_msg")))))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    _m = _m.withColumn("__var_source_application", concat_java(F.lit('INFINITY '), F.when(((F.col("row1.partner_code").isNull() | (F.col("row1.partner_code") == F.lit(''))) | (F.length(TRIM(F.col("row1.partner_code"))) == F.lit(0))), F.lit('NA')).otherwise(F.col("row1.partner_code"))))
    df_copyOfcopyOfoutput = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.lit('NA').alias('membership_id'),
    F.col("row1.bank_account_number").alias('bank_account_number'),
    F.lit(None).alias('bank_account_name'),
    F.col("row1.bank_ifsc_code").alias('bank_ifsc_code'),
    F.col("row1.bank_name").alias('bank_name'),
    F.lit(None).alias('branch_name'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.lit('NA').alias('cont_no'),
    F.lit(None).alias('crt_date'),
    F.when(ISNULL(F.col("row1.application_id")), F.lit('NA')).otherwise(F.col("row1.application_id")).alias('application_id'),
    F.lit('NA').alias('application_form_id'),
    F.col("row1.loan_account_no").alias('loan_account_no'),
    F.lit('NA').alias('partner_fls_name'),
    UPCASE(F.col("__var_source_application")).alias('source_application'),
    F.lit('N').alias('deletion_status'),
    F.col("row1.create_date").alias('create_date'),
    F.col("row1.upd_date").alias('upd_date'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.account_type").alias('account_type'),
    F.when(ISNULL(F.col("row1.application_number")), F.lit('NA')).otherwise(F.col("row1.application_number")).alias('application_number'),
    F.when(ISNULL(F.col("row1.coi_number")), F.lit('NA')).otherwise(F.col("row1.coi_number")).alias('coinumber')
)
    df_copyOfmandatory_rejected_ = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.coi_number").alias('coi_number')
)
    df_copyOfinvalid_rejected_ = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("__var_source_field").alias('source_field'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.coi_number").alias('coi_number')
)
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row2 = write_json_field(df_copyOfmandatory_rejected_, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('coi_number', 'coi_number', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_4
    _m = df_row2.alias('row2')
    df_copyOfcopyOfout3 = _m.select(
    F.col("row2.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row2.source_field").alias('source_field'),
    F.col("row2.root").alias('rejected_record'),
    F.col("row2.rejection_reason").alias('rejection_reason'),
    F.lit('entity_bank_master_infinity_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_11 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfout3.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3 (entity_bank_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfcopyOfoutput.select(F.col("membership_id").alias("membership_id"), F.col("bank_account_number").alias("bank_account_number"), F.col("bank_account_name").alias("bank_account_name"), F.col("bank_ifsc_code").alias("bank_ifsc_code"), F.col("bank_name").alias("bank_name"), F.col("branch_name").alias("branch_name"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("cont_no").alias("cont_no"), F.col("crt_date").alias("crt_date"), F.col("application_id").alias("application_id"), F.col("application_form_id").alias("application_form_id"), F.col("loan_account_no").alias("loan_account_no"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("account_type").alias("account_type"), F.col("application_number").alias("application_number"), F.col("coinumber").alias("coinumber")), _t, 'UPDATE_OR_INSERT', keys=['source_application', 'application_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row8 = write_json_field(df_copyOfinvalid_rejected_, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('coi_number', 'coi_number', False)], groups=[('rejection_id', 'rejection_id'), ('rejection_reason', 'rejection_reason'), ('source_field', 'source_field')]).select(['root', 'rejection_reason', 'rejection_id', 'source_field'])
    # --- tMap tMap_6
    _m = df_row8.alias('row8')
    df_copyOfcopyOfout2 = _m.select(
    F.col("row8.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row8.source_field").alias('source_field'),
    F.col("row8.root").alias('rejected_record'),
    F.col("row8.rejection_reason").alias('rejection_reason'),
    F.lit('entity_bank_master_infinity_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_9 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfout2.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    # --- tPostgresqlConnection tDBConnection_2 (log_db)
    # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
    pass
    # COMPONENT_OK -> tDBInput_5 is deactivated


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
