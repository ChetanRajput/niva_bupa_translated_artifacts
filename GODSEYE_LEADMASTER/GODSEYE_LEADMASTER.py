# Databricks notebook source
# Translated from Talend job GODSEYE_LEADMASTER 1.5 (GODSEYE_LEADMASTER/process/GODSEYE_LEADMASTER_1.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'GODSEYE_LEADMASTER'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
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
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': None,
 'source_system': 'godseye',
 'source_table_name': None,
 'table_name': None,
 'target_table_name': 'lead_master',
 'context_file_path': None,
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
 'sourcedbmainschema': 'godseye',
 'sourcedbmainschema2': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_presales',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'config_file_path': '"/home/nivanewbi/context_godseye.txt"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs'}  # non-secret values from the Talend context file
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
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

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
    df_row4 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `table_name` = '{context.target_table_name}' AND `status` = 'success'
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
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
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
    globalMap['recordCount'] = globalMap.get('tDBOutput_9_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_9_NB_LINE_UPDATED')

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
    # schema cur_presales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`status_change_date_and_time`) AS last_load_date
FROM `nivabupa_{env}_presales_catalog`.nivabupa_presales_curated.`{context.target_table_name}`
WHERE
  `sourcing_application` = 'GODSEYE'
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
    globalMap['tDBOutput_3_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_INSERTED'] = int('0')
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
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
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

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (godeye_source full load)
    df_row1 = by_position(read_sql(f"""
/* -PRE prod */
SELECT
  leads.`id` AS lead_id,
  leads.`created_at` AS lead_created_date,
  leads.`updated_at` AS status_change_date_and_time,
  leads.`sub_status_id` AS lead_status_type_id,
  leads.`sub_sub_status_id` AS lead_rejection_reassign_reason_id,
  leads.`is_parent` AS is_parent,
  leads.`parent_id` AS parent_lead_id,
  leads.`hash_mobile` AS encripted_mobile_number,
  leads.`mobile_number` AS lead_mobile_no,
  leads.`email` AS lead_email_id,
  ca.`name` AS city_name,
  leads.`proposer_name` AS lead_name,
  leads.`region` AS lead_region,
  leads.`utm_source` AS utm_source,
  leads.`utm_campaign` AS utm_type,
  leads.`utm_term` AS utm_term,
  leads.`suggested_individual_sum_insured` AS lead_individual_si_recomend,
  leads.`suggested_family_floater_sum_insured` AS lead_floater_si_recomend,
  leads.`suggested_product` AS lead_product_recomend,
  leads.`is_int_number` AS lead_outside_india,
  leads.`lead_score` AS lead_score,
  leads.`lead_score_class` AS lead_propensity,
  leads.`policy_no` AS policy_no,
  details.`type` AS type_of_lead,
  details.`proposer_address` AS lead_address,
  details.`additional_info` AS additional_lead_info,
  product.`name` AS name_of_the_product,
  source_param_master.`source_param` AS lead_source_param,
  source_param_category.`source_param_category` AS lead_source_param_category,
  lead_source_master.`lead_source` AS lead_source,
  lead_source_category.`lead_source_category` AS lead_source_category,
  dnc_number.`is_active` AS do_not_call_flag,
  status_master.`status` AS lead_status,
  group_master.`name` AS lead_campaign_group,
  auth_user.`employee_code` AS emp_code,
  sub_status_master.`sub_status` AS lead_status_type,
  sub_sub_status_master.`sub_sub_status` AS lead_rejection_reassign_reason,
  details.`lead_id` AS lead_id_d,
  business.`business` AS lead_business_type,
  leads.`is_assigned` AS lead_assigned_status,
  leads.`utm_medium` AS utm_medium,
  leads.`creation_source` AS lead_creation_source,
  leads.`old_dialer_lead_id` AS old_dialer_lead_id,
  leads.`is_active` AS lead_active,
  max_group_mapping.`group_id` AS agent_group_id,
  details.`proposer_dob` AS lead_dob,
  max_agent_mapping.`group_id` AS lead_group_id,
  max_agent_mapping.`max_agent_updated_date` AS agent_updated_at,
  cbm.`is_auto` AS auto_call_back,
  leads.`old_lead_id` AS old_lead_id,
  leads.`assigned_campaign` AS lead_campaign,
  cbm.`start_time` AS callback_date_time,
  leads.`preffered_call_time` AS preffered_call_time,
  leads.etl_load_date
FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.crm_leads AS leads
LEFT JOIN (
  SELECT
    `lead_id`,
    max_id
  FROM (
    SELECT
      `lead_id` AS `lead_id`,
      `id` AS max_id,
      ROW_NUMBER() OVER (PARTITION BY `lead_id` ORDER BY `lead_id` NULLS LAST, `id` DESC NULLS FIRST) AS _row_number
    FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.new_lead_details
  ) AS _t
  WHERE
    _row_number = 1
) AS max_details
  ON leads.`id` = max_details.`lead_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.new_lead_details AS details
  ON details.`id` = max_details.`max_id`
LEFT JOIN (
  SELECT
    `lead_id`,
    `group_id`,
    max_agent_updated_date,
    max_agent_mapping_id
  FROM (
    SELECT
      `lead_id` AS `lead_id`,
      `group_id` AS `group_id`,
      `updated_at` AS max_agent_updated_date,
      `id` AS max_agent_mapping_id,
      ROW_NUMBER() OVER (
        PARTITION BY `lead_id`
        ORDER BY `lead_id` NULLS LAST, `updated_at` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.agent_lead_mapping
    WHERE
      `agent_id` IS NOT NULL AND `is_active` = 'true'
  ) AS _t
  WHERE
    _row_number = 1
) AS max_agent_mapping
  ON leads.`id` = max_agent_mapping.`lead_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.agent_lead_mapping AS agent_lead_mapping
  ON agent_lead_mapping.`id` = max_agent_mapping.`max_agent_mapping_id`
LEFT JOIN (
  SELECT
    `agent_id`,
    `group_id`
  FROM (
    SELECT
      `agent_id` AS `agent_id`,
      `group_id` AS `group_id`,
      ROW_NUMBER() OVER (
        PARTITION BY `agent_id`
        ORDER BY `agent_id` NULLS LAST, `updated_at` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.group_agent_mapping
    WHERE
      `is_active` = 'true'
  ) AS _t
  WHERE
    _row_number = 1
) AS max_group_mapping
  ON agent_lead_mapping.`agent_id` = max_group_mapping.`agent_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.product AS product
  ON product.`id` = details.`product_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.source_param_master AS source_param_master
  ON source_param_master.`id` = details.`source_param_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.source_param_category AS source_param_category
  ON source_param_category.`id` = source_param_master.`category_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.lead_source_master AS lead_source_master
  ON lead_source_master.`id` = details.`lead_source_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.lead_source_category AS lead_source_category
  ON lead_source_category.`id` = lead_source_master.`category_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.dnc_number AS dnc_number
  ON dnc_number.`phone_number` = leads.`mobile_number`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.status_master AS status_master
  ON status_master.`id` = leads.`status_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.group_master AS group_master
  ON max_group_mapping.`group_id` = group_master.`id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.auth_user AS auth_user
  ON auth_user.`id` = agent_lead_mapping.`agent_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.sub_status_master AS sub_status_master
  ON sub_status_master.`id` = leads.`sub_status_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.sub_sub_status_master AS sub_sub_status_master
  ON sub_sub_status_master.`id` = leads.`sub_sub_status_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.business AS business
  ON business.`id` = leads.`business_id`
LEFT JOIN (
  SELECT
    `lead_id`,
    `is_auto`,
    `updated_at`,
    `start_time`
  FROM (
    SELECT
      cl.`lead_id` AS `lead_id`,
      c.`is_auto` AS `is_auto`,
      cl.`updated_at` AS `updated_at`,
      c.`start_time` AS `start_time`,
      ROW_NUMBER() OVER (
        PARTITION BY cl.`lead_id`
        ORDER BY cl.`lead_id` NULLS LAST, cl.`updated_at` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.callback_lead_mapping AS cl
    INNER JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.callback AS c
      ON c.`id` = CAST(cl.`callback_id` AS INT)
    WHERE
      CAST(cl.`updated_at` AS DATE) >= CURRENT_DATE - INTERVAL '90' DAYS
  ) AS _t
  WHERE
    _row_number = 1
) AS cbm
  ON CAST(cbm.`lead_id` AS INT) = leads.`id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.city AS ca
  ON ca.`id` = details.`city_id`
WHERE
  CAST(leads.`created_at` AS DATE) >= '2020-04-01' /* leads.\"created_at\"::DATE >= '2025-02-24' */
"""), ['lead_id', 'lead_created_date', 'status_change_date_and_time', 'lead_status_type_id', 'lead_rejection_reassign_reason_id', 'is_parent', 'parent_lead_id', 'encripted_mobile_number', 'lead_mobile_no', 'lead_email_id', 'city_name', 'lead_name', 'lead_region', 'utm_source', 'utm_type', 'utm_term', 'lead_individual_si_recomend', 'lead_floater_si_recomend', 'lead_product_recomend', 'lead_outside_india', 'lead_score', 'lead_propensity', 'policy_no', 'type_of_lead', 'lead_address', 'additional_lead_info', 'name_of_the_product', 'lead_source_param', 'lead_source_param_category', 'lead_source', 'lead_source_category', 'do_not_call_flag', 'lead_status', 'lead_campaign_group', 'emp_code', 'lead_status_type', 'lead_Rejection_reassign_reason', 'lead_id_d', 'lead_business_type', 'lead_assigned_status', 'utm_medium', 'lead_creation_source', 'old_dialer_lead_id', 'lead_active', 'agent_group_id', 'lead_dob', 'lead_group_id', 'agent_updated_at', 'auto_call_back', 'old_lead_id', 'lead_campaign', 'callback_date_time', 'preffered_call_time', 'etl_load_date'])
    df_row1 = talend_schema(df_row1, [('lead_id', 'String'), ('lead_created_date', 'Date'), ('status_change_date_and_time', 'Date'), ('lead_status_type_id', 'String'), ('lead_rejection_reassign_reason_id', 'String'), ('is_parent', 'Boolean'), ('parent_lead_id', 'String'), ('encripted_mobile_number', 'String'), ('lead_mobile_no', 'String'), ('lead_email_id', 'String'), ('city_name', 'String'), ('lead_name', 'String'), ('lead_region', 'String'), ('utm_source', 'String'), ('utm_type', 'String'), ('utm_term', 'String'), ('lead_individual_si_recomend', 'String'), ('lead_floater_si_recomend', 'String'), ('lead_product_recomend', 'String'), ('lead_outside_india', 'Boolean'), ('lead_score', 'String'), ('lead_propensity', 'String'), ('policy_no', 'String'), ('type_of_lead', 'String'), ('lead_address', 'String'), ('additional_lead_info', 'String'), ('name_of_the_product', 'String'), ('lead_source_param', 'String'), ('lead_source_param_category', 'String'), ('lead_source', 'String'), ('lead_source_category', 'String'), ('do_not_call_flag', 'Boolean'), ('lead_status', 'String'), ('lead_campaign_group', 'String'), ('emp_code', 'String'), ('lead_status_type', 'String'), ('lead_Rejection_reassign_reason', 'String'), ('lead_id_d', 'String'), ('lead_business_type', 'String'), ('lead_assigned_status', 'Boolean'), ('utm_medium', 'String'), ('lead_creation_source', 'String'), ('old_dialer_lead_id', 'String'), ('lead_active', 'String'), ('agent_group_id', 'String'), ('lead_dob', 'Date'), ('lead_group_id', 'String'), ('agent_updated_at', 'Date'), ('auto_call_back', 'Boolean'), ('old_lead_id', 'Integer'), ('lead_campaign', 'String'), ('callback_date_time', 'Date'), ('preffered_call_time', 'Date'), ('etl_load_date', 'Date')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    df_output_ = _m.select(
    F.col("row1.lead_id").alias('lead_id'),
    F.col("row1.lead_created_date").alias('lead_created_date'),
    F.col("row1.status_change_date_and_time").alias('status_change_date_and_time'),
    F.lit(None).alias('status_updated_by'),
    F.lit(None).alias('lead_createdby'),
    F.col("row1.lead_source").alias('lead_source'),
    F.lit(None).alias('partner_employee_id'),
    F.col("row1.lead_name").alias('lead_name'),
    F.col("row1.name_of_the_product").alias('name_of_the_product'),
    F.lit('NA').alias('lob'),
    F.col("row1.lead_status").alias('lead_status'),
    F.col("row1.lead_individual_si_recomend").alias('lead_individual_si_recomend'),
    F.lit(None).alias('lead_assigned_to'),
    F.lit('NA').alias('e_branch_code'),
    F.lit('NA').alias('e_branch_name'),
    F.lit(None).alias('partner_fls_designation'),
    F.lit(None).alias('partner_fls_name'),
    F.lit(None).alias('mobile_number'),
    F.lit(None).alias('partner_fls'),
    F.col("row1.emp_code").alias('emp_code'),
    F.lit(None).alias('bank_name'),
    F.lit('NA').alias('rsm_tm_name'),
    F.lit(None).alias('application_number'),
    F.lit(None).alias('bank_cust_refno'),
    F.lit(None).alias('bank_account_number'),
    F.lit(None).alias('lead_created_by'),
    F.lit(None).alias('sub_channel_name'),
    F.lit(None).alias('channel_name'),
    F.lit(None).alias('lead_journey'),
    F.lit(None).alias('customer_segment'),
    F.lit(None).alias('creation_source'),
    F.col("row1.type_of_lead").alias('type_of_lead'),
    F.col("row1.lead_status_type_id").alias('lead_status_type_id'),
    F.col("row1.lead_status_type").alias('lead_status_type'),
    F.col("row1.lead_rejection_reassign_reason_id").alias('lead_rejection_reassign_reason_id'),
    F.col("row1.lead_Rejection_reassign_reason").alias('lead_rejection_reassign_reason'),
    F.col("row1.lead_product_recomend").alias('lead_product_recomend'),
    F.col("row1.is_parent").alias('is_parent'),
    F.col("row1.parent_lead_id").alias('parent_lead_id'),
    F.col("row1.encripted_mobile_number").alias('encripted_mobile_number'),
    F.col("row1.lead_mobile_no").alias('lead_mobile_no'),
    F.col("row1.lead_email_id").alias('lead_email_id'),
    F.col("row1.city_name").alias('city_name'),
    F.col("row1.lead_region").alias('lead_region'),
    F.col("row1.lead_address").alias('lead_address'),
    F.col("row1.utm_source").alias('utm_source'),
    F.col("row1.utm_type").alias('utm_type'),
    F.col("row1.utm_term").alias('utm_term'),
    F.col("row1.lead_floater_si_recomend").alias('lead_floater_si_recomend'),
    F.col("row1.lead_outside_india").alias('lead_outside_india'),
    F.col("row1.do_not_call_flag").alias('do_not_call_flag'),
    F.col("row1.lead_source_category").alias('lead_source_category'),
    F.col("row1.lead_source_param").alias('lead_source_param'),
    F.col("row1.lead_source_param_category").alias('lead_source_param_category'),
    F.col("row1.lead_score").alias('lead_score'),
    F.col("row1.lead_propensity").alias('lead_propensity'),
    F.col("row1.additional_lead_info").alias('additional_lead_info'),
    F.col("row1.policy_no").alias('policy_no'),
    F.lit('GODSEYE').alias('sourcing_application'),
    F.lit(None).alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('branch_type'),
    F.lit('NA').alias('agentID'),
    F.col("row1.lead_campaign_group").alias('lead_campaign_group'),
    F.lit(None).alias('application_id'),
    F.col("row1.etl_load_date").alias('replicationdatetime'),
    F.col("row1.lead_id_d").alias('lead_id_d'),
    F.col("row1.lead_business_type").alias('lead_business_type'),
    F.col("row1.lead_group_id").alias('lead_group_id'),
    F.col("row1.agent_group_id").alias('agent_group_id'),
    F.col("row1.utm_medium").alias('utm_medium'),
    F.col("row1.lead_creation_source").alias('lead_creation_source'),
    F.col("row1.old_dialer_lead_id").alias('old_dialer_lead_id'),
    F.col("row1.lead_active").alias('lead_active'),
    F.col("row1.lead_dob").alias('lead_dob'),
    F.col("row1.agent_updated_at").alias('agent_updated_at'),
    F.col("row1.lead_assigned_status").alias('lead_assigned_status'),
    F.col("row1.lead_campaign").alias('lead_campaign'),
    F.col("row1.auto_call_back").alias('auto_call_back'),
    F.col("row1.old_lead_id").alias('old_lead_id'),
    F.col("row1.callback_date_time").alias('callback_date_time'),
    F.col("row1.preffered_call_time").alias('preffered_call_time')
)
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_output_, ['lead_id', 'sourcing_application'], case_sensitive=False)
    df_row8 = _uniq
    # --- tPostgresqlOutput tDBOutput_1 (lead_master)
    _t = f"nivabupa_{env}_presales_catalog.nivabupa_presales_curated.{context.target_table_name}"
    _res = write_delta(df_row8.select(F.col("lead_id").alias("lead_id"), F.col("lead_created_date").alias("lead_created_date"), F.col("status_change_date_and_time").alias("status_change_date_and_time"), F.col("status_updated_by").alias("status_updated_by"), F.col("lead_createdby").alias("lead_createdby"), F.col("lead_source").alias("lead_source"), F.col("partner_employee_id").alias("partner_employee_id"), F.col("lead_name").alias("lead_name"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("lob").alias("lob"), F.col("lead_status").alias("lead_status"), F.col("lead_individual_si_recomend").alias("lead_individual_si_recomend"), F.col("lead_assigned_to").alias("lead_assigned_to"), F.col("e_branch_code").alias("e_branch_code"), F.col("e_branch_name").alias("e_branch_name"), F.col("partner_fls_designation").alias("partner_fls_designation"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("mobile_number").alias("mobile_number"), F.col("partner_fls").alias("partner_fls"), F.col("emp_code").alias("emp_code"), F.col("bank_name").alias("bank_name"), F.col("rsm_tm_name").alias("rsm_tm_name"), F.col("application_number").alias("application_number"), F.col("bank_cust_refno").alias("bank_cust_refno"), F.col("bank_account_number").alias("bank_account_number"), F.col("lead_created_by").alias("lead_created_by"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("channel_name").alias("channel_name"), F.col("lead_journey").alias("lead_journey"), F.col("customer_segment").alias("customer_segment"), F.col("creation_source").alias("creation_source"), F.col("type_of_lead").alias("type_of_lead"), F.col("lead_status_type_id").alias("lead_status_type_id"), F.col("lead_status_type").alias("lead_status_type"), F.col("lead_rejection_reassign_reason_id").alias("lead_rejection_reassign_reason_id"), F.col("lead_rejection_reassign_reason").alias("lead_rejection_reassign_reason"), F.col("lead_product_recomend").alias("lead_product_recomend"), F.col("is_parent").alias("is_parent"), F.col("parent_lead_id").alias("parent_lead_id"), F.col("encripted_mobile_number").alias("encripted_mobile_number"), F.col("lead_mobile_no").alias("lead_mobile_no"), F.col("lead_email_id").alias("lead_email_id"), F.col("city_name").alias("city_name"), F.col("lead_region").alias("lead_region"), F.col("lead_address").alias("lead_address"), F.col("utm_source").alias("utm_source"), F.col("utm_type").alias("utm_type"), F.col("utm_term").alias("utm_term"), F.col("lead_floater_si_recomend").alias("lead_floater_si_recomend"), F.col("lead_outside_india").alias("lead_outside_india"), F.col("do_not_call_flag").alias("do_not_call_flag"), F.col("lead_source_category").alias("lead_source_category"), F.col("lead_source_param").alias("lead_source_param"), F.col("lead_source_param_category").alias("lead_source_param_category"), F.col("lead_score").alias("lead_score"), F.col("lead_propensity").alias("lead_propensity"), F.col("additional_lead_info").alias("additional_lead_info"), F.col("policy_no").alias("policy_no"), F.col("sourcing_application").alias("sourcing_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("branch_type").alias("branch_type"), F.col("agentID").alias("agentid"), F.col("lead_campaign_group").alias("lead_campaign_group"), F.col("application_id").alias("application_id"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("lead_id_d").alias("lead_id_d"), F.col("lead_business_type").alias("lead_business_type"), F.col("lead_group_id").alias("lead_group_id"), F.col("agent_group_id").alias("agent_group_id"), F.col("utm_medium").alias("utm_medium"), F.col("lead_creation_source").alias("lead_creation_source"), F.col("old_dialer_lead_id").alias("old_dialer_lead_id"), F.col("lead_active").alias("lead_active"), F.col("lead_dob").alias("lead_dob"), F.col("agent_updated_at").alias("agent_updated_at"), F.col("lead_assigned_status").alias("lead_assigned_status"), F.col("lead_campaign").alias("lead_campaign"), F.col("auto_call_back").alias("auto_call_back"), F.col("old_lead_id").alias("old_lead_id"), F.col("callback_date_time").alias("callback_date_time"), F.col("preffered_call_time").alias("preffered_call_time")), _t, 'INSERT', keys=['lead_id', 'sourcing_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (godeye_source)
    df_row2 = by_position(read_sql(f"""
/* -PRE prod */
SELECT
  leads.`id` AS lead_id,
  leads.`created_at` AS lead_created_date,
  leads.`updated_at` AS status_change_date_and_time,
  leads.`sub_status_id` AS lead_status_type_id,
  leads.`sub_sub_status_id` AS lead_rejection_reassign_reason_id,
  leads.`is_parent` AS is_parent,
  leads.`parent_id` AS parent_lead_id,
  leads.`hash_mobile` AS encripted_mobile_number,
  leads.`mobile_number` AS lead_mobile_no,
  leads.`email` AS lead_email_id,
  ca.`name` AS city_name,
  leads.`proposer_name` AS lead_name,
  leads.`region` AS lead_region,
  leads.`utm_source` AS utm_source,
  leads.`utm_campaign` AS utm_type,
  leads.`utm_term` AS utm_term,
  leads.`suggested_individual_sum_insured` AS lead_individual_si_recomend,
  leads.`suggested_family_floater_sum_insured` AS lead_floater_si_recomend,
  leads.`suggested_product` AS lead_product_recomend,
  leads.`is_int_number` AS lead_outside_india,
  leads.`lead_score` AS lead_score,
  leads.`lead_score_class` AS lead_propensity,
  leads.`policy_no` AS policy_no,
  details.`type` AS type_of_lead,
  details.`proposer_address` AS lead_address,
  details.`additional_info` AS additional_lead_info,
  product.`name` AS name_of_the_product,
  source_param_master.`source_param` AS lead_source_param,
  source_param_category.`source_param_category` AS lead_source_param_category,
  lead_source_master.`lead_source` AS lead_source,
  lead_source_category.`lead_source_category` AS lead_source_category,
  dnc_number.`is_active` AS do_not_call_flag,
  status_master.`status` AS lead_status,
  group_master.`name` AS lead_campaign_group,
  auth_user.`employee_code` AS emp_code,
  sub_status_master.`sub_status` AS lead_status_type,
  sub_sub_status_master.`sub_sub_status` AS lead_rejection_reassign_reason,
  details.`lead_id` AS lead_id_d,
  business.`business` AS lead_business_type,
  leads.`is_assigned` AS lead_assigned_status,
  leads.`utm_medium` AS utm_medium,
  leads.`creation_source` AS lead_creation_source,
  leads.`old_dialer_lead_id` AS old_dialer_lead_id,
  leads.`is_active` AS lead_active,
  max_group_mapping.`group_id` AS agent_group_id,
  details.`proposer_dob` AS lead_dob,
  max_agent_mapping.`group_id` AS lead_group_id,
  max_agent_mapping.`max_agent_updated_date` AS agent_updated_at,
  cbm.`is_auto` AS auto_call_back,
  leads.`old_lead_id` AS old_lead_id,
  leads.`assigned_campaign` AS lead_campaign,
  cbm.`start_time` AS callback_date_time,
  leads.`preffered_call_time` AS preffered_call_time,
  leads.etl_load_date,
  leads.lead_directory AS lead_dir,
  leads.directory_slug
FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.crm_leads AS leads
LEFT JOIN (
  SELECT
    `lead_id`,
    max_id
  FROM (
    SELECT
      `lead_id` AS `lead_id`,
      `id` AS max_id,
      ROW_NUMBER() OVER (PARTITION BY `lead_id` ORDER BY `lead_id` NULLS LAST, `id` DESC NULLS FIRST) AS _row_number
    FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.new_lead_details
  ) AS _t
  WHERE
    _row_number = 1
) AS max_details
  ON leads.`id` = max_details.`lead_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.new_lead_details AS details
  ON details.`id` = max_details.`max_id`
LEFT JOIN (
  SELECT
    `lead_id`,
    `group_id`,
    max_agent_updated_date,
    max_agent_mapping_id
  FROM (
    SELECT
      `lead_id` AS `lead_id`,
      `group_id` AS `group_id`,
      `updated_at` AS max_agent_updated_date,
      `id` AS max_agent_mapping_id,
      ROW_NUMBER() OVER (
        PARTITION BY `lead_id`
        ORDER BY `lead_id` NULLS LAST, `updated_at` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.agent_lead_mapping
    WHERE
      `agent_id` IS NOT NULL AND `is_active` = 'true'
  ) AS _t
  WHERE
    _row_number = 1
) AS max_agent_mapping
  ON leads.`id` = max_agent_mapping.`lead_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.agent_lead_mapping AS agent_lead_mapping
  ON agent_lead_mapping.`id` = max_agent_mapping.`max_agent_mapping_id`
LEFT JOIN (
  SELECT
    `agent_id`,
    `group_id`
  FROM (
    SELECT
      `agent_id` AS `agent_id`,
      `group_id` AS `group_id`,
      ROW_NUMBER() OVER (
        PARTITION BY `agent_id`
        ORDER BY `agent_id` NULLS LAST, `updated_at` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.group_agent_mapping
    WHERE
      `is_active` = 'true'
  ) AS _t
  WHERE
    _row_number = 1
) AS max_group_mapping
  ON agent_lead_mapping.`agent_id` = max_group_mapping.`agent_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.product AS product
  ON product.`id` = details.`product_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.source_param_master AS source_param_master
  ON source_param_master.`id` = details.`source_param_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.source_param_category AS source_param_category
  ON source_param_category.`id` = source_param_master.`category_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.lead_source_master AS lead_source_master
  ON lead_source_master.`id` = details.`lead_source_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.lead_source_category AS lead_source_category
  ON lead_source_category.`id` = lead_source_master.`category_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.dnc_number AS dnc_number
  ON dnc_number.`phone_number` = leads.`mobile_number`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.status_master AS status_master
  ON status_master.`id` = leads.`status_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.group_master AS group_master
  ON max_group_mapping.`group_id` = group_master.`id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.auth_user AS auth_user
  ON auth_user.`id` = agent_lead_mapping.`agent_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.sub_status_master AS sub_status_master
  ON sub_status_master.`id` = leads.`sub_status_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.sub_sub_status_master AS sub_sub_status_master
  ON sub_sub_status_master.`id` = leads.`sub_sub_status_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.business AS business
  ON business.`id` = leads.`business_id`
LEFT JOIN (
  SELECT
    `lead_id`,
    `is_auto`,
    `updated_at`,
    `start_time`
  FROM (
    SELECT
      cl.`lead_id` AS `lead_id`,
      c.`is_auto` AS `is_auto`,
      cl.`updated_at` AS `updated_at`,
      c.`start_time` AS `start_time`,
      ROW_NUMBER() OVER (
        PARTITION BY cl.`lead_id`
        ORDER BY cl.`lead_id` NULLS LAST, cl.`updated_at` DESC NULLS FIRST
      ) AS _row_number
    FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.callback_lead_mapping AS cl
    INNER JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.callback AS c
      ON c.`id` = CAST(cl.`callback_id` AS INT)
    WHERE
      CAST(cl.`updated_at` AS DATE) >= CURRENT_DATE - INTERVAL '90' DAYS
  ) AS _t
  WHERE
    _row_number = 1
) AS cbm
  ON CAST(cbm.`lead_id` AS INT) = leads.`id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.city AS ca
  ON ca.`id` = details.`city_id`
WHERE
  leads.`updated_at` >= '{context.last_load_date}'
  OR details.`updated_at` >= '{context.last_load_date}'
  OR agent_lead_mapping.`updated_at` >= '{context.last_load_date}'
  OR cbm.`updated_at` >= '{context.last_load_date}'
  OR leads.etl_load_date >= '{context.last_load_date}'
"""), ['lead_id', 'lead_created_date', 'status_change_date_and_time', 'lead_status_type_id', 'lead_rejection_reassign_reason_id', 'is_parent', 'parent_lead_id', 'encripted_mobile_number', 'lead_mobile_no', 'lead_email_id', 'city_name', 'lead_name', 'lead_region', 'utm_source', 'utm_type', 'utm_term', 'lead_individual_si_recomend', 'lead_floater_si_recomend', 'lead_product_recomend', 'lead_outside_india', 'lead_score', 'lead_propensity', 'policy_no', 'type_of_lead', 'lead_address', 'additional_lead_info', 'name_of_the_product', 'lead_source_param', 'lead_source_param_category', 'lead_source', 'lead_source_category', 'do_not_call_flag', 'lead_status', 'lead_campaign_group', 'emp_code', 'lead_status_type', 'lead_Rejection_reassign_reason', 'lead_id_d', 'lead_business_type', 'lead_assigned_status', 'utm_medium', 'lead_creation_source', 'old_dialer_lead_id', 'lead_active', 'agent_group_id', 'lead_dob', 'lead_group_id', 'agent_updated_at', 'auto_call_back', 'old_lead_id', 'lead_campaign', 'callback_date_time', 'preffered_call_time', 'etl_load_date', 'lead_dir', 'directory_slug'])
    df_row2 = talend_schema(df_row2, [('lead_id', 'String'), ('lead_created_date', 'Date'), ('status_change_date_and_time', 'Date'), ('lead_status_type_id', 'String'), ('lead_rejection_reassign_reason_id', 'String'), ('is_parent', 'Boolean'), ('parent_lead_id', 'String'), ('encripted_mobile_number', 'String'), ('lead_mobile_no', 'String'), ('lead_email_id', 'String'), ('city_name', 'String'), ('lead_name', 'String'), ('lead_region', 'String'), ('utm_source', 'String'), ('utm_type', 'String'), ('utm_term', 'String'), ('lead_individual_si_recomend', 'String'), ('lead_floater_si_recomend', 'String'), ('lead_product_recomend', 'String'), ('lead_outside_india', 'Boolean'), ('lead_score', 'String'), ('lead_propensity', 'String'), ('policy_no', 'String'), ('type_of_lead', 'String'), ('lead_address', 'String'), ('additional_lead_info', 'String'), ('name_of_the_product', 'String'), ('lead_source_param', 'String'), ('lead_source_param_category', 'String'), ('lead_source', 'String'), ('lead_source_category', 'String'), ('do_not_call_flag', 'Boolean'), ('lead_status', 'String'), ('lead_campaign_group', 'String'), ('emp_code', 'String'), ('lead_status_type', 'String'), ('lead_Rejection_reassign_reason', 'String'), ('lead_id_d', 'String'), ('lead_business_type', 'String'), ('lead_assigned_status', 'Boolean'), ('utm_medium', 'String'), ('lead_creation_source', 'String'), ('old_dialer_lead_id', 'String'), ('lead_active', 'String'), ('agent_group_id', 'String'), ('lead_dob', 'Date'), ('lead_group_id', 'String'), ('agent_updated_at', 'Date'), ('auto_call_back', 'Boolean'), ('old_lead_id', 'Integer'), ('lead_campaign', 'String'), ('callback_date_time', 'Date'), ('preffered_call_time', 'Date'), ('etl_load_date', 'Date'), ('lead_dir', 'String'), ('directory_slug', 'String')])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_output = _m.select(
    F.col("row2.lead_id").alias('lead_id'),
    F.col("row2.lead_created_date").alias('lead_created_date'),
    F.col("row2.status_change_date_and_time").alias('status_change_date_and_time'),
    F.lit(None).alias('status_updated_by'),
    F.lit(None).alias('lead_createdby'),
    F.col("row2.lead_source").alias('lead_source'),
    F.lit(None).alias('partner_employee_id'),
    F.col("row2.lead_name").alias('lead_name'),
    F.col("row2.name_of_the_product").alias('name_of_the_product'),
    F.lit('NA').alias('lob'),
    F.col("row2.lead_status").alias('lead_status'),
    F.col("row2.lead_individual_si_recomend").alias('lead_individual_si_recomend'),
    F.lit(None).alias('lead_assigned_to'),
    F.lit('NA').alias('e_branch_code'),
    F.lit('NA').alias('e_branch_name'),
    F.lit(None).alias('partner_fls_designation'),
    F.lit(None).alias('partner_fls_name'),
    F.lit(None).alias('mobile_number'),
    F.lit(None).alias('partner_fls'),
    F.col("row2.emp_code").alias('emp_code'),
    F.lit(None).alias('bank_name'),
    F.lit('NA').alias('rsm_tm_name'),
    F.lit(None).alias('application_number'),
    F.lit(None).alias('bank_cust_refno'),
    F.lit(None).alias('bank_account_number'),
    F.lit(None).alias('lead_created_by'),
    F.lit(None).alias('sub_channel_name'),
    F.lit(None).alias('channel_name'),
    F.lit(None).alias('lead_journey'),
    F.lit(None).alias('customer_segment'),
    F.lit(None).alias('creation_source'),
    F.col("row2.type_of_lead").alias('type_of_lead'),
    F.col("row2.lead_status_type_id").alias('lead_status_type_id'),
    F.col("row2.lead_status_type").alias('lead_status_type'),
    F.col("row2.lead_rejection_reassign_reason_id").alias('lead_rejection_reassign_reason_id'),
    F.col("row2.lead_Rejection_reassign_reason").alias('lead_rejection_reassign_reason'),
    F.col("row2.lead_product_recomend").alias('lead_product_recomend'),
    F.col("row2.is_parent").alias('is_parent'),
    F.col("row2.parent_lead_id").alias('parent_lead_id'),
    F.col("row2.encripted_mobile_number").alias('encripted_mobile_number'),
    F.col("row2.lead_mobile_no").alias('lead_mobile_no'),
    F.col("row2.lead_email_id").alias('lead_email_id'),
    F.col("row2.city_name").alias('city_name'),
    F.col("row2.lead_region").alias('lead_region'),
    F.col("row2.lead_address").alias('lead_address'),
    F.col("row2.utm_source").alias('utm_source'),
    F.col("row2.utm_type").alias('utm_type'),
    F.col("row2.utm_term").alias('utm_term'),
    F.col("row2.lead_floater_si_recomend").alias('lead_floater_si_recomend'),
    F.col("row2.lead_outside_india").alias('lead_outside_india'),
    F.col("row2.do_not_call_flag").alias('do_not_call_flag'),
    F.col("row2.lead_source_category").alias('lead_source_category'),
    F.col("row2.lead_source_param").alias('lead_source_param'),
    F.col("row2.lead_source_param_category").alias('lead_source_param_category'),
    F.col("row2.lead_score").alias('lead_score'),
    F.col("row2.lead_propensity").alias('lead_propensity'),
    F.col("row2.additional_lead_info").alias('additional_lead_info'),
    F.col("row2.policy_no").alias('policy_no'),
    F.lit('GODSEYE').alias('sourcing_application'),
    F.lit(None).alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('branch_type'),
    F.lit('NA').alias('agentID'),
    F.col("row2.lead_campaign_group").alias('lead_campaign_group'),
    F.lit(None).alias('application_id'),
    F.col("row2.etl_load_date").alias('replicationdatetime'),
    F.col("row2.lead_id_d").alias('lead_id_d'),
    F.col("row2.lead_business_type").alias('lead_business_type'),
    F.col("row2.lead_group_id").alias('lead_group_id'),
    F.col("row2.agent_group_id").alias('agent_group_id'),
    F.col("row2.utm_medium").alias('utm_medium'),
    F.col("row2.lead_creation_source").alias('lead_creation_source'),
    F.col("row2.old_dialer_lead_id").alias('old_dialer_lead_id'),
    F.col("row2.lead_active").alias('lead_active'),
    F.col("row2.lead_dob").alias('lead_dob'),
    F.col("row2.agent_updated_at").alias('agent_updated_at'),
    F.col("row2.lead_assigned_status").alias('lead_assigned_status'),
    F.col("row2.lead_campaign").alias('lead_campaign'),
    F.col("row2.auto_call_back").alias('auto_call_back'),
    F.col("row2.old_lead_id").alias('old_lead_id'),
    F.col("row2.callback_date_time").alias('callback_date_time'),
    F.col("row2.preffered_call_time").alias('preffered_call_time'),
    F.col("row2.lead_dir").alias('lead_dir'),
    F.col("row2.directory_slug").alias('directory_slug')
)
    # --- tUniqRow tUniqRow_2
    _uniq, _dups = tUniqRow(df_output, ['lead_id'], case_sensitive=False)
    df_row11 = _uniq
    # --- tPostgresqlOutput tDBOutput_9 (lead_master)
    _t = f"nivabupa_{env}_presales_catalog.nivabupa_presales_curated.{context.target_table_name}"
    _res = write_delta(df_row11.select(F.col("lead_id").alias("lead_id"), F.col("lead_created_date").alias("lead_created_date"), F.col("status_change_date_and_time").alias("status_change_date_and_time"), F.col("status_updated_by").alias("status_updated_by"), F.col("lead_createdby").alias("lead_createdby"), F.col("lead_source").alias("lead_source"), F.col("partner_employee_id").alias("partner_employee_id"), F.col("lead_name").alias("lead_name"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("lob").alias("lob"), F.col("lead_status").alias("lead_status"), F.col("lead_individual_si_recomend").alias("lead_individual_si_recomend"), F.col("lead_assigned_to").alias("lead_assigned_to"), F.col("e_branch_code").alias("e_branch_code"), F.col("e_branch_name").alias("e_branch_name"), F.col("partner_fls_designation").alias("partner_fls_designation"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("mobile_number").alias("mobile_number"), F.col("partner_fls").alias("partner_fls"), F.col("emp_code").alias("emp_code"), F.col("bank_name").alias("bank_name"), F.col("rsm_tm_name").alias("rsm_tm_name"), F.col("application_number").alias("application_number"), F.col("bank_cust_refno").alias("bank_cust_refno"), F.col("bank_account_number").alias("bank_account_number"), F.col("lead_created_by").alias("lead_created_by"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("channel_name").alias("channel_name"), F.col("lead_journey").alias("lead_journey"), F.col("customer_segment").alias("customer_segment"), F.col("creation_source").alias("creation_source"), F.col("type_of_lead").alias("type_of_lead"), F.col("lead_status_type_id").alias("lead_status_type_id"), F.col("lead_status_type").alias("lead_status_type"), F.col("lead_rejection_reassign_reason_id").alias("lead_rejection_reassign_reason_id"), F.col("lead_rejection_reassign_reason").alias("lead_rejection_reassign_reason"), F.col("lead_product_recomend").alias("lead_product_recomend"), F.col("is_parent").alias("is_parent"), F.col("parent_lead_id").alias("parent_lead_id"), F.col("encripted_mobile_number").alias("encripted_mobile_number"), F.col("lead_mobile_no").alias("lead_mobile_no"), F.col("lead_email_id").alias("lead_email_id"), F.col("city_name").alias("city_name"), F.col("lead_region").alias("lead_region"), F.col("lead_address").alias("lead_address"), F.col("utm_source").alias("utm_source"), F.col("utm_type").alias("utm_type"), F.col("utm_term").alias("utm_term"), F.col("lead_floater_si_recomend").alias("lead_floater_si_recomend"), F.col("lead_outside_india").alias("lead_outside_india"), F.col("do_not_call_flag").alias("do_not_call_flag"), F.col("lead_source_category").alias("lead_source_category"), F.col("lead_source_param").alias("lead_source_param"), F.col("lead_source_param_category").alias("lead_source_param_category"), F.col("lead_score").alias("lead_score"), F.col("lead_propensity").alias("lead_propensity"), F.col("additional_lead_info").alias("additional_lead_info"), F.col("policy_no").alias("policy_no"), F.col("sourcing_application").alias("sourcing_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("branch_type").alias("branch_type"), F.col("agentID").alias("agentid"), F.col("lead_campaign_group").alias("lead_campaign_group"), F.col("application_id").alias("application_id"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("lead_id_d").alias("lead_id_d"), F.col("lead_business_type").alias("lead_business_type"), F.col("lead_group_id").alias("lead_group_id"), F.col("agent_group_id").alias("agent_group_id"), F.col("utm_medium").alias("utm_medium"), F.col("lead_creation_source").alias("lead_creation_source"), F.col("old_dialer_lead_id").alias("old_dialer_lead_id"), F.col("lead_active").alias("lead_active"), F.col("lead_dob").alias("lead_dob"), F.col("agent_updated_at").alias("agent_updated_at"), F.col("lead_assigned_status").alias("lead_assigned_status"), F.col("lead_campaign").alias("lead_campaign"), F.col("auto_call_back").alias("auto_call_back"), F.col("old_lead_id").alias("old_lead_id"), F.col("callback_date_time").alias("callback_date_time"), F.col("preffered_call_time").alias("preffered_call_time"), F.col("lead_dir").alias("lead_dir"), F.col("directory_slug").alias("directory_slug")), _t, 'UPDATE_OR_INSERT', keys=['lead_id', 'sourcing_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v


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
