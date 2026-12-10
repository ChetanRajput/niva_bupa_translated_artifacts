# Databricks notebook source
# Translated from Talend job agent_activity_master_godseye 0.5 (agent_activity_master/process/agent_activity_master_godseye_0.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'agent_activity_master_godseye'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'sourcedbport': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'sourcedbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbdatabase': 'String',
 'source_system': 'String',
 'table_name': 'String',
 'load_from_date': 'String',
 'last_load_date': 'String',
 'source_table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'dbclass': 'String',
 'dbusername': 'String',
 'javaurl': 'String',
 'saltkey': 'String',
 'secretkey': 'String',
 'source_system2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema2': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'dbdriver': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'sourcedbport': '5432',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'sourcedbserver': '172.23.119.185',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_presales',
 'targetdblogschema': 'log_db',
 'sourcedbmainschema': 'UNO',
 'sourcedbdatabase': 'postgres',
 'source_system': 'uno',
 'table_name': None,
 'load_from_date': '1900-01-01 00:00:00',
 'last_load_date': None,
 'source_table_name': None,
 'target_table_name': 'agent_activity_master',
 'context_file_path': None,
 'dbclass': None,
 'dbusername': None,
 'javaurl': None,
 'saltkey': None,
 'secretkey': None,
 'source_system2': 'godseye',
 'endtime': None,
 'sourcedbmainschema2': 'godseye',
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'dbdriver': None,
 'config_file_path': '"/home/nivanewbi/context_agent_activity_master.csv"',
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
    globalMap['tDBOutput_14_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_7_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_7_NB_LINE_INSERTED'] = int('0')
    context.source_table_name = 'call_data_history'
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_2()  # SUBJOB_OK tJava_1 -> tJava_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_2 -> tDBInput_1
    sj_tJava_3()  # SUBJOB_OK tJava_2 -> tJava_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_3 -> tJava_9
        sj_tJava_9()
    if context.incrementalload:  # RunIf tJava_3 -> tJava_10
        sj_tJava_10()
    sj_tJava_4()  # SUBJOB_OK tJava_3 -> tJava_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_5 -> tDBInput_2
    sj_tJava_6()  # SUBJOB_OK tJava_5 -> tJava_6

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_2
    sj_tJava_7()  # SUBJOB_OK tJava_6 -> tJava_7

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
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
    # --- tPostgresqlOutput tDBOutput_1
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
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
    # --- tSendMail tSendMail_2
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_8()  # COMPONENT_ERROR tDBConnection_1 -> tJava_8
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_8 -> tSendMail_1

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
    sj_tJava_12()  # COMPONENT_OK tJavaRow_2 -> tJava_12

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_14_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_5()  # COMPONENT_OK tJava_10 -> tDBInput_5
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_10 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_7_NB_LINE_UPDATED')

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (stg_tb_fl)
    # schema cur_presales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(updated_at_call_data_history) AS last_load_date
FROM `nivabupa_{env}_presales_catalog`.nivabupa_presales_curated.`{context.target_table_name}`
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

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_2 -> tJava_11
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_11 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_12 -> tFixedFlowInput_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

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

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (call_data_history)
    # schema godseye resolved at translation time from context.sourcedbmainschema2
    # schema godseye resolved at translation time from context.sourcedbmainschema2
    # schema godseye resolved at translation time from context.sourcedbmainschema2
    # schema godseye resolved at translation time from context.sourcedbmainschema2
    df_row1 = by_position(read_sql(f"""
SELECT
  a.`lead_id` AS lead_id,
  a.`duration` AS call_duration,
  a.`talktime` AS talk_time,
  a.`before_call_status` AS lead_status,
  a.`before_call_sub_status` AS lead_status_type,
  NULL AS meeting_schedule_date,
  a.`call_id` AS meeting_schedule_id,
  a.`status` AS meeting_schedule_status,
  a.`call_category` AS meeting_type,
  a.`call_hang_up_date_time` AS call_end_datetime,
  a.`call_disposition` AS disposition,
  a.`called_phone_number` AS called_phone_number,
  a.`lead_phone_number` AS mobile_number,
  b.`employee_code` AS employee_code,
  a.`after_call_status` AS agent_feed_back,
  a.`call_date_time` AS agent_called_date_time,
  a.`agent_id` AS calling_agent_id,
  b.`name` AS calling_agent_name,
  a.`call_disposition` AS calling_status,
  a.`call_hang_up_date_time` AS agent_called_end_date_time,
  f.`user_id` AS calling_team_id,
  g.`name` AS calling_team_name,
  'Gods Eye call data' AS source_application,
  a.`updated_at` AS updated_at_call_data_history,
  'NA' AS e_branch_code,
  CAST('1900-01-01 00:00:00' AS TIMESTAMP) AS lead_created_date,
  a.`disconnected_by`,
  a.`mark_complete_time`,
  a.`created_at`,
  a.`updated_at`,
  a.`etl_load_date` AS `replicationdatetime`
FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.`{context.source_table_name}` AS a
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.auth_user AS b
  ON a.`agent_id` = b.`id`
LEFT JOIN (
  SELECT
    *
  FROM (
    SELECT
      e.`id`,
      e.`user_id`,
      e.`team_id`,
      RANK() OVER (PARTITION BY e.`user_id` ORDER BY e.`id` DESC NULLS FIRST) AS idRank
    FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.user_team_mapping AS e
  ) AS n
  WHERE
    idRank = 1
) AS f
  ON b.`id` = f.`user_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.user_teams AS g
  ON g.`id` = f.`team_id`
WHERE
  CAST(a.`created_at` AS DATE) >= '2020-04-01'
"""), ['lead_id', 'call_duration', 'talk_time', 'lead_status', 'lead_status_type', 'meeting_schedule_date', 'meeting_schedule_id', 'meeting_schedule_status', 'meeting_type', 'call_end_datetime', 'disposition', 'called_phone_number', 'mobile_number', 'employee_code', 'agent_feed_back', 'agent_called_date_time', 'calling_agent_id', 'calling_agent_name', 'calling_status', 'agent_called_end_date_time', 'calling_team_id', 'calling_team_name', 'source_application', 'updated_at_call_data_history', 'e_branch_code', 'lead_created_date', 'disconnected_by', 'mark_complete_time', 'created_at', 'updated_at', 'replicationdatetime'])
    df_row1 = talend_schema(df_row1, [('lead_id', 'Integer'), ('call_duration', 'String'), ('talk_time', 'String'), ('lead_status', 'String'), ('lead_status_type', 'String'), ('meeting_schedule_date', 'Date'), ('meeting_schedule_id', 'String'), ('meeting_schedule_status', 'String'), ('meeting_type', 'String'), ('call_end_datetime', 'Date'), ('disposition', 'String'), ('called_phone_number', 'String'), ('mobile_number', 'String'), ('employee_code', 'String'), ('agent_feed_back', 'String'), ('agent_called_date_time', 'Date'), ('calling_agent_id', 'Integer'), ('calling_agent_name', 'String'), ('calling_status', 'String'), ('agent_called_end_date_time', 'Date'), ('calling_team_id', 'Integer'), ('calling_team_name', 'String'), ('source_application', 'String'), ('updated_at_call_data_history', 'Date'), ('e_branch_code', 'String'), ('lead_created_date', 'Date'), ('disconnected_by', 'String'), ('mark_complete_time', 'Date'), ('created_at', 'Date'), ('updated_at', 'Date'), ('replicationdatetime', 'Date')])
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_main_flow = _m.select(
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.lead_id").alias('lead_id'),
    F.col("row1.call_duration").alias('call_duration'),
    F.col("row1.talk_time").alias('talk_time'),
    F.col("row1.lead_status").alias('lead_status'),
    F.col("row1.lead_status_type").alias('lead_status_type'),
    F.col("row1.meeting_schedule_date").alias('meeting_schedule_date'),
    F.col("row1.meeting_schedule_id").alias('meeting_schedule_id'),
    F.col("row1.meeting_schedule_status").alias('meeting_schedule_status'),
    F.col("row1.meeting_type").alias('meeting_type'),
    F.col("row1.call_end_datetime").alias('call_end_datetime'),
    F.col("row1.disposition").alias('disposition'),
    F.col("row1.called_phone_number").alias('called_phone_number'),
    F.col("row1.mobile_number").alias('mobile_number'),
    F.col("row1.employee_code").alias('employee_code'),
    F.col("row1.agent_feed_back").alias('agent_feed_back'),
    F.col("row1.agent_called_date_time").alias('agent_called_date_time'),
    F.col("row1.calling_agent_id").alias('calling_agent_id'),
    F.col("row1.calling_agent_name").alias('calling_agent_name'),
    F.col("row1.calling_status").alias('calling_status'),
    F.col("row1.agent_called_end_date_time").alias('agent_called_end_date_time'),
    F.col("row1.calling_team_id").alias('calling_team_id'),
    F.col("row1.calling_team_name").alias('calling_team_name'),
    F.col("row1.source_application").alias('source_application'),
    F.col("row1.updated_at_call_data_history").alias('updated_at_call_data_history'),
    F.col("row1.e_branch_code").alias('e_branch_code'),
    F.col("row1.lead_created_date").alias('lead_created_date'),
    F.col("row1.disconnected_by").alias('call_disconnected_by'),
    F.col("row1.mark_complete_time").alias('mark_complete_time'),
    F.col("row1.created_at").alias('create_datetime_src'),
    F.col("row1.updated_at").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime')
)
    # --- tPostgresqlOutput tDBOutput_14 (agent_activity_master)
    _t = f"nivabupa_{env}_presales_catalog.nivabupa_presales_curated.{context.target_table_name}"
    _res = write_delta(df_main_flow.select(F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("lead_id").alias("lead_id"), F.col("call_duration").alias("call_duration"), F.col("talk_time").alias("talk_time"), F.col("lead_status").alias("lead_status"), F.col("lead_status_type").alias("lead_status_type"), F.col("meeting_schedule_date").alias("meeting_schedule_date"), F.col("meeting_schedule_id").alias("meeting_schedule_id"), F.col("meeting_schedule_status").alias("meeting_schedule_status"), F.col("meeting_type").alias("meeting_type"), F.col("call_end_datetime").alias("call_end_datetime"), F.col("disposition").alias("disposition"), F.col("called_phone_number").alias("called_phone_number"), F.col("mobile_number").alias("mobile_number"), F.col("employee_code").alias("employee_code"), F.col("agent_feed_back").alias("agent_feed_back"), F.col("agent_called_date_time").alias("agent_called_date_time"), F.col("calling_agent_id").alias("calling_agent_id"), F.col("calling_agent_name").alias("calling_agent_name"), F.col("calling_status").alias("calling_status"), F.col("agent_called_end_date_time").alias("agent_called_end_date_time"), F.col("calling_team_id").alias("calling_team_id"), F.col("calling_team_name").alias("calling_team_name"), F.col("source_application").alias("source_application"), F.col("updated_at_call_data_history").alias("updated_at_call_data_history"), F.col("e_branch_code").alias("e_branch_code"), F.col("lead_created_date").alias("lead_created_date"), F.col("call_disconnected_by").alias("call_disconnected_by"), F.col("mark_complete_time").alias("mark_complete_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime")), _t, 'INSERT', keys=['lead_id', 'meeting_schedule_id', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_14_" + _k] = _v

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (call_data_history)
    # schema godseye resolved at translation time from context.sourcedbmainschema2
    # schema godseye resolved at translation time from context.sourcedbmainschema2
    # schema godseye resolved at translation time from context.sourcedbmainschema2
    # schema godseye resolved at translation time from context.sourcedbmainschema2
    df_row2 = by_position(read_sql(f"""
SELECT
  a.`lead_id` AS lead_id,
  a.`duration` AS call_duration,
  a.`talktime` AS talk_time,
  a.`before_call_status` AS lead_status,
  a.`before_call_sub_status` AS lead_status_type,
  NULL AS meeting_schedule_date,
  a.`call_id` AS meeting_schedule_id,
  a.`status` AS meeting_schedule_status,
  a.`call_category` AS meeting_type,
  a.`call_hang_up_date_time` AS call_end_datetime,
  a.`call_disposition` AS disposition,
  a.`called_phone_number` AS called_phone_number,
  a.`lead_phone_number` AS mobile_number,
  b.`employee_code` AS employee_code,
  a.`after_call_status` AS agent_feed_back,
  a.`call_date_time` AS agent_called_date_time,
  a.`agent_id` AS calling_agent_id,
  b.`name` AS calling_agent_name,
  a.`call_disposition` AS calling_status,
  a.`call_hang_up_date_time` AS agent_called_end_date_time,
  f.`user_id` AS calling_team_id,
  g.`name` AS calling_team_name,
  'Gods Eye call data' AS source_application,
  a.`updated_at` AS updated_at_call_data_history,
  'NA' AS e_branch_code,
  CAST('1900-01-01 00:00:00' AS TIMESTAMP) AS lead_created_date,
  a.`disconnected_by`,
  a.`mark_complete_time`,
  a.`created_at`,
  a.`updated_at`,
  a.`etl_load_date` AS `replicationdatetime`
FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.`{context.source_table_name}` AS a
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.auth_user AS b
  ON a.`agent_id` = b.`id`
LEFT JOIN (
  SELECT
    *
  FROM (
    SELECT
      e.`id`,
      e.`user_id`,
      e.`team_id`,
      RANK() OVER (PARTITION BY e.`user_id` ORDER BY e.`id` DESC NULLS FIRST) AS idRank
    FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.user_team_mapping AS e
  ) AS n
  WHERE
    idRank = 1
) AS f
  ON b.`id` = f.`user_id`
LEFT JOIN `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.user_teams AS g
  ON g.`id` = f.`team_id`
WHERE
  a.`updated_at` > '{context.last_load_date}'
"""), ['lead_id', 'call_duration', 'talk_time', 'lead_status', 'lead_status_type', 'meeting_schedule_date', 'meeting_schedule_id', 'meeting_schedule_status', 'meeting_type', 'call_end_datetime', 'disposition', 'called_phone_number', 'mobile_number', 'employee_code', 'agent_feed_back', 'agent_called_date_time', 'calling_agent_id', 'calling_agent_name', 'calling_status', 'agent_called_end_date_time', 'calling_team_id', 'calling_team_name', 'source_application', 'updated_at_call_data_history', 'e_branch_code', 'lead_created_date', 'disconnected_by', 'mark_complete_time', 'created_at', 'updated_at', 'replicationdatetime'])
    df_row2 = talend_schema(df_row2, [('lead_id', 'Integer'), ('call_duration', 'String'), ('talk_time', 'String'), ('lead_status', 'String'), ('lead_status_type', 'String'), ('meeting_schedule_date', 'Date'), ('meeting_schedule_id', 'String'), ('meeting_schedule_status', 'String'), ('meeting_type', 'String'), ('call_end_datetime', 'Date'), ('disposition', 'String'), ('called_phone_number', 'String'), ('mobile_number', 'String'), ('employee_code', 'String'), ('agent_feed_back', 'String'), ('agent_called_date_time', 'Date'), ('calling_agent_id', 'Integer'), ('calling_agent_name', 'String'), ('calling_status', 'String'), ('agent_called_end_date_time', 'Date'), ('calling_team_id', 'Integer'), ('calling_team_name', 'String'), ('source_application', 'String'), ('updated_at_call_data_history', 'Date'), ('e_branch_code', 'String'), ('lead_created_date', 'Date'), ('disconnected_by', 'String'), ('mark_complete_time', 'Date'), ('created_at', 'Date'), ('updated_at', 'Date'), ('replicationdatetime', 'Date')])
    # --- tMap tMap_5
    _m = df_row2.alias('row2')
    df_copyOfmain_flow = _m.select(
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row2.lead_id").alias('lead_id'),
    F.col("row2.call_duration").alias('call_duration'),
    F.col("row2.talk_time").alias('talk_time'),
    F.col("row2.lead_status").alias('lead_status'),
    F.col("row2.lead_status_type").alias('lead_status_type'),
    F.col("row2.meeting_schedule_date").alias('meeting_schedule_date'),
    F.col("row2.meeting_schedule_id").alias('meeting_schedule_id'),
    F.col("row2.meeting_schedule_status").alias('meeting_schedule_status'),
    F.col("row2.meeting_type").alias('meeting_type'),
    F.col("row2.call_end_datetime").alias('call_end_datetime'),
    F.col("row2.disposition").alias('disposition'),
    F.col("row2.called_phone_number").alias('called_phone_number'),
    F.col("row2.mobile_number").alias('mobile_number'),
    F.col("row2.employee_code").alias('employee_code'),
    F.col("row2.agent_feed_back").alias('agent_feed_back'),
    F.col("row2.agent_called_date_time").alias('agent_called_date_time'),
    F.col("row2.calling_agent_id").alias('calling_agent_id'),
    F.col("row2.calling_agent_name").alias('calling_agent_name'),
    F.col("row2.calling_status").alias('calling_status'),
    F.col("row2.agent_called_end_date_time").alias('agent_called_end_date_time'),
    F.col("row2.calling_team_id").alias('calling_team_id'),
    F.col("row2.calling_team_name").alias('calling_team_name'),
    F.col("row2.source_application").alias('source_application'),
    F.col("row2.updated_at_call_data_history").alias('updated_at_call_data_history'),
    F.col("row2.e_branch_code").alias('e_branch_code'),
    F.col("row2.lead_created_date").alias('lead_created_date'),
    F.col("row2.disconnected_by").alias('call_disconnected_by'),
    F.col("row2.mark_complete_time").alias('mark_complete_time'),
    F.col("row2.created_at").alias('create_datetime_src'),
    F.col("row2.updated_at").alias('upd_datetime_src'),
    F.col("row2.replicationdatetime").alias('replicationdatetime')
)
    # --- tPostgresqlOutput tDBOutput_7 (agent_activity_master)
    _t = f"nivabupa_{env}_presales_catalog.nivabupa_presales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfmain_flow.select(F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("lead_id").alias("lead_id"), F.col("call_duration").alias("call_duration"), F.col("talk_time").alias("talk_time"), F.col("lead_status").alias("lead_status"), F.col("lead_status_type").alias("lead_status_type"), F.col("meeting_schedule_date").alias("meeting_schedule_date"), F.col("meeting_schedule_id").alias("meeting_schedule_id"), F.col("meeting_schedule_status").alias("meeting_schedule_status"), F.col("meeting_type").alias("meeting_type"), F.col("call_end_datetime").alias("call_end_datetime"), F.col("disposition").alias("disposition"), F.col("called_phone_number").alias("called_phone_number"), F.col("mobile_number").alias("mobile_number"), F.col("employee_code").alias("employee_code"), F.col("agent_feed_back").alias("agent_feed_back"), F.col("agent_called_date_time").alias("agent_called_date_time"), F.col("calling_agent_id").alias("calling_agent_id"), F.col("calling_agent_name").alias("calling_agent_name"), F.col("calling_status").alias("calling_status"), F.col("agent_called_end_date_time").alias("agent_called_end_date_time"), F.col("calling_team_id").alias("calling_team_id"), F.col("calling_team_name").alias("calling_team_name"), F.col("source_application").alias("source_application"), F.col("updated_at_call_data_history").alias("updated_at_call_data_history"), F.col("e_branch_code").alias("e_branch_code"), F.col("lead_created_date").alias("lead_created_date"), F.col("call_disconnected_by").alias("call_disconnected_by"), F.col("mark_complete_time").alias("mark_complete_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime")), _t, 'UPDATE_OR_INSERT', keys=['lead_id', 'meeting_schedule_id', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v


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
