# Databricks notebook source
# Translated from Talend job NIVA_BEACON_AP_SUPPLIERS_STAGING 0.1 (NIVA_BEACON_AP_SUPPLIERS_STAGING/process/NIVA_BEACON_AP_SUPPLIERS_STAGING_0.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'NIVA_BEACON_AP_SUPPLIERS_STAGING'
CONTEXT_TYPES = {'last_load_date': 'String',
 'dbclass': 'String',
 'endtime': 'Date',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'dayscount': 'Integer',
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
 'sourcedbport': 'String',
 'postgre_source_stg_AdditionalParams': 'String',
 'sourcedbusername': 'String',
 'postgretarget_AdditionalParams': 'String',
 'control': 'String',
 'stg_data_load_status': 'String',
 'error_logs': 'String',
 'targettablename': 'String',
 'targetdbmainhistoryschema': 'String',
 'targethistorytablename': 'String'}
CONTEXT_DEFAULTS = {'last_load_date': None,
 'dbclass': None,
 'endtime': None,
 'load_from_date': None,
 'source_system': None,
 'source_table_name': None,
 'sourcedbdatabase': None,
 'sourcedbmainschema': None,
 'table_name': None,
 'target_table_name': None,
 'dayscount': None,
 'dbdatabase': None,
 'dbdriver': None,
 'dbport': None,
 'dbschema': None,
 'dbserver': None,
 'dbservicename': None,
 'dbusername': None,
 'enddateload': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'javaurl': None,
 'saltkey': None,
 'secretkey': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': None,
 'targetdblogschema': 'log_db',
 'targetdbmainschema': None,
 'targetdbport': None,
 'targetdbserver': None,
 'targetdbusername': None,
 'targetjavaurl': None,
 'toemail': None,
 'sourcedbport': None,
 'postgre_source_stg_AdditionalParams': None,
 'sourcedbusername': None,
 'postgretarget_AdditionalParams': None,
 'control': None,
 'stg_data_load_status': None,
 'error_logs': None,
 'targettablename': None,
 'targetdbmainhistoryschema': None,
 'targethistorytablename': None}  # non-secret values from the Talend context file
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
    globalMap['tDBOutput_7_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_INSERTED'] = int('0')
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
    if (not context.incrementalload):  # RunIf tJava_3 -> tJava_5
        sj_tJava_5()
    if context.incrementalload:  # RunIf tJava_3 -> tJava_12
        sj_tJava_12()
    sj_tJava_8()  # SUBJOB_OK tJava_3 -> tJava_8

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4 (message)
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
    sj_tSendMail_1()  # COMPONENT_OK tJava_4 -> tSendMail_1

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    df_row4 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.control
WHERE
  `job_name` = '{jobName}' AND `table_name` = '{context.source_table_name}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_7()  # COMPONENT_OK tJavaRow_1 -> tJava_7

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_5 -> tDBInput_3
    # COMPONENT_OK -> tDBInput_5 is deactivated
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_5 -> tSetGlobalVar_1

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_target)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_6()  # COMPONENT_ERROR tDBConnection_2 -> tJava_6
        raise
    sj_tDBConnection_4()  # COMPONENT_OK tDBConnection_2 -> tDBConnection_4

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6 (message)
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_6 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1 (InsertedRecords)
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('sourcecount', 'int'), ('record_count_inserted', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp'), ('startdate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, None, None, context.starttime,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (stg_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.stg_data_load_status}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("sourcecount").alias("sourcecount"), F.col("record_count_inserted").alias("record_count_inserted"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate"), F.col("startdate").alias("startdate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_2
    sj_tJava_9()  # SUBJOB_OK tJava_8 -> tJava_9

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_9 -> tDBInput_2
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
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
    df_message = _m.select(
    F.col("row3.moment").alias('moment'),
    F.col("row3.job").alias('job_name'),
    F.col("row3.message").alias('message'),
    F.col("row3.root_pid").alias('root_pid')
)
    df_stg_data_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.stg_data_load_status}"
    _res = write_delta(df_stg_data_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tJavaRow tJavaRow_2
    row3 = single_row(df_row3)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_message.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = message = _r.asDict()
        output_row = {}
        column1value = row3['message']
        job_name = row3['job']
        error_time = row3['moment']
        root_pid = row3['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_12 -> tDBInput_4
    # COMPONENT_OK -> tDBInput_6 is deactivated
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_12 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2 (insertedandupdatedrecords)
    globalMap['recordCount'] = (globalMap.get('tDBOutput_8_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_UPDATED'))

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('sourcecount', 'int'), ('record_count_inserted', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.targettablename, 'success', globalMap.get('recordCount'), globalMap.get('recordCount'), globalMap.get('tDBOutput_9_NB_LINE_UPDATED'), context.starttime, TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (stg_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.stg_data_load_status}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("sourcecount").alias("sourcecount"), F.col("record_count_inserted").alias("record_count_inserted"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (stg_tb_fl)
    # @@STUB:S9fc0f7ee3f@@ sql: schema comes from context.targetdbmainschema, which has no value in the context file
    raise NotImplementedError("S9fc0f7ee3f: tPostgresqlInput tDBInput_2, see todo.json")
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '2015-07-23 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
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
    # --- tPostgresqlClose tDBClose_1
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_history)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tOracleInput tDBInput_3
    # @@STUB:N45139cd74b@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N45139cd74b: tOracleInput tDBInput_3, see todo.json")
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row1.VENDOR_ID").alias('VENDOR_ID'),
    F.col("row1.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row1.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row1.VENDOR_NAME").alias('VENDOR_NAME'),
    F.col("row1.VENDOR_NAME_ALT").alias('VENDOR_NAME_ALT'),
    F.col("row1.SEGMENT1").alias('SEGMENT1'),
    F.col("row1.SUMMARY_FLAG").alias('SUMMARY_FLAG'),
    F.col("row1.ENABLED_FLAG").alias('ENABLED_FLAG'),
    F.col("row1.SEGMENT2").alias('SEGMENT2'),
    F.col("row1.SEGMENT3").alias('SEGMENT3'),
    F.col("row1.SEGMENT4").alias('SEGMENT4'),
    F.col("row1.SEGMENT5").alias('SEGMENT5'),
    F.col("row1.LAST_UPDATE_LOGIN").alias('LAST_UPDATE_LOGIN'),
    F.col("row1.CREATION_DATE").alias('CREATION_DATE'),
    F.col("row1.CREATED_BY").alias('CREATED_BY'),
    F.col("row1.EMPLOYEE_ID").alias('EMPLOYEE_ID'),
    F.col("row1.VENDOR_TYPE_LOOKUP_CODE").alias('VENDOR_TYPE_LOOKUP_CODE'),
    F.col("row1.CUSTOMER_NUM").alias('CUSTOMER_NUM'),
    F.col("row1.ONE_TIME_FLAG").alias('ONE_TIME_FLAG'),
    F.col("row1.PARENT_VENDOR_ID").alias('PARENT_VENDOR_ID'),
    F.col("row1.MIN_ORDER_AMOUNT").alias('MIN_ORDER_AMOUNT'),
    F.col("row1.SHIP_TO_LOCATION_ID").alias('SHIP_TO_LOCATION_ID'),
    F.col("row1.BILL_TO_LOCATION_ID").alias('BILL_TO_LOCATION_ID'),
    F.col("row1.SHIP_VIA_LOOKUP_CODE").alias('SHIP_VIA_LOOKUP_CODE'),
    F.col("row1.FREIGHT_TERMS_LOOKUP_CODE").alias('FREIGHT_TERMS_LOOKUP_CODE'),
    F.col("row1.FOB_LOOKUP_CODE").alias('FOB_LOOKUP_CODE'),
    F.col("row1.TERMS_ID").alias('TERMS_ID'),
    F.col("row1.SET_OF_BOOKS_ID").alias('SET_OF_BOOKS_ID'),
    F.col("row1.CREDIT_STATUS_LOOKUP_CODE").alias('CREDIT_STATUS_LOOKUP_CODE'),
    F.col("row1.CREDIT_LIMIT").alias('CREDIT_LIMIT'),
    F.col("row1.ALWAYS_TAKE_DISC_FLAG").alias('ALWAYS_TAKE_DISC_FLAG'),
    F.col("row1.PAY_DATE_BASIS_LOOKUP_CODE").alias('PAY_DATE_BASIS_LOOKUP_CODE'),
    F.col("row1.PAY_GROUP_LOOKUP_CODE").alias('PAY_GROUP_LOOKUP_CODE'),
    F.col("row1.PAYMENT_PRIORITY").alias('PAYMENT_PRIORITY'),
    F.col("row1.INVOICE_CURRENCY_CODE").alias('INVOICE_CURRENCY_CODE'),
    F.col("row1.PAYMENT_CURRENCY_CODE").alias('PAYMENT_CURRENCY_CODE'),
    F.col("row1.INVOICE_AMOUNT_LIMIT").alias('INVOICE_AMOUNT_LIMIT'),
    F.col("row1.EXCHANGE_DATE_LOOKUP_CODE").alias('EXCHANGE_DATE_LOOKUP_CODE'),
    F.col("row1.HOLD_ALL_PAYMENTS_FLAG").alias('HOLD_ALL_PAYMENTS_FLAG'),
    F.col("row1.HOLD_FUTURE_PAYMENTS_FLAG").alias('HOLD_FUTURE_PAYMENTS_FLAG'),
    F.col("row1.HOLD_REASON").alias('HOLD_REASON'),
    F.col("row1.DISTRIBUTION_SET_ID").alias('DISTRIBUTION_SET_ID'),
    F.col("row1.ACCTS_PAY_CODE_COMBINATION_ID").alias('ACCTS_PAY_CODE_COMBINATION_ID'),
    F.col("row1.DISC_LOST_CODE_COMBINATION_ID").alias('DISC_LOST_CODE_COMBINATION_ID'),
    F.col("row1.DISC_TAKEN_CODE_COMBINATION_ID").alias('DISC_TAKEN_CODE_COMBINATION_ID'),
    F.col("row1.EXPENSE_CODE_COMBINATION_ID").alias('EXPENSE_CODE_COMBINATION_ID'),
    F.col("row1.PREPAY_CODE_COMBINATION_ID").alias('PREPAY_CODE_COMBINATION_ID'),
    F.col("row1.NUM_1099").alias('NUM_1099'),
    F.col("row1.TYPE_1099").alias('TYPE_1099'),
    F.col("row1.WITHHOLDING_STATUS_LOOKUP_CODE").alias('WITHHOLDING_STATUS_LOOKUP_CODE'),
    F.col("row1.WITHHOLDING_START_DATE").alias('WITHHOLDING_START_DATE'),
    F.col("row1.ORGANIZATION_TYPE_LOOKUP_CODE").alias('ORGANIZATION_TYPE_LOOKUP_CODE'),
    F.col("row1.VAT_CODE").alias('VAT_CODE'),
    F.col("row1.START_DATE_ACTIVE").alias('START_DATE_ACTIVE'),
    F.col("row1.END_DATE_ACTIVE").alias('END_DATE_ACTIVE'),
    F.col("row1.MINORITY_GROUP_LOOKUP_CODE").alias('MINORITY_GROUP_LOOKUP_CODE'),
    F.col("row1.PAYMENT_METHOD_LOOKUP_CODE").alias('PAYMENT_METHOD_LOOKUP_CODE'),
    F.col("row1.BANK_ACCOUNT_NAME").alias('BANK_ACCOUNT_NAME'),
    F.col("row1.BANK_ACCOUNT_NUM").alias('BANK_ACCOUNT_NUM'),
    F.col("row1.BANK_NUM").alias('BANK_NUM'),
    F.col("row1.BANK_ACCOUNT_TYPE").alias('BANK_ACCOUNT_TYPE'),
    F.col("row1.WOMEN_OWNED_FLAG").alias('WOMEN_OWNED_FLAG'),
    F.col("row1.SMALL_BUSINESS_FLAG").alias('SMALL_BUSINESS_FLAG'),
    F.col("row1.STANDARD_INDUSTRY_CLASS").alias('STANDARD_INDUSTRY_CLASS'),
    F.col("row1.HOLD_FLAG").alias('HOLD_FLAG'),
    F.col("row1.PURCHASING_HOLD_REASON").alias('PURCHASING_HOLD_REASON'),
    F.col("row1.HOLD_BY").alias('HOLD_BY'),
    F.col("row1.HOLD_DATE").alias('HOLD_DATE'),
    F.col("row1.TERMS_DATE_BASIS").alias('TERMS_DATE_BASIS'),
    F.col("row1.PRICE_TOLERANCE").alias('PRICE_TOLERANCE'),
    F.col("row1.INSPECTION_REQUIRED_FLAG").alias('INSPECTION_REQUIRED_FLAG'),
    F.col("row1.RECEIPT_REQUIRED_FLAG").alias('RECEIPT_REQUIRED_FLAG'),
    F.col("row1.QTY_RCV_TOLERANCE").alias('QTY_RCV_TOLERANCE'),
    F.col("row1.QTY_RCV_EXCEPTION_CODE").alias('QTY_RCV_EXCEPTION_CODE'),
    F.col("row1.ENFORCE_SHIP_TO_LOCATION_CODE").alias('ENFORCE_SHIP_TO_LOCATION_CODE'),
    F.col("row1.DAYS_EARLY_RECEIPT_ALLOWED").alias('DAYS_EARLY_RECEIPT_ALLOWED'),
    F.col("row1.DAYS_LATE_RECEIPT_ALLOWED").alias('DAYS_LATE_RECEIPT_ALLOWED'),
    F.col("row1.RECEIPT_DAYS_EXCEPTION_CODE").alias('RECEIPT_DAYS_EXCEPTION_CODE'),
    F.col("row1.RECEIVING_ROUTING_ID").alias('RECEIVING_ROUTING_ID'),
    F.col("row1.ALLOW_SUBSTITUTE_RECEIPTS_FLAG").alias('ALLOW_SUBSTITUTE_RECEIPTS_FLAG'),
    F.col("row1.ALLOW_UNORDERED_RECEIPTS_FLAG").alias('ALLOW_UNORDERED_RECEIPTS_FLAG'),
    F.col("row1.HOLD_UNMATCHED_INVOICES_FLAG").alias('HOLD_UNMATCHED_INVOICES_FLAG'),
    F.col("row1.EXCLUSIVE_PAYMENT_FLAG").alias('EXCLUSIVE_PAYMENT_FLAG'),
    F.col("row1.AP_TAX_ROUNDING_RULE").alias('AP_TAX_ROUNDING_RULE'),
    F.col("row1.AUTO_TAX_CALC_FLAG").alias('AUTO_TAX_CALC_FLAG'),
    F.col("row1.AUTO_TAX_CALC_OVERRIDE").alias('AUTO_TAX_CALC_OVERRIDE'),
    F.col("row1.AMOUNT_INCLUDES_TAX_FLAG").alias('AMOUNT_INCLUDES_TAX_FLAG'),
    F.col("row1.TAX_VERIFICATION_DATE").alias('TAX_VERIFICATION_DATE'),
    F.col("row1.NAME_CONTROL").alias('NAME_CONTROL'),
    F.col("row1.STATE_REPORTABLE_FLAG").alias('STATE_REPORTABLE_FLAG'),
    F.col("row1.FEDERAL_REPORTABLE_FLAG").alias('FEDERAL_REPORTABLE_FLAG'),
    F.col("row1.ATTRIBUTE_CATEGORY").alias('ATTRIBUTE_CATEGORY'),
    F.col("row1.ATTRIBUTE1").alias('ATTRIBUTE1'),
    F.col("row1.ATTRIBUTE2").alias('ATTRIBUTE2'),
    F.col("row1.ATTRIBUTE3").alias('ATTRIBUTE3'),
    F.col("row1.ATTRIBUTE4").alias('ATTRIBUTE4'),
    F.col("row1.ATTRIBUTE5").alias('ATTRIBUTE5'),
    F.col("row1.ATTRIBUTE6").alias('ATTRIBUTE6'),
    F.col("row1.ATTRIBUTE7").alias('ATTRIBUTE7'),
    F.col("row1.ATTRIBUTE8").alias('ATTRIBUTE8'),
    F.col("row1.ATTRIBUTE9").alias('ATTRIBUTE9'),
    F.col("row1.ATTRIBUTE10").alias('ATTRIBUTE10'),
    F.col("row1.ATTRIBUTE11").alias('ATTRIBUTE11'),
    F.col("row1.ATTRIBUTE12").alias('ATTRIBUTE12'),
    F.col("row1.ATTRIBUTE13").alias('ATTRIBUTE13'),
    F.col("row1.ATTRIBUTE14").alias('ATTRIBUTE14'),
    F.col("row1.ATTRIBUTE15").alias('ATTRIBUTE15'),
    F.col("row1.REQUEST_ID").alias('REQUEST_ID'),
    F.col("row1.PROGRAM_APPLICATION_ID").alias('PROGRAM_APPLICATION_ID'),
    F.col("row1.PROGRAM_ID").alias('PROGRAM_ID'),
    F.col("row1.PROGRAM_UPDATE_DATE").alias('PROGRAM_UPDATE_DATE'),
    F.col("row1.OFFSET_VAT_CODE").alias('OFFSET_VAT_CODE'),
    F.col("row1.VAT_REGISTRATION_NUM").alias('VAT_REGISTRATION_NUM'),
    F.col("row1.AUTO_CALCULATE_INTEREST_FLAG").alias('AUTO_CALCULATE_INTEREST_FLAG'),
    F.col("row1.VALIDATION_NUMBER").alias('VALIDATION_NUMBER'),
    F.col("row1.EXCLUDE_FREIGHT_FROM_DISCOUNT").alias('EXCLUDE_FREIGHT_FROM_DISCOUNT'),
    F.col("row1.TAX_REPORTING_NAME").alias('TAX_REPORTING_NAME'),
    F.col("row1.CHECK_DIGITS").alias('CHECK_DIGITS'),
    F.col("row1.BANK_NUMBER").alias('BANK_NUMBER'),
    F.col("row1.ALLOW_AWT_FLAG").alias('ALLOW_AWT_FLAG'),
    F.col("row1.AWT_GROUP_ID").alias('AWT_GROUP_ID'),
    F.col("row1.GLOBAL_ATTRIBUTE1").alias('GLOBAL_ATTRIBUTE1'),
    F.col("row1.GLOBAL_ATTRIBUTE2").alias('GLOBAL_ATTRIBUTE2'),
    F.col("row1.GLOBAL_ATTRIBUTE3").alias('GLOBAL_ATTRIBUTE3'),
    F.col("row1.GLOBAL_ATTRIBUTE4").alias('GLOBAL_ATTRIBUTE4'),
    F.col("row1.GLOBAL_ATTRIBUTE5").alias('GLOBAL_ATTRIBUTE5'),
    F.col("row1.GLOBAL_ATTRIBUTE6").alias('GLOBAL_ATTRIBUTE6'),
    F.col("row1.GLOBAL_ATTRIBUTE7").alias('GLOBAL_ATTRIBUTE7'),
    F.col("row1.GLOBAL_ATTRIBUTE8").alias('GLOBAL_ATTRIBUTE8'),
    F.col("row1.GLOBAL_ATTRIBUTE9").alias('GLOBAL_ATTRIBUTE9'),
    F.col("row1.GLOBAL_ATTRIBUTE10").alias('GLOBAL_ATTRIBUTE10'),
    F.col("row1.GLOBAL_ATTRIBUTE11").alias('GLOBAL_ATTRIBUTE11'),
    F.col("row1.GLOBAL_ATTRIBUTE12").alias('GLOBAL_ATTRIBUTE12'),
    F.col("row1.GLOBAL_ATTRIBUTE13").alias('GLOBAL_ATTRIBUTE13'),
    F.col("row1.GLOBAL_ATTRIBUTE14").alias('GLOBAL_ATTRIBUTE14'),
    F.col("row1.GLOBAL_ATTRIBUTE15").alias('GLOBAL_ATTRIBUTE15'),
    F.col("row1.GLOBAL_ATTRIBUTE16").alias('GLOBAL_ATTRIBUTE16'),
    F.col("row1.GLOBAL_ATTRIBUTE17").alias('GLOBAL_ATTRIBUTE17'),
    F.col("row1.GLOBAL_ATTRIBUTE18").alias('GLOBAL_ATTRIBUTE18'),
    F.col("row1.GLOBAL_ATTRIBUTE19").alias('GLOBAL_ATTRIBUTE19'),
    F.col("row1.GLOBAL_ATTRIBUTE20").alias('GLOBAL_ATTRIBUTE20'),
    F.col("row1.GLOBAL_ATTRIBUTE_CATEGORY").alias('GLOBAL_ATTRIBUTE_CATEGORY'),
    F.col("row1.EDI_TRANSACTION_HANDLING").alias('EDI_TRANSACTION_HANDLING'),
    F.col("row1.EDI_PAYMENT_METHOD").alias('EDI_PAYMENT_METHOD'),
    F.col("row1.EDI_PAYMENT_FORMAT").alias('EDI_PAYMENT_FORMAT'),
    F.col("row1.EDI_REMITTANCE_METHOD").alias('EDI_REMITTANCE_METHOD'),
    F.col("row1.EDI_REMITTANCE_INSTRUCTION").alias('EDI_REMITTANCE_INSTRUCTION'),
    F.col("row1.BANK_CHARGE_BEARER").alias('BANK_CHARGE_BEARER'),
    F.col("row1.BANK_BRANCH_TYPE").alias('BANK_BRANCH_TYPE'),
    F.col("row1.MATCH_OPTION").alias('MATCH_OPTION'),
    F.col("row1.FUTURE_DATED_PAYMENT_CCID").alias('FUTURE_DATED_PAYMENT_CCID'),
    F.col("row1.CREATE_DEBIT_MEMO_FLAG").alias('CREATE_DEBIT_MEMO_FLAG'),
    F.col("row1.OFFSET_TAX_FLAG").alias('OFFSET_TAX_FLAG'),
    F.col("row1.PARTY_ID").alias('PARTY_ID'),
    F.col("row1.PARENT_PARTY_ID").alias('PARENT_PARTY_ID'),
    F.col("row1.TCA_SYNC_NUM_1099").alias('TCA_SYNC_NUM_1099'),
    F.col("row1.TCA_SYNC_VENDOR_NAME").alias('TCA_SYNC_VENDOR_NAME'),
    F.col("row1.TCA_SYNC_VAT_REG_NUM").alias('TCA_SYNC_VAT_REG_NUM'),
    F.col("row1.INDIVIDUAL_1099").alias('INDIVIDUAL_1099'),
    F.col("row1.UNIQUE_TAX_REFERENCE_NUM").alias('UNIQUE_TAX_REFERENCE_NUM'),
    F.col("row1.PARTNERSHIP_UTR").alias('PARTNERSHIP_UTR'),
    F.col("row1.PARTNERSHIP_NAME").alias('PARTNERSHIP_NAME'),
    F.col("row1.CIS_ENABLED_FLAG").alias('CIS_ENABLED_FLAG'),
    F.col("row1.FIRST_NAME").alias('FIRST_NAME'),
    F.col("row1.SECOND_NAME").alias('SECOND_NAME'),
    F.col("row1.LAST_NAME").alias('LAST_NAME'),
    F.col("row1.SALUTATION").alias('SALUTATION'),
    F.col("row1.TRADING_NAME").alias('TRADING_NAME'),
    F.col("row1.WORK_REFERENCE").alias('WORK_REFERENCE'),
    F.col("row1.COMPANY_REGISTRATION_NUMBER").alias('COMPANY_REGISTRATION_NUMBER'),
    F.col("row1.NATIONAL_INSURANCE_NUMBER").alias('NATIONAL_INSURANCE_NUMBER'),
    F.col("row1.VERIFICATION_NUMBER").alias('VERIFICATION_NUMBER'),
    F.col("row1.VERIFICATION_REQUEST_ID").alias('VERIFICATION_REQUEST_ID'),
    F.col("row1.MATCH_STATUS_FLAG").alias('MATCH_STATUS_FLAG'),
    F.col("row1.CIS_VERIFICATION_DATE").alias('CIS_VERIFICATION_DATE'),
    F.col("row1.PAY_AWT_GROUP_ID").alias('PAY_AWT_GROUP_ID'),
    F.col("row1.CIS_PARENT_VENDOR_ID").alias('CIS_PARENT_VENDOR_ID'),
    F.col("row1.BUS_CLASS_LAST_CERTIFIED_DATE").alias('BUS_CLASS_LAST_CERTIFIED_DATE'),
    F.col("row1.BUS_CLASS_LAST_CERTIFIED_BY").alias('BUS_CLASS_LAST_CERTIFIED_BY')
)
    # --- tPostgresqlOutput tDBOutput_7 (output)
    # @@STUB:N230fdfcb61@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("N230fdfcb61: tPostgresqlOutput tDBOutput_7, see todo.json")

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tOracleInput tDBInput_4
    # @@STUB:N5812e53b7d@@ non_delta_source: tOracleInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N5812e53b7d: tOracleInput tDBInput_4, see todo.json")
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row2.VENDOR_ID").alias('VENDOR_ID'),
    F.col("row2.LAST_UPDATE_DATE").alias('LAST_UPDATE_DATE'),
    F.col("row2.LAST_UPDATED_BY").alias('LAST_UPDATED_BY'),
    F.col("row2.VENDOR_NAME").alias('VENDOR_NAME'),
    F.col("row2.VENDOR_NAME_ALT").alias('VENDOR_NAME_ALT'),
    F.col("row2.SEGMENT1").alias('SEGMENT1'),
    F.col("row2.SUMMARY_FLAG").alias('SUMMARY_FLAG'),
    F.col("row2.ENABLED_FLAG").alias('ENABLED_FLAG'),
    F.col("row2.SEGMENT2").alias('SEGMENT2'),
    F.col("row2.SEGMENT3").alias('SEGMENT3'),
    F.col("row2.SEGMENT4").alias('SEGMENT4'),
    F.col("row2.SEGMENT5").alias('SEGMENT5'),
    F.col("row2.LAST_UPDATE_LOGIN").alias('LAST_UPDATE_LOGIN'),
    F.col("row2.CREATION_DATE").alias('CREATION_DATE'),
    F.col("row2.CREATED_BY").alias('CREATED_BY'),
    F.col("row2.EMPLOYEE_ID").alias('EMPLOYEE_ID'),
    F.col("row2.VENDOR_TYPE_LOOKUP_CODE").alias('VENDOR_TYPE_LOOKUP_CODE'),
    F.col("row2.CUSTOMER_NUM").alias('CUSTOMER_NUM'),
    F.col("row2.ONE_TIME_FLAG").alias('ONE_TIME_FLAG'),
    F.col("row2.PARENT_VENDOR_ID").alias('PARENT_VENDOR_ID'),
    F.col("row2.MIN_ORDER_AMOUNT").alias('MIN_ORDER_AMOUNT'),
    F.col("row2.SHIP_TO_LOCATION_ID").alias('SHIP_TO_LOCATION_ID'),
    F.col("row2.BILL_TO_LOCATION_ID").alias('BILL_TO_LOCATION_ID'),
    F.col("row2.SHIP_VIA_LOOKUP_CODE").alias('SHIP_VIA_LOOKUP_CODE'),
    F.col("row2.FREIGHT_TERMS_LOOKUP_CODE").alias('FREIGHT_TERMS_LOOKUP_CODE'),
    F.col("row2.FOB_LOOKUP_CODE").alias('FOB_LOOKUP_CODE'),
    F.col("row2.TERMS_ID").alias('TERMS_ID'),
    F.col("row2.SET_OF_BOOKS_ID").alias('SET_OF_BOOKS_ID'),
    F.col("row2.CREDIT_STATUS_LOOKUP_CODE").alias('CREDIT_STATUS_LOOKUP_CODE'),
    F.col("row2.CREDIT_LIMIT").alias('CREDIT_LIMIT'),
    F.col("row2.ALWAYS_TAKE_DISC_FLAG").alias('ALWAYS_TAKE_DISC_FLAG'),
    F.col("row2.PAY_DATE_BASIS_LOOKUP_CODE").alias('PAY_DATE_BASIS_LOOKUP_CODE'),
    F.col("row2.PAY_GROUP_LOOKUP_CODE").alias('PAY_GROUP_LOOKUP_CODE'),
    F.col("row2.PAYMENT_PRIORITY").alias('PAYMENT_PRIORITY'),
    F.col("row2.INVOICE_CURRENCY_CODE").alias('INVOICE_CURRENCY_CODE'),
    F.col("row2.PAYMENT_CURRENCY_CODE").alias('PAYMENT_CURRENCY_CODE'),
    F.col("row2.INVOICE_AMOUNT_LIMIT").alias('INVOICE_AMOUNT_LIMIT'),
    F.col("row2.EXCHANGE_DATE_LOOKUP_CODE").alias('EXCHANGE_DATE_LOOKUP_CODE'),
    F.col("row2.HOLD_ALL_PAYMENTS_FLAG").alias('HOLD_ALL_PAYMENTS_FLAG'),
    F.col("row2.HOLD_FUTURE_PAYMENTS_FLAG").alias('HOLD_FUTURE_PAYMENTS_FLAG'),
    F.col("row2.HOLD_REASON").alias('HOLD_REASON'),
    F.col("row2.DISTRIBUTION_SET_ID").alias('DISTRIBUTION_SET_ID'),
    F.col("row2.ACCTS_PAY_CODE_COMBINATION_ID").alias('ACCTS_PAY_CODE_COMBINATION_ID'),
    F.col("row2.DISC_LOST_CODE_COMBINATION_ID").alias('DISC_LOST_CODE_COMBINATION_ID'),
    F.col("row2.DISC_TAKEN_CODE_COMBINATION_ID").alias('DISC_TAKEN_CODE_COMBINATION_ID'),
    F.col("row2.EXPENSE_CODE_COMBINATION_ID").alias('EXPENSE_CODE_COMBINATION_ID'),
    F.col("row2.PREPAY_CODE_COMBINATION_ID").alias('PREPAY_CODE_COMBINATION_ID'),
    F.col("row2.NUM_1099").alias('NUM_1099'),
    F.col("row2.TYPE_1099").alias('TYPE_1099'),
    F.col("row2.WITHHOLDING_STATUS_LOOKUP_CODE").alias('WITHHOLDING_STATUS_LOOKUP_CODE'),
    F.col("row2.WITHHOLDING_START_DATE").alias('WITHHOLDING_START_DATE'),
    F.col("row2.ORGANIZATION_TYPE_LOOKUP_CODE").alias('ORGANIZATION_TYPE_LOOKUP_CODE'),
    F.col("row2.VAT_CODE").alias('VAT_CODE'),
    F.col("row2.START_DATE_ACTIVE").alias('START_DATE_ACTIVE'),
    F.col("row2.END_DATE_ACTIVE").alias('END_DATE_ACTIVE'),
    F.col("row2.MINORITY_GROUP_LOOKUP_CODE").alias('MINORITY_GROUP_LOOKUP_CODE'),
    F.col("row2.PAYMENT_METHOD_LOOKUP_CODE").alias('PAYMENT_METHOD_LOOKUP_CODE'),
    F.col("row2.BANK_ACCOUNT_NAME").alias('BANK_ACCOUNT_NAME'),
    F.col("row2.BANK_ACCOUNT_NUM").alias('BANK_ACCOUNT_NUM'),
    F.col("row2.BANK_NUM").alias('BANK_NUM'),
    F.col("row2.BANK_ACCOUNT_TYPE").alias('BANK_ACCOUNT_TYPE'),
    F.col("row2.WOMEN_OWNED_FLAG").alias('WOMEN_OWNED_FLAG'),
    F.col("row2.SMALL_BUSINESS_FLAG").alias('SMALL_BUSINESS_FLAG'),
    F.col("row2.STANDARD_INDUSTRY_CLASS").alias('STANDARD_INDUSTRY_CLASS'),
    F.col("row2.HOLD_FLAG").alias('HOLD_FLAG'),
    F.col("row2.PURCHASING_HOLD_REASON").alias('PURCHASING_HOLD_REASON'),
    F.col("row2.HOLD_BY").alias('HOLD_BY'),
    F.col("row2.HOLD_DATE").alias('HOLD_DATE'),
    F.col("row2.TERMS_DATE_BASIS").alias('TERMS_DATE_BASIS'),
    F.col("row2.PRICE_TOLERANCE").alias('PRICE_TOLERANCE'),
    F.col("row2.INSPECTION_REQUIRED_FLAG").alias('INSPECTION_REQUIRED_FLAG'),
    F.col("row2.RECEIPT_REQUIRED_FLAG").alias('RECEIPT_REQUIRED_FLAG'),
    F.col("row2.QTY_RCV_TOLERANCE").alias('QTY_RCV_TOLERANCE'),
    F.col("row2.QTY_RCV_EXCEPTION_CODE").alias('QTY_RCV_EXCEPTION_CODE'),
    F.col("row2.ENFORCE_SHIP_TO_LOCATION_CODE").alias('ENFORCE_SHIP_TO_LOCATION_CODE'),
    F.col("row2.DAYS_EARLY_RECEIPT_ALLOWED").alias('DAYS_EARLY_RECEIPT_ALLOWED'),
    F.col("row2.DAYS_LATE_RECEIPT_ALLOWED").alias('DAYS_LATE_RECEIPT_ALLOWED'),
    F.col("row2.RECEIPT_DAYS_EXCEPTION_CODE").alias('RECEIPT_DAYS_EXCEPTION_CODE'),
    F.col("row2.RECEIVING_ROUTING_ID").alias('RECEIVING_ROUTING_ID'),
    F.col("row2.ALLOW_SUBSTITUTE_RECEIPTS_FLAG").alias('ALLOW_SUBSTITUTE_RECEIPTS_FLAG'),
    F.col("row2.ALLOW_UNORDERED_RECEIPTS_FLAG").alias('ALLOW_UNORDERED_RECEIPTS_FLAG'),
    F.col("row2.HOLD_UNMATCHED_INVOICES_FLAG").alias('HOLD_UNMATCHED_INVOICES_FLAG'),
    F.col("row2.EXCLUSIVE_PAYMENT_FLAG").alias('EXCLUSIVE_PAYMENT_FLAG'),
    F.col("row2.AP_TAX_ROUNDING_RULE").alias('AP_TAX_ROUNDING_RULE'),
    F.col("row2.AUTO_TAX_CALC_FLAG").alias('AUTO_TAX_CALC_FLAG'),
    F.col("row2.AUTO_TAX_CALC_OVERRIDE").alias('AUTO_TAX_CALC_OVERRIDE'),
    F.col("row2.AMOUNT_INCLUDES_TAX_FLAG").alias('AMOUNT_INCLUDES_TAX_FLAG'),
    F.col("row2.TAX_VERIFICATION_DATE").alias('TAX_VERIFICATION_DATE'),
    F.col("row2.NAME_CONTROL").alias('NAME_CONTROL'),
    F.col("row2.STATE_REPORTABLE_FLAG").alias('STATE_REPORTABLE_FLAG'),
    F.col("row2.FEDERAL_REPORTABLE_FLAG").alias('FEDERAL_REPORTABLE_FLAG'),
    F.col("row2.ATTRIBUTE_CATEGORY").alias('ATTRIBUTE_CATEGORY'),
    F.col("row2.ATTRIBUTE1").alias('ATTRIBUTE1'),
    F.col("row2.ATTRIBUTE2").alias('ATTRIBUTE2'),
    F.col("row2.ATTRIBUTE3").alias('ATTRIBUTE3'),
    F.col("row2.ATTRIBUTE4").alias('ATTRIBUTE4'),
    F.col("row2.ATTRIBUTE5").alias('ATTRIBUTE5'),
    F.col("row2.ATTRIBUTE6").alias('ATTRIBUTE6'),
    F.col("row2.ATTRIBUTE7").alias('ATTRIBUTE7'),
    F.col("row2.ATTRIBUTE8").alias('ATTRIBUTE8'),
    F.col("row2.ATTRIBUTE9").alias('ATTRIBUTE9'),
    F.col("row2.ATTRIBUTE10").alias('ATTRIBUTE10'),
    F.col("row2.ATTRIBUTE11").alias('ATTRIBUTE11'),
    F.col("row2.ATTRIBUTE12").alias('ATTRIBUTE12'),
    F.col("row2.ATTRIBUTE13").alias('ATTRIBUTE13'),
    F.col("row2.ATTRIBUTE14").alias('ATTRIBUTE14'),
    F.col("row2.ATTRIBUTE15").alias('ATTRIBUTE15'),
    F.col("row2.REQUEST_ID").alias('REQUEST_ID'),
    F.col("row2.PROGRAM_APPLICATION_ID").alias('PROGRAM_APPLICATION_ID'),
    F.col("row2.PROGRAM_ID").alias('PROGRAM_ID'),
    F.col("row2.PROGRAM_UPDATE_DATE").alias('PROGRAM_UPDATE_DATE'),
    F.col("row2.OFFSET_VAT_CODE").alias('OFFSET_VAT_CODE'),
    F.col("row2.VAT_REGISTRATION_NUM").alias('VAT_REGISTRATION_NUM'),
    F.col("row2.AUTO_CALCULATE_INTEREST_FLAG").alias('AUTO_CALCULATE_INTEREST_FLAG'),
    F.col("row2.VALIDATION_NUMBER").alias('VALIDATION_NUMBER'),
    F.col("row2.EXCLUDE_FREIGHT_FROM_DISCOUNT").alias('EXCLUDE_FREIGHT_FROM_DISCOUNT'),
    F.col("row2.TAX_REPORTING_NAME").alias('TAX_REPORTING_NAME'),
    F.col("row2.CHECK_DIGITS").alias('CHECK_DIGITS'),
    F.col("row2.BANK_NUMBER").alias('BANK_NUMBER'),
    F.col("row2.ALLOW_AWT_FLAG").alias('ALLOW_AWT_FLAG'),
    F.col("row2.AWT_GROUP_ID").alias('AWT_GROUP_ID'),
    F.col("row2.GLOBAL_ATTRIBUTE1").alias('GLOBAL_ATTRIBUTE1'),
    F.col("row2.GLOBAL_ATTRIBUTE2").alias('GLOBAL_ATTRIBUTE2'),
    F.col("row2.GLOBAL_ATTRIBUTE3").alias('GLOBAL_ATTRIBUTE3'),
    F.col("row2.GLOBAL_ATTRIBUTE4").alias('GLOBAL_ATTRIBUTE4'),
    F.col("row2.GLOBAL_ATTRIBUTE5").alias('GLOBAL_ATTRIBUTE5'),
    F.col("row2.GLOBAL_ATTRIBUTE6").alias('GLOBAL_ATTRIBUTE6'),
    F.col("row2.GLOBAL_ATTRIBUTE7").alias('GLOBAL_ATTRIBUTE7'),
    F.col("row2.GLOBAL_ATTRIBUTE8").alias('GLOBAL_ATTRIBUTE8'),
    F.col("row2.GLOBAL_ATTRIBUTE9").alias('GLOBAL_ATTRIBUTE9'),
    F.col("row2.GLOBAL_ATTRIBUTE10").alias('GLOBAL_ATTRIBUTE10'),
    F.col("row2.GLOBAL_ATTRIBUTE11").alias('GLOBAL_ATTRIBUTE11'),
    F.col("row2.GLOBAL_ATTRIBUTE12").alias('GLOBAL_ATTRIBUTE12'),
    F.col("row2.GLOBAL_ATTRIBUTE13").alias('GLOBAL_ATTRIBUTE13'),
    F.col("row2.GLOBAL_ATTRIBUTE14").alias('GLOBAL_ATTRIBUTE14'),
    F.col("row2.GLOBAL_ATTRIBUTE15").alias('GLOBAL_ATTRIBUTE15'),
    F.col("row2.GLOBAL_ATTRIBUTE16").alias('GLOBAL_ATTRIBUTE16'),
    F.col("row2.GLOBAL_ATTRIBUTE17").alias('GLOBAL_ATTRIBUTE17'),
    F.col("row2.GLOBAL_ATTRIBUTE18").alias('GLOBAL_ATTRIBUTE18'),
    F.col("row2.GLOBAL_ATTRIBUTE19").alias('GLOBAL_ATTRIBUTE19'),
    F.col("row2.GLOBAL_ATTRIBUTE20").alias('GLOBAL_ATTRIBUTE20'),
    F.col("row2.GLOBAL_ATTRIBUTE_CATEGORY").alias('GLOBAL_ATTRIBUTE_CATEGORY'),
    F.col("row2.EDI_TRANSACTION_HANDLING").alias('EDI_TRANSACTION_HANDLING'),
    F.col("row2.EDI_PAYMENT_METHOD").alias('EDI_PAYMENT_METHOD'),
    F.col("row2.EDI_PAYMENT_FORMAT").alias('EDI_PAYMENT_FORMAT'),
    F.col("row2.EDI_REMITTANCE_METHOD").alias('EDI_REMITTANCE_METHOD'),
    F.col("row2.EDI_REMITTANCE_INSTRUCTION").alias('EDI_REMITTANCE_INSTRUCTION'),
    F.col("row2.BANK_CHARGE_BEARER").alias('BANK_CHARGE_BEARER'),
    F.col("row2.BANK_BRANCH_TYPE").alias('BANK_BRANCH_TYPE'),
    F.col("row2.MATCH_OPTION").alias('MATCH_OPTION'),
    F.col("row2.FUTURE_DATED_PAYMENT_CCID").alias('FUTURE_DATED_PAYMENT_CCID'),
    F.col("row2.CREATE_DEBIT_MEMO_FLAG").alias('CREATE_DEBIT_MEMO_FLAG'),
    F.col("row2.OFFSET_TAX_FLAG").alias('OFFSET_TAX_FLAG'),
    F.col("row2.PARTY_ID").alias('PARTY_ID'),
    F.col("row2.PARENT_PARTY_ID").alias('PARENT_PARTY_ID'),
    F.col("row2.TCA_SYNC_NUM_1099").alias('TCA_SYNC_NUM_1099'),
    F.col("row2.TCA_SYNC_VENDOR_NAME").alias('TCA_SYNC_VENDOR_NAME'),
    F.col("row2.TCA_SYNC_VAT_REG_NUM").alias('TCA_SYNC_VAT_REG_NUM'),
    F.col("row2.INDIVIDUAL_1099").alias('INDIVIDUAL_1099'),
    F.col("row2.UNIQUE_TAX_REFERENCE_NUM").alias('UNIQUE_TAX_REFERENCE_NUM'),
    F.col("row2.PARTNERSHIP_UTR").alias('PARTNERSHIP_UTR'),
    F.col("row2.PARTNERSHIP_NAME").alias('PARTNERSHIP_NAME'),
    F.col("row2.CIS_ENABLED_FLAG").alias('CIS_ENABLED_FLAG'),
    F.col("row2.FIRST_NAME").alias('FIRST_NAME'),
    F.col("row2.SECOND_NAME").alias('SECOND_NAME'),
    F.col("row2.LAST_NAME").alias('LAST_NAME'),
    F.col("row2.SALUTATION").alias('SALUTATION'),
    F.col("row2.TRADING_NAME").alias('TRADING_NAME'),
    F.col("row2.WORK_REFERENCE").alias('WORK_REFERENCE'),
    F.col("row2.COMPANY_REGISTRATION_NUMBER").alias('COMPANY_REGISTRATION_NUMBER'),
    F.col("row2.NATIONAL_INSURANCE_NUMBER").alias('NATIONAL_INSURANCE_NUMBER'),
    F.col("row2.VERIFICATION_NUMBER").alias('VERIFICATION_NUMBER'),
    F.col("row2.VERIFICATION_REQUEST_ID").alias('VERIFICATION_REQUEST_ID'),
    F.col("row2.MATCH_STATUS_FLAG").alias('MATCH_STATUS_FLAG'),
    F.col("row2.CIS_VERIFICATION_DATE").alias('CIS_VERIFICATION_DATE'),
    F.col("row2.PAY_AWT_GROUP_ID").alias('PAY_AWT_GROUP_ID'),
    F.col("row2.CIS_PARENT_VENDOR_ID").alias('CIS_PARENT_VENDOR_ID'),
    F.col("row2.BUS_CLASS_LAST_CERTIFIED_DATE").alias('BUS_CLASS_LAST_CERTIFIED_DATE'),
    F.col("row2.BUS_CLASS_LAST_CERTIFIED_BY").alias('BUS_CLASS_LAST_CERTIFIED_BY')
)
    # --- tPostgresqlOutput tDBOutput_8 (output)
    # @@STUB:Nb5ec77ee88@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("Nb5ec77ee88: tPostgresqlOutput tDBOutput_8, see todo.json")

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tOracleConnection tDBConnection_1
        # @@STUB:Nd17fd7defe@@ non_delta_source: tOracleConnection is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("Nd17fd7defe: tOracleConnection tDBConnection_1, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_1 -> tJava_4
        raise
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tOracleInput tDBInput_5
    # tOracleInput tDBInput_5 is deactivated in Talend
    # --- tPostgresqlOutput tDBOutput_9 (output)
    # tPostgresqlOutput tDBOutput_9 is deactivated in Talend
    # --- tMap tMap_4
    # tMap tMap_4 is deactivated in Talend
    pass

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tOracleInput tDBInput_6
    # tOracleInput tDBInput_6 is deactivated in Talend
    # --- tPostgresqlOutput tDBOutput_10 (output)
    # tPostgresqlOutput tDBOutput_10 is deactivated in Talend
    # --- tMap tMap_5
    # tMap tMap_5 is deactivated in Talend
    pass

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- tPostgresqlConnection tDBConnection_4 (postgre_target2)
        # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_13()  # COMPONENT_ERROR tDBConnection_4 -> tJava_13
        raise
    sj_tDBConnection_3()  # COMPONENT_OK tDBConnection_4 -> tDBConnection_3

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13 (message)
    globalMap['message_src'] = jconcat('Target DB connectivity failed for history_table : ', context.targetdbserver)
    sj_tSendMail_4()  # COMPONENT_OK tJava_13 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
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
