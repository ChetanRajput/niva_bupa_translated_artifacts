# Databricks notebook source
# Translated from Talend job NIVA_CRM_MBH_EMPLOYEEBASE 0.1 (NIVA_CRM_MBH_EMPLOYEEBASE/process/NIVA_CRM_MBH_EMPLOYEEBASE_0.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'NIVA_CRM_MBH_EMPLOYEEBASE'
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
 'targethistorytablename': 'String',
 'CRM_Login': 'String',
 'CRM_Server': 'String',
 'CRM_Port': 'String',
 'CRM_Database': 'String',
 'CRM_Schema': 'String',
 'CRM_AdditionalParams': 'String'}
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
 'targethistorytablename': None,
 'CRM_Login': '@@REDACTED@@',
 'CRM_Server': '172.23.119.39',
 'CRM_Port': '1433',
 'CRM_Database': 'PULSE_MSCRM',
 'CRM_Schema': None,
 'CRM_AdditionalParams': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.CRM_Password = get_secret(dbutils, 'CRM_Password', env)  # enable if a non-Delta source needs it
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
    sj_tDBInput_5()  # COMPONENT_OK tJava_5 -> tDBInput_5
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
    sj_tDBInput_6()  # COMPONENT_OK tJava_12 -> tDBInput_6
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
    # @@STUB:S3ddec35752@@ sql: schema comes from context.targetdbmainschema, which has no value in the context file
    raise NotImplementedError("S3ddec35752: tPostgresqlInput tDBInput_2, see todo.json")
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
    # --- tMSSqlInput tDBInput_3
    # @@STUB:N0ccd924325@@ non_delta_source: tMSSqlInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N0ccd924325: tMSSqlInput tDBInput_3, see todo.json")
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row1.mbh_employeeId").alias('mbh_employeeId'),
    F.col("row1.CreatedOn").alias('CreatedOn'),
    F.col("row1.CreatedBy").alias('CreatedBy'),
    F.col("row1.ModifiedOn").alias('ModifiedOn'),
    F.col("row1.ModifiedBy").alias('ModifiedBy'),
    F.col("row1.CreatedOnBehalfBy").alias('CreatedOnBehalfBy'),
    F.col("row1.ModifiedOnBehalfBy").alias('ModifiedOnBehalfBy'),
    F.col("row1.OrganizationId").alias('OrganizationId'),
    F.col("row1.statecode").alias('statecode'),
    F.col("row1.statuscode").alias('statuscode'),
    F.col("row1.VersionNumber").alias('VersionNumber'),
    F.col("row1.ImportSequenceNumber").alias('ImportSequenceNumber'),
    F.col("row1.OverriddenCreatedOn").alias('OverriddenCreatedOn'),
    F.col("row1.TimeZoneRuleVersionNumber").alias('TimeZoneRuleVersionNumber'),
    F.col("row1.UTCConversionTimeZoneCode").alias('UTCConversionTimeZoneCode'),
    F.col("row1.mbh_name").alias('mbh_name'),
    F.col("row1.mbh_Email").alias('mbh_Email'),
    F.col("row1.mbh_EmployeeCode").alias('mbh_EmployeeCode'),
    F.col("row1.mbh_MobileNumber").alias('mbh_MobileNumber'),
    F.col("row1.mbh_ReportingManagerCode").alias('mbh_ReportingManagerCode'),
    F.col("row1.mbh_address1").alias('mbh_address1'),
    F.col("row1.mbh_address2").alias('mbh_address2'),
    F.col("row1.mbh_address3").alias('mbh_address3'),
    F.col("row1.mbh_birthdate").alias('mbh_birthdate'),
    F.col("row1.mbh_channel").alias('mbh_channel'),
    F.col("row1.mbh_city").alias('mbh_city'),
    F.col("row1.mbh_department").alias('mbh_department'),
    F.col("row1.mbh_Employee").alias('mbh_Employee'),
    F.col("row1.mbh_employeestatus").alias('mbh_employeestatus'),
    F.col("row1.mbh_enddate").alias('mbh_enddate'),
    F.col("row1.mbh_firstname").alias('mbh_firstname'),
    F.col("row1.mbh_gender").alias('mbh_gender'),
    F.col("row1.mbh_jobtitle").alias('mbh_jobtitle'),
    F.col("row1.mbh_lastname").alias('mbh_lastname'),
    F.col("row1.mbh_pincode").alias('mbh_pincode'),
    F.col("row1.mbh_startdate").alias('mbh_startdate'),
    F.col("row1.mbh_state").alias('mbh_state'),
    F.col("row1.mbh_workphone").alias('mbh_workphone'),
    F.col("row1.mbh_reportto").alias('mbh_reportto'),
    F.col("row1.mbh_branch").alias('mbh_branch'),
    F.col("row1.mbh_reportstouserid").alias('mbh_reportstouserid'),
    F.col("row1.mbh_rnemployeeuserid").alias('mbh_rnemployeeuserid'),
    F.col("row1.mbh_BranchTxt").alias('mbh_BranchTxt'),
    F.col("row1.mbh_comments").alias('mbh_comments'),
    F.col("row1.mbh_country").alias('mbh_country'),
    F.col("row1.mbh_EmployeeIdNumeric").alias('mbh_EmployeeIdNumeric'),
    F.col("row1.mbh_employeenamesoundex").alias('mbh_employeenamesoundex'),
    F.col("row1.mbh_homefax").alias('mbh_homefax'),
    F.col("row1.mbh_homephone").alias('mbh_homephone'),
    F.col("row1.mbh_ibjobtitle").alias('mbh_ibjobtitle'),
    F.col("row1.mbh_ibmarketsilo").alias('mbh_ibmarketsilo'),
    F.col("row1.mbh_lineofbusinessid").alias('mbh_lineofbusinessid'),
    F.col("row1.mbh_mbisbranchmanager").alias('mbh_mbisbranchmanager'),
    F.col("row1.mbh_mobilenumbertext").alias('mbh_mobilenumbertext'),
    F.col("row1.mbh_pager").alias('mbh_pager'),
    F.col("row1.mbh_roleid").alias('mbh_roleid'),
    F.col("row1.mbh_workfax").alias('mbh_workfax'),
    F.col("row1.mbh_regionalmanagerid").alias('mbh_regionalmanagerid'),
    F.col("row1.mbh_domainid").alias('mbh_domainid'),
    F.col("row1.mbh_EmployeeIdHexaDecimal").alias('mbh_EmployeeIdHexaDecimal'),
    F.col("row1.mbh_employeestatus1").alias('mbh_employeestatus1'),
    F.col("row1.mbh_escalationnotification").alias('mbh_escalationnotification'),
    F.col("row1.mbh_newpartnernotification").alias('mbh_newpartnernotification'),
    F.col("row1.mbh_rn_create_date").alias('mbh_rn_create_date'),
    F.col("row1.mbh_rn_edit_date").alias('mbh_rn_edit_date'),
    F.col("row1.mbh_Agencyvertical").alias('mbh_Agencyvertical'),
    F.col("row1.mbh_LogicalUnit").alias('mbh_LogicalUnit'),
    F.col("row1.mbh_subchannel").alias('mbh_subchannel'),
    F.col("row1.mbh_BranchType").alias('mbh_BranchType'),
    F.col("row1.mbh_Issubchannelupdated").alias('mbh_Issubchannelupdated')
)
    # --- tPostgresqlOutput tDBOutput_7 (output)
    # @@STUB:N907e178b1f@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("N907e178b1f: tPostgresqlOutput tDBOutput_7, see todo.json")

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tMSSqlInput tDBInput_4
    # @@STUB:Nb2e9b8afdf@@ non_delta_source: tMSSqlInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nb2e9b8afdf: tMSSqlInput tDBInput_4, see todo.json")
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row2.mbh_employeeId").alias('mbh_employeeId'),
    F.col("row2.CreatedOn").alias('CreatedOn'),
    F.col("row2.CreatedBy").alias('CreatedBy'),
    F.col("row2.ModifiedOn").alias('ModifiedOn'),
    F.col("row2.ModifiedBy").alias('ModifiedBy'),
    F.col("row2.CreatedOnBehalfBy").alias('CreatedOnBehalfBy'),
    F.col("row2.ModifiedOnBehalfBy").alias('ModifiedOnBehalfBy'),
    F.col("row2.OrganizationId").alias('OrganizationId'),
    F.col("row2.statecode").alias('statecode'),
    F.col("row2.statuscode").alias('statuscode'),
    F.col("row2.VersionNumber").alias('VersionNumber'),
    F.col("row2.ImportSequenceNumber").alias('ImportSequenceNumber'),
    F.col("row2.OverriddenCreatedOn").alias('OverriddenCreatedOn'),
    F.col("row2.TimeZoneRuleVersionNumber").alias('TimeZoneRuleVersionNumber'),
    F.col("row2.UTCConversionTimeZoneCode").alias('UTCConversionTimeZoneCode'),
    F.col("row2.mbh_name").alias('mbh_name'),
    F.col("row2.mbh_Email").alias('mbh_Email'),
    F.col("row2.mbh_EmployeeCode").alias('mbh_EmployeeCode'),
    F.col("row2.mbh_MobileNumber").alias('mbh_MobileNumber'),
    F.col("row2.mbh_ReportingManagerCode").alias('mbh_ReportingManagerCode'),
    F.col("row2.mbh_address1").alias('mbh_address1'),
    F.col("row2.mbh_address2").alias('mbh_address2'),
    F.col("row2.mbh_address3").alias('mbh_address3'),
    F.col("row2.mbh_birthdate").alias('mbh_birthdate'),
    F.col("row2.mbh_channel").alias('mbh_channel'),
    F.col("row2.mbh_city").alias('mbh_city'),
    F.col("row2.mbh_department").alias('mbh_department'),
    F.col("row2.mbh_Employee").alias('mbh_Employee'),
    F.col("row2.mbh_employeestatus").alias('mbh_employeestatus'),
    F.col("row2.mbh_enddate").alias('mbh_enddate'),
    F.col("row2.mbh_firstname").alias('mbh_firstname'),
    F.col("row2.mbh_gender").alias('mbh_gender'),
    F.col("row2.mbh_jobtitle").alias('mbh_jobtitle'),
    F.col("row2.mbh_lastname").alias('mbh_lastname'),
    F.col("row2.mbh_pincode").alias('mbh_pincode'),
    F.col("row2.mbh_startdate").alias('mbh_startdate'),
    F.col("row2.mbh_state").alias('mbh_state'),
    F.col("row2.mbh_workphone").alias('mbh_workphone'),
    F.col("row2.mbh_reportto").alias('mbh_reportto'),
    F.col("row2.mbh_branch").alias('mbh_branch'),
    F.col("row2.mbh_reportstouserid").alias('mbh_reportstouserid'),
    F.col("row2.mbh_rnemployeeuserid").alias('mbh_rnemployeeuserid'),
    F.col("row2.mbh_BranchTxt").alias('mbh_BranchTxt'),
    F.col("row2.mbh_comments").alias('mbh_comments'),
    F.col("row2.mbh_country").alias('mbh_country'),
    F.col("row2.mbh_EmployeeIdNumeric").alias('mbh_EmployeeIdNumeric'),
    F.col("row2.mbh_employeenamesoundex").alias('mbh_employeenamesoundex'),
    F.col("row2.mbh_homefax").alias('mbh_homefax'),
    F.col("row2.mbh_homephone").alias('mbh_homephone'),
    F.col("row2.mbh_ibjobtitle").alias('mbh_ibjobtitle'),
    F.col("row2.mbh_ibmarketsilo").alias('mbh_ibmarketsilo'),
    F.col("row2.mbh_lineofbusinessid").alias('mbh_lineofbusinessid'),
    F.col("row2.mbh_mbisbranchmanager").alias('mbh_mbisbranchmanager'),
    F.col("row2.mbh_mobilenumbertext").alias('mbh_mobilenumbertext'),
    F.col("row2.mbh_pager").alias('mbh_pager'),
    F.col("row2.mbh_roleid").alias('mbh_roleid'),
    F.col("row2.mbh_workfax").alias('mbh_workfax'),
    F.col("row2.mbh_regionalmanagerid").alias('mbh_regionalmanagerid'),
    F.col("row2.mbh_domainid").alias('mbh_domainid'),
    F.col("row2.mbh_EmployeeIdHexaDecimal").alias('mbh_EmployeeIdHexaDecimal'),
    F.col("row2.mbh_employeestatus1").alias('mbh_employeestatus1'),
    F.col("row2.mbh_escalationnotification").alias('mbh_escalationnotification'),
    F.col("row2.mbh_newpartnernotification").alias('mbh_newpartnernotification'),
    F.col("row2.mbh_rn_create_date").alias('mbh_rn_create_date'),
    F.col("row2.mbh_rn_edit_date").alias('mbh_rn_edit_date'),
    F.col("row2.mbh_Agencyvertical").alias('mbh_Agencyvertical'),
    F.col("row2.mbh_LogicalUnit").alias('mbh_LogicalUnit'),
    F.col("row2.mbh_subchannel").alias('mbh_subchannel'),
    F.col("row2.mbh_BranchType").alias('mbh_BranchType'),
    F.col("row2.mbh_Issubchannelupdated").alias('mbh_Issubchannelupdated')
)
    # --- tPostgresqlOutput tDBOutput_8 (output)
    # @@STUB:N9492f2e0b5@@ target_table: target schema context.targetdbmainschema has no translation-time value
    raise NotImplementedError("N9492f2e0b5: tPostgresqlOutput tDBOutput_8, see todo.json")

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tMSSqlConnection tDBConnection_1
        # @@STUB:N3504a44fac@@ non_delta_source: tMSSqlConnection is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("N3504a44fac: tMSSqlConnection tDBConnection_1, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_1 -> tJava_4
        raise
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tMSSqlInput tDBInput_5
    # @@STUB:Nc98c33d34c@@ non_delta_source: tMSSqlInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nc98c33d34c: tMSSqlInput tDBInput_5, see todo.json")
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    df_out3 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.lit(jobName).alias('job_name'),
    F.col("row8.mbh_employeeId").alias('mbh_employeeId'),
    F.col("row8.CreatedOn").alias('CreatedOn'),
    F.col("row8.CreatedBy").alias('CreatedBy'),
    F.col("row8.ModifiedOn").alias('ModifiedOn'),
    F.col("row8.ModifiedBy").alias('ModifiedBy'),
    F.col("row8.CreatedOnBehalfBy").alias('CreatedOnBehalfBy'),
    F.col("row8.ModifiedOnBehalfBy").alias('ModifiedOnBehalfBy'),
    F.col("row8.OrganizationId").alias('OrganizationId'),
    F.col("row8.statecode").alias('statecode'),
    F.col("row8.statuscode").alias('statuscode'),
    F.col("row8.VersionNumber").alias('VersionNumber'),
    F.col("row8.ImportSequenceNumber").alias('ImportSequenceNumber'),
    F.col("row8.OverriddenCreatedOn").alias('OverriddenCreatedOn'),
    F.col("row8.TimeZoneRuleVersionNumber").alias('TimeZoneRuleVersionNumber'),
    F.col("row8.UTCConversionTimeZoneCode").alias('UTCConversionTimeZoneCode'),
    F.col("row8.mbh_name").alias('mbh_name'),
    F.col("row8.mbh_Email").alias('mbh_Email'),
    F.col("row8.mbh_EmployeeCode").alias('mbh_EmployeeCode'),
    F.col("row8.mbh_MobileNumber").alias('mbh_MobileNumber'),
    F.col("row8.mbh_ReportingManagerCode").alias('mbh_ReportingManagerCode'),
    F.col("row8.mbh_address1").alias('mbh_address1'),
    F.col("row8.mbh_address2").alias('mbh_address2'),
    F.col("row8.mbh_address3").alias('mbh_address3'),
    F.col("row8.mbh_birthdate").alias('mbh_birthdate'),
    F.col("row8.mbh_channel").alias('mbh_channel'),
    F.col("row8.mbh_city").alias('mbh_city'),
    F.col("row8.mbh_department").alias('mbh_department'),
    F.col("row8.mbh_Employee").alias('mbh_Employee'),
    F.col("row8.mbh_employeestatus").alias('mbh_employeestatus'),
    F.col("row8.mbh_enddate").alias('mbh_enddate'),
    F.col("row8.mbh_firstname").alias('mbh_firstname'),
    F.col("row8.mbh_gender").alias('mbh_gender'),
    F.col("row8.mbh_jobtitle").alias('mbh_jobtitle'),
    F.col("row8.mbh_lastname").alias('mbh_lastname'),
    F.col("row8.mbh_pincode").alias('mbh_pincode'),
    F.col("row8.mbh_startdate").alias('mbh_startdate'),
    F.col("row8.mbh_state").alias('mbh_state'),
    F.col("row8.mbh_workphone").alias('mbh_workphone'),
    F.col("row8.mbh_reportto").alias('mbh_reportto'),
    F.col("row8.mbh_branch").alias('mbh_branch'),
    F.col("row8.mbh_reportstouserid").alias('mbh_reportstouserid'),
    F.col("row8.mbh_rnemployeeuserid").alias('mbh_rnemployeeuserid'),
    F.col("row8.mbh_BranchTxt").alias('mbh_BranchTxt'),
    F.col("row8.mbh_comments").alias('mbh_comments'),
    F.col("row8.mbh_country").alias('mbh_country'),
    F.col("row8.mbh_EmployeeIdNumeric").alias('mbh_EmployeeIdNumeric'),
    F.col("row8.mbh_employeenamesoundex").alias('mbh_employeenamesoundex'),
    F.col("row8.mbh_homefax").alias('mbh_homefax'),
    F.col("row8.mbh_homephone").alias('mbh_homephone'),
    F.col("row8.mbh_ibjobtitle").alias('mbh_ibjobtitle'),
    F.col("row8.mbh_ibmarketsilo").alias('mbh_ibmarketsilo'),
    F.col("row8.mbh_lineofbusinessid").alias('mbh_lineofbusinessid'),
    F.col("row8.mbh_mbisbranchmanager").alias('mbh_mbisbranchmanager'),
    F.col("row8.mbh_mobilenumbertext").alias('mbh_mobilenumbertext'),
    F.col("row8.mbh_pager").alias('mbh_pager'),
    F.col("row8.mbh_roleid").alias('mbh_roleid'),
    F.col("row8.mbh_workfax").alias('mbh_workfax'),
    F.col("row8.mbh_regionalmanagerid").alias('mbh_regionalmanagerid'),
    F.col("row8.mbh_domainid").alias('mbh_domainid'),
    F.col("row8.mbh_EmployeeIdHexaDecimal").alias('mbh_EmployeeIdHexaDecimal'),
    F.col("row8.mbh_employeestatus1").alias('mbh_employeestatus1'),
    F.col("row8.mbh_escalationnotification").alias('mbh_escalationnotification'),
    F.col("row8.mbh_newpartnernotification").alias('mbh_newpartnernotification'),
    F.col("row8.mbh_rn_create_date").alias('mbh_rn_create_date'),
    F.col("row8.mbh_rn_edit_date").alias('mbh_rn_edit_date'),
    F.col("row8.mbh_Agencyvertical").alias('mbh_Agencyvertical'),
    F.col("row8.mbh_LogicalUnit").alias('mbh_LogicalUnit'),
    F.col("row8.mbh_subchannel").alias('mbh_subchannel'),
    F.col("row8.mbh_BranchType").alias('mbh_BranchType'),
    F.col("row8.mbh_Issubchannelupdated").alias('mbh_Issubchannelupdated')
)
    # --- tPostgresqlOutput tDBOutput_9 (output)
    # @@STUB:Nfe4edb60b8@@ target_table: target schema context.targetdbmainhistoryschema has no translation-time value
    raise NotImplementedError("Nfe4edb60b8: tPostgresqlOutput tDBOutput_9, see todo.json")

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tMSSqlInput tDBInput_6
    # @@STUB:N791ccb8871@@ non_delta_source: tMSSqlInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N791ccb8871: tMSSqlInput tDBInput_6, see todo.json")
    # --- tMap tMap_5
    _m = df_row11.alias('row11')
    df_out4 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.lit(jobName).alias('job_name'),
    F.col("row11.mbh_employeeId").alias('mbh_employeeId'),
    F.col("row11.CreatedOn").alias('CreatedOn'),
    F.col("row11.CreatedBy").alias('CreatedBy'),
    F.col("row11.ModifiedOn").alias('ModifiedOn'),
    F.col("row11.ModifiedBy").alias('ModifiedBy'),
    F.col("row11.CreatedOnBehalfBy").alias('CreatedOnBehalfBy'),
    F.col("row11.ModifiedOnBehalfBy").alias('ModifiedOnBehalfBy'),
    F.col("row11.OrganizationId").alias('OrganizationId'),
    F.col("row11.statecode").alias('statecode'),
    F.col("row11.statuscode").alias('statuscode'),
    F.col("row11.VersionNumber").alias('VersionNumber'),
    F.col("row11.ImportSequenceNumber").alias('ImportSequenceNumber'),
    F.col("row11.OverriddenCreatedOn").alias('OverriddenCreatedOn'),
    F.col("row11.TimeZoneRuleVersionNumber").alias('TimeZoneRuleVersionNumber'),
    F.col("row11.UTCConversionTimeZoneCode").alias('UTCConversionTimeZoneCode'),
    F.col("row11.mbh_name").alias('mbh_name'),
    F.col("row11.mbh_Email").alias('mbh_Email'),
    F.col("row11.mbh_EmployeeCode").alias('mbh_EmployeeCode'),
    F.col("row11.mbh_MobileNumber").alias('mbh_MobileNumber'),
    F.col("row11.mbh_ReportingManagerCode").alias('mbh_ReportingManagerCode'),
    F.col("row11.mbh_address1").alias('mbh_address1'),
    F.col("row11.mbh_address2").alias('mbh_address2'),
    F.col("row11.mbh_address3").alias('mbh_address3'),
    F.col("row11.mbh_birthdate").alias('mbh_birthdate'),
    F.col("row11.mbh_channel").alias('mbh_channel'),
    F.col("row11.mbh_city").alias('mbh_city'),
    F.col("row11.mbh_department").alias('mbh_department'),
    F.col("row11.mbh_Employee").alias('mbh_Employee'),
    F.col("row11.mbh_employeestatus").alias('mbh_employeestatus'),
    F.col("row11.mbh_enddate").alias('mbh_enddate'),
    F.col("row11.mbh_firstname").alias('mbh_firstname'),
    F.col("row11.mbh_gender").alias('mbh_gender'),
    F.col("row11.mbh_jobtitle").alias('mbh_jobtitle'),
    F.col("row11.mbh_lastname").alias('mbh_lastname'),
    F.col("row11.mbh_pincode").alias('mbh_pincode'),
    F.col("row11.mbh_startdate").alias('mbh_startdate'),
    F.col("row11.mbh_state").alias('mbh_state'),
    F.col("row11.mbh_workphone").alias('mbh_workphone'),
    F.col("row11.mbh_reportto").alias('mbh_reportto'),
    F.col("row11.mbh_branch").alias('mbh_branch'),
    F.col("row11.mbh_reportstouserid").alias('mbh_reportstouserid'),
    F.col("row11.mbh_rnemployeeuserid").alias('mbh_rnemployeeuserid'),
    F.col("row11.mbh_BranchTxt").alias('mbh_BranchTxt'),
    F.col("row11.mbh_comments").alias('mbh_comments'),
    F.col("row11.mbh_country").alias('mbh_country'),
    F.col("row11.mbh_EmployeeIdNumeric").alias('mbh_EmployeeIdNumeric'),
    F.col("row11.mbh_employeenamesoundex").alias('mbh_employeenamesoundex'),
    F.col("row11.mbh_homefax").alias('mbh_homefax'),
    F.col("row11.mbh_homephone").alias('mbh_homephone'),
    F.col("row11.mbh_ibjobtitle").alias('mbh_ibjobtitle'),
    F.col("row11.mbh_ibmarketsilo").alias('mbh_ibmarketsilo'),
    F.col("row11.mbh_lineofbusinessid").alias('mbh_lineofbusinessid'),
    F.col("row11.mbh_mbisbranchmanager").alias('mbh_mbisbranchmanager'),
    F.col("row11.mbh_mobilenumbertext").alias('mbh_mobilenumbertext'),
    F.col("row11.mbh_pager").alias('mbh_pager'),
    F.col("row11.mbh_roleid").alias('mbh_roleid'),
    F.col("row11.mbh_workfax").alias('mbh_workfax'),
    F.col("row11.mbh_regionalmanagerid").alias('mbh_regionalmanagerid'),
    F.col("row11.mbh_domainid").alias('mbh_domainid'),
    F.col("row11.mbh_EmployeeIdHexaDecimal").alias('mbh_EmployeeIdHexaDecimal'),
    F.col("row11.mbh_employeestatus1").alias('mbh_employeestatus1'),
    F.col("row11.mbh_escalationnotification").alias('mbh_escalationnotification'),
    F.col("row11.mbh_newpartnernotification").alias('mbh_newpartnernotification'),
    F.col("row11.mbh_rn_create_date").alias('mbh_rn_create_date'),
    F.col("row11.mbh_rn_edit_date").alias('mbh_rn_edit_date'),
    F.col("row11.mbh_Agencyvertical").alias('mbh_Agencyvertical'),
    F.col("row11.mbh_LogicalUnit").alias('mbh_LogicalUnit'),
    F.col("row11.mbh_subchannel").alias('mbh_subchannel'),
    F.col("row11.mbh_BranchType").alias('mbh_BranchType'),
    F.col("row11.mbh_Issubchannelupdated").alias('mbh_Issubchannelupdated')
)
    # --- tPostgresqlOutput tDBOutput_10 (output)
    # @@STUB:Nca6baf7a20@@ target_table: target schema context.targetdbmainhistoryschema has no translation-time value
    raise NotImplementedError("Nca6baf7a20: tPostgresqlOutput tDBOutput_10, see todo.json")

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
