# Databricks notebook source
# Translated from Talend job NIVA_GODSEYE_CALL_DATA_HISTORY_STAGING 0.2 (NIVA_GODSEYE_CALL_DATA_HISTORY_STAGING/process/NIVA_GODSEYE_CALL_DATA_HISTORY_STAGING_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'NIVA_GODSEYE_CALL_DATA_HISTORY_STAGING'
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
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'last_load_date': None,
 'dbclass': 'org.postgresql.Driver',
 'endtime': None,
 'load_from_date': '1990-01-01 00:00:00',
 'source_system': 'GODSEYE',
 'source_table_name': 'call_data_history',
 'sourcedbdatabase': None,
 'sourcedbmainschema': 'public',
 'table_name': None,
 'target_table_name': None,
 'dayscount': None,
 'dbdatabase': 'crm_prod',
 'dbdriver': 'postgresql-42.6.0.jar',
 'dbport': '5432,',
 'dbschema': None,
 'dbserver': 'crm-prod.ct00axijxacw.ap-south-1.rds.amazonaws.com',
 'dbservicename': None,
 'dbusername': '@@REDACTED@@',
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'javaurl': 'jdbc:postgresql://crm-prod.ct00axijxacw.ap-south-1.rds.amazonaws.com:5432/crm_prod?',
 'saltkey': None,
 'secretkey': 'SEcretDwh',
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'godseye',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.185',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'toemail': 'Shikha.Jain@nivabupa.com '
            ';consultant.surajvishwakarma@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;consultant.geethathota@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.abhishek.srivastava@nivabupa.com;Consultant.AvineeshRana@nivabupa.com;consultant.mahimasingla@nivabupa.com;consultant.srishtirathore@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;consultant.krishamakwana@nivabupa.com',
 'sourcedbport': None,
 'postgre_source_stg_AdditionalParams': None,
 'sourcedbusername': None,
 'postgretarget_AdditionalParams': None,
 'control': 'control',
 'stg_data_load_status': 'stg_data_load_status',
 'error_logs': 'error_logs',
 'targettablename': 'call_data_history',
 'targetdbmainhistoryschema': 'history_godseye',
 'targethistorytablename': 'call_data_history_history',
 'config_file_path': '"/home/nivanewbi/context_call_data_history.csv"'}  # non-secret values from the Talend context file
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
    sj_tDie_1()  # COMPONENT_OK tSendMail_1 -> tDie_1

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
    sj_tDie_2()  # COMPONENT_OK tSendMail_2 -> tDie_2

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
    # schema godseye resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`updated_at`) AS last_load_date
FROM `nivabupa_{env}_godseye_catalog`.nivabupa_godseye_raw.`{context.targettablename}`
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
    # --- tPostgresqlInput tDBInput_3
    # schema public resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  id,
  created_at,
  updated_at,
  call_id,
  lead_phone_number,
  called_phone_number,
  call_date_time,
  call_answer_date_time,
  call_hang_up_date_time,
  duration,
  talktime,
  call_disposition,
  agent_code,
  lead_id,
  agent_id,
  after_call_status,
  after_call_sub_status,
  before_call_status,
  before_call_sub_status,
  status,
  recording_url,
  disconnected_by,
  asterisk_duration,
  asterisk_talktime,
  call_type,
  hangup_cause_code,
  call_category,
  ivr_answer_time,
  queue_agent_code,
  queue_answer_time,
  queue_enter_time,
  mark_complete_mode,
  mark_complete_time,
  hangup_crm_time,
  lead_open_status,
  pri_number
FROM `nivabupa_{env}_public_catalog`.nivabupa_public_raw.`{context.source_table_name}`
"""), ['id', 'created_at', 'updated_at', 'call_id', 'lead_phone_number', 'called_phone_number', 'call_date_time', 'call_answer_date_time', 'call_hang_up_date_time', 'duration', 'talktime', 'call_disposition', 'agent_code', 'lead_id', 'agent_id', 'after_call_status', 'after_call_sub_status', 'before_call_status', 'before_call_sub_status', 'status', 'recording_url', 'disconnected_by', 'asterisk_duration', 'asterisk_talktime', 'call_type', 'hangup_cause_code', 'call_category', 'ivr_answer_time', 'queue_agent_code', 'queue_answer_time', 'queue_enter_time', 'mark_complete_mode', 'mark_complete_time', 'hangup_crm_time', 'lead_open_status', 'pri_number'])
    df_row1 = talend_schema(df_row1, [('id', 'Integer'), ('created_at', 'Date'), ('updated_at', 'Date'), ('call_id', 'String'), ('lead_phone_number', 'String'), ('called_phone_number', 'String'), ('call_date_time', 'Date'), ('call_answer_date_time', 'Date'), ('call_hang_up_date_time', 'Date'), ('duration', 'String'), ('talktime', 'String'), ('call_disposition', 'String'), ('agent_code', 'String'), ('lead_id', 'Integer'), ('agent_id', 'Integer'), ('after_call_status', 'String'), ('after_call_sub_status', 'String'), ('before_call_status', 'String'), ('before_call_sub_status', 'String'), ('status', 'String'), ('recording_url', 'String'), ('disconnected_by', 'String'), ('asterisk_duration', 'String'), ('asterisk_talktime', 'String'), ('call_type', 'String'), ('hangup_cause_code', 'Integer'), ('call_category', 'String'), ('ivr_answer_time', 'Date'), ('queue_agent_code', 'String'), ('queue_answer_time', 'Date'), ('queue_enter_time', 'Date'), ('mark_complete_mode', 'String'), ('mark_complete_time', 'Date'), ('hangup_crm_time', 'Date'), ('lead_open_status', 'String'), ('pri_number', 'String')])
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row1.id").alias('id'),
    F.col("row1.created_at").alias('created_at'),
    F.col("row1.updated_at").alias('updated_at'),
    F.col("row1.call_id").alias('call_id'),
    F.col("row1.lead_phone_number").alias('lead_phone_number'),
    F.col("row1.called_phone_number").alias('called_phone_number'),
    F.col("row1.call_date_time").alias('call_date_time'),
    F.col("row1.call_answer_date_time").alias('call_answer_date_time'),
    F.col("row1.call_hang_up_date_time").alias('call_hang_up_date_time'),
    F.col("row1.duration").alias('duration'),
    F.col("row1.talktime").alias('talktime'),
    F.col("row1.call_disposition").alias('call_disposition'),
    F.col("row1.agent_code").alias('agent_code'),
    F.col("row1.lead_id").alias('lead_id'),
    F.col("row1.agent_id").alias('agent_id'),
    F.col("row1.after_call_status").alias('after_call_status'),
    F.col("row1.after_call_sub_status").alias('after_call_sub_status'),
    F.col("row1.before_call_status").alias('before_call_status'),
    F.col("row1.before_call_sub_status").alias('before_call_sub_status'),
    F.col("row1.status").alias('status'),
    F.col("row1.recording_url").alias('recording_url'),
    F.col("row1.disconnected_by").alias('disconnected_by'),
    F.col("row1.asterisk_duration").alias('asterisk_duration'),
    F.col("row1.asterisk_talktime").alias('asterisk_talktime'),
    F.col("row1.call_type").alias('call_type'),
    F.col("row1.hangup_cause_code").alias('hangup_cause_code'),
    F.col("row1.call_category").alias('call_category'),
    F.col("row1.ivr_answer_time").alias('ivr_answer_time'),
    F.col("row1.queue_agent_code").alias('queue_agent_code'),
    F.col("row1.queue_answer_time").alias('queue_answer_time'),
    F.col("row1.queue_enter_time").alias('queue_enter_time'),
    F.col("row1.mark_complete_mode").alias('mark_complete_mode'),
    F.col("row1.mark_complete_time").alias('mark_complete_time'),
    F.col("row1.hangup_crm_time").alias('hangup_crm_time'),
    F.col("row1.lead_open_status").alias('lead_open_status'),
    F.col("row1.pri_number").alias('pri_number')
)
    # --- tPostgresqlOutput tDBOutput_7 (output)
    _t = f"nivabupa_{env}_godseye_catalog.nivabupa_godseye_raw.{context.targettablename}"
    create_table_if_not_exists(df_out1.select(F.col("etl_load_date").alias("etl_load_date"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("call_id").alias("call_id"), F.col("lead_phone_number").alias("lead_phone_number"), F.col("called_phone_number").alias("called_phone_number"), F.col("call_date_time").alias("call_date_time"), F.col("call_answer_date_time").alias("call_answer_date_time"), F.col("call_hang_up_date_time").alias("call_hang_up_date_time"), F.col("duration").alias("duration"), F.col("talktime").alias("talktime"), F.col("call_disposition").alias("call_disposition"), F.col("agent_code").alias("agent_code"), F.col("lead_id").alias("lead_id"), F.col("agent_id").alias("agent_id"), F.col("after_call_status").alias("after_call_status"), F.col("after_call_sub_status").alias("after_call_sub_status"), F.col("before_call_status").alias("before_call_status"), F.col("before_call_sub_status").alias("before_call_sub_status"), F.col("status").alias("status"), F.col("recording_url").alias("recording_url"), F.col("disconnected_by").alias("disconnected_by"), F.col("asterisk_duration").alias("asterisk_duration"), F.col("asterisk_talktime").alias("asterisk_talktime"), F.col("call_type").alias("call_type"), F.col("hangup_cause_code").alias("hangup_cause_code"), F.col("call_category").alias("call_category"), F.col("ivr_answer_time").alias("ivr_answer_time"), F.col("queue_agent_code").alias("queue_agent_code"), F.col("queue_answer_time").alias("queue_answer_time"), F.col("queue_enter_time").alias("queue_enter_time"), F.col("mark_complete_mode").alias("mark_complete_mode"), F.col("mark_complete_time").alias("mark_complete_time"), F.col("hangup_crm_time").alias("hangup_crm_time"), F.col("lead_open_status").alias("lead_open_status"), F.col("pri_number").alias("pri_number")), _t)
    _res = write_delta(df_out1.select(F.col("etl_load_date").alias("etl_load_date"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("call_id").alias("call_id"), F.col("lead_phone_number").alias("lead_phone_number"), F.col("called_phone_number").alias("called_phone_number"), F.col("call_date_time").alias("call_date_time"), F.col("call_answer_date_time").alias("call_answer_date_time"), F.col("call_hang_up_date_time").alias("call_hang_up_date_time"), F.col("duration").alias("duration"), F.col("talktime").alias("talktime"), F.col("call_disposition").alias("call_disposition"), F.col("agent_code").alias("agent_code"), F.col("lead_id").alias("lead_id"), F.col("agent_id").alias("agent_id"), F.col("after_call_status").alias("after_call_status"), F.col("after_call_sub_status").alias("after_call_sub_status"), F.col("before_call_status").alias("before_call_status"), F.col("before_call_sub_status").alias("before_call_sub_status"), F.col("status").alias("status"), F.col("recording_url").alias("recording_url"), F.col("disconnected_by").alias("disconnected_by"), F.col("asterisk_duration").alias("asterisk_duration"), F.col("asterisk_talktime").alias("asterisk_talktime"), F.col("call_type").alias("call_type"), F.col("hangup_cause_code").alias("hangup_cause_code"), F.col("call_category").alias("call_category"), F.col("ivr_answer_time").alias("ivr_answer_time"), F.col("queue_agent_code").alias("queue_agent_code"), F.col("queue_answer_time").alias("queue_answer_time"), F.col("queue_enter_time").alias("queue_enter_time"), F.col("mark_complete_mode").alias("mark_complete_mode"), F.col("mark_complete_time").alias("mark_complete_time"), F.col("hangup_crm_time").alias("hangup_crm_time"), F.col("lead_open_status").alias("lead_open_status"), F.col("pri_number").alias("pri_number")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4
    # schema public resolved at translation time from context.sourcedbmainschema
    df_row2 = by_position(read_sql(f"""
SELECT
  id,
  created_at,
  updated_at,
  call_id,
  lead_phone_number,
  called_phone_number,
  call_date_time,
  call_answer_date_time,
  call_hang_up_date_time,
  duration,
  talktime,
  call_disposition,
  agent_code,
  lead_id,
  agent_id,
  after_call_status,
  after_call_sub_status,
  before_call_status,
  before_call_sub_status,
  status,
  recording_url,
  disconnected_by,
  asterisk_duration,
  asterisk_talktime,
  call_type,
  hangup_cause_code,
  call_category,
  ivr_answer_time,
  queue_agent_code,
  queue_answer_time,
  queue_enter_time,
  mark_complete_mode,
  mark_complete_time,
  hangup_crm_time,
  lead_open_status,
  pri_number
FROM `nivabupa_{env}_public_catalog`.nivabupa_public_raw.`{context.source_table_name}`
WHERE
  `updated_at` > '{context.last_load_date}'
"""), ['id', 'created_at', 'updated_at', 'call_id', 'lead_phone_number', 'called_phone_number', 'call_date_time', 'call_answer_date_time', 'call_hang_up_date_time', 'duration', 'talktime', 'call_disposition', 'agent_code', 'lead_id', 'agent_id', 'after_call_status', 'after_call_sub_status', 'before_call_status', 'before_call_sub_status', 'status', 'recording_url', 'disconnected_by', 'asterisk_duration', 'asterisk_talktime', 'call_type', 'hangup_cause_code', 'call_category', 'ivr_answer_time', 'queue_agent_code', 'queue_answer_time', 'queue_enter_time', 'mark_complete_mode', 'mark_complete_time', 'hangup_crm_time', 'lead_open_status', 'pri_number'])
    df_row2 = talend_schema(df_row2, [('id', 'Integer'), ('created_at', 'Date'), ('updated_at', 'Date'), ('call_id', 'String'), ('lead_phone_number', 'String'), ('called_phone_number', 'String'), ('call_date_time', 'Date'), ('call_answer_date_time', 'Date'), ('call_hang_up_date_time', 'Date'), ('duration', 'String'), ('talktime', 'String'), ('call_disposition', 'String'), ('agent_code', 'String'), ('lead_id', 'Integer'), ('agent_id', 'Integer'), ('after_call_status', 'String'), ('after_call_sub_status', 'String'), ('before_call_status', 'String'), ('before_call_sub_status', 'String'), ('status', 'String'), ('recording_url', 'String'), ('disconnected_by', 'String'), ('asterisk_duration', 'String'), ('asterisk_talktime', 'String'), ('call_type', 'String'), ('hangup_cause_code', 'Integer'), ('call_category', 'String'), ('ivr_answer_time', 'Date'), ('queue_agent_code', 'String'), ('queue_answer_time', 'Date'), ('queue_enter_time', 'Date'), ('mark_complete_mode', 'String'), ('mark_complete_time', 'Date'), ('hangup_crm_time', 'Date'), ('lead_open_status', 'String'), ('pri_number', 'String')])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row2.id").alias('id'),
    F.col("row2.created_at").alias('created_at'),
    F.col("row2.updated_at").alias('updated_at'),
    F.col("row2.call_id").alias('call_id'),
    F.col("row2.lead_phone_number").alias('lead_phone_number'),
    F.col("row2.called_phone_number").alias('called_phone_number'),
    F.col("row2.call_date_time").alias('call_date_time'),
    F.col("row2.call_answer_date_time").alias('call_answer_date_time'),
    F.col("row2.call_hang_up_date_time").alias('call_hang_up_date_time'),
    F.col("row2.duration").alias('duration'),
    F.col("row2.talktime").alias('talktime'),
    F.col("row2.call_disposition").alias('call_disposition'),
    F.col("row2.agent_code").alias('agent_code'),
    F.col("row2.lead_id").alias('lead_id'),
    F.col("row2.agent_id").alias('agent_id'),
    F.col("row2.after_call_status").alias('after_call_status'),
    F.col("row2.after_call_sub_status").alias('after_call_sub_status'),
    F.col("row2.before_call_status").alias('before_call_status'),
    F.col("row2.before_call_sub_status").alias('before_call_sub_status'),
    F.col("row2.status").alias('status'),
    F.col("row2.recording_url").alias('recording_url'),
    F.col("row2.disconnected_by").alias('disconnected_by'),
    F.col("row2.asterisk_duration").alias('asterisk_duration'),
    F.col("row2.asterisk_talktime").alias('asterisk_talktime'),
    F.col("row2.call_type").alias('call_type'),
    F.col("row2.hangup_cause_code").alias('hangup_cause_code'),
    F.col("row2.call_category").alias('call_category'),
    F.col("row2.ivr_answer_time").alias('ivr_answer_time'),
    F.col("row2.queue_agent_code").alias('queue_agent_code'),
    F.col("row2.queue_answer_time").alias('queue_answer_time'),
    F.col("row2.queue_enter_time").alias('queue_enter_time'),
    F.col("row2.mark_complete_mode").alias('mark_complete_mode'),
    F.col("row2.mark_complete_time").alias('mark_complete_time'),
    F.col("row2.hangup_crm_time").alias('hangup_crm_time'),
    F.col("row2.lead_open_status").alias('lead_open_status'),
    F.col("row2.pri_number").alias('pri_number')
)
    # --- tPostgresqlOutput tDBOutput_8 (output)
    _t = f"nivabupa_{env}_godseye_catalog.nivabupa_godseye_raw.{context.targettablename}"
    _res = write_delta(df_out2.select(F.col("etl_load_date").alias("etl_load_date"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("call_id").alias("call_id"), F.col("lead_phone_number").alias("lead_phone_number"), F.col("called_phone_number").alias("called_phone_number"), F.col("call_date_time").alias("call_date_time"), F.col("call_answer_date_time").alias("call_answer_date_time"), F.col("call_hang_up_date_time").alias("call_hang_up_date_time"), F.col("duration").alias("duration"), F.col("talktime").alias("talktime"), F.col("call_disposition").alias("call_disposition"), F.col("agent_code").alias("agent_code"), F.col("lead_id").alias("lead_id"), F.col("agent_id").alias("agent_id"), F.col("after_call_status").alias("after_call_status"), F.col("after_call_sub_status").alias("after_call_sub_status"), F.col("before_call_status").alias("before_call_status"), F.col("before_call_sub_status").alias("before_call_sub_status"), F.col("status").alias("status"), F.col("recording_url").alias("recording_url"), F.col("disconnected_by").alias("disconnected_by"), F.col("asterisk_duration").alias("asterisk_duration"), F.col("asterisk_talktime").alias("asterisk_talktime"), F.col("call_type").alias("call_type"), F.col("hangup_cause_code").alias("hangup_cause_code"), F.col("call_category").alias("call_category"), F.col("ivr_answer_time").alias("ivr_answer_time"), F.col("queue_agent_code").alias("queue_agent_code"), F.col("queue_answer_time").alias("queue_answer_time"), F.col("queue_enter_time").alias("queue_enter_time"), F.col("mark_complete_mode").alias("mark_complete_mode"), F.col("mark_complete_time").alias("mark_complete_time"), F.col("hangup_crm_time").alias("hangup_crm_time"), F.col("lead_open_status").alias("lead_open_status"), F.col("pri_number").alias("pri_number")), _t, 'UPDATE_OR_INSERT', keys=['id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (godseye_source)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_1 -> tJava_4
        raise
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_2

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5
    # schema public resolved at translation time from context.sourcedbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  id,
  created_at,
  updated_at,
  call_id,
  lead_phone_number,
  called_phone_number,
  call_date_time,
  call_answer_date_time,
  call_hang_up_date_time,
  duration,
  talktime,
  call_disposition,
  agent_code,
  lead_id,
  agent_id,
  after_call_status,
  after_call_sub_status,
  before_call_status,
  before_call_sub_status,
  status,
  recording_url,
  disconnected_by,
  asterisk_duration,
  asterisk_talktime,
  call_type,
  hangup_cause_code,
  call_category,
  ivr_answer_time,
  queue_agent_code,
  queue_answer_time,
  queue_enter_time,
  mark_complete_mode,
  mark_complete_time,
  hangup_crm_time,
  lead_open_status,
  pri_number
FROM `nivabupa_{env}_public_catalog`.nivabupa_public_raw.`{context.source_table_name}`
"""), ['id', 'created_at', 'updated_at', 'call_id', 'lead_phone_number', 'called_phone_number', 'call_date_time', 'call_answer_date_time', 'call_hang_up_date_time', 'duration', 'talktime', 'call_disposition', 'agent_code', 'lead_id', 'agent_id', 'after_call_status', 'after_call_sub_status', 'before_call_status', 'before_call_sub_status', 'status', 'recording_url', 'disconnected_by', 'asterisk_duration', 'asterisk_talktime', 'call_type', 'hangup_cause_code', 'call_category', 'ivr_answer_time', 'queue_agent_code', 'queue_answer_time', 'queue_enter_time', 'mark_complete_mode', 'mark_complete_time', 'hangup_crm_time', 'lead_open_status', 'pri_number'])
    df_row8 = talend_schema(df_row8, [('id', 'Integer'), ('created_at', 'Date'), ('updated_at', 'Date'), ('call_id', 'String'), ('lead_phone_number', 'String'), ('called_phone_number', 'String'), ('call_date_time', 'Date'), ('call_answer_date_time', 'Date'), ('call_hang_up_date_time', 'Date'), ('duration', 'String'), ('talktime', 'String'), ('call_disposition', 'String'), ('agent_code', 'String'), ('lead_id', 'Integer'), ('agent_id', 'Integer'), ('after_call_status', 'String'), ('after_call_sub_status', 'String'), ('before_call_status', 'String'), ('before_call_sub_status', 'String'), ('status', 'String'), ('recording_url', 'String'), ('disconnected_by', 'String'), ('asterisk_duration', 'String'), ('asterisk_talktime', 'String'), ('call_type', 'String'), ('hangup_cause_code', 'Integer'), ('call_category', 'String'), ('ivr_answer_time', 'Date'), ('queue_agent_code', 'String'), ('queue_answer_time', 'Date'), ('queue_enter_time', 'Date'), ('mark_complete_mode', 'String'), ('mark_complete_time', 'Date'), ('hangup_crm_time', 'Date'), ('lead_open_status', 'String'), ('pri_number', 'String')])
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    df_out3 = _m.select(
    F.col("row8.id").alias('id'),
    F.col("row8.created_at").alias('created_at'),
    F.col("row8.updated_at").alias('updated_at'),
    F.col("row8.call_id").alias('call_id'),
    F.col("row8.lead_phone_number").alias('lead_phone_number'),
    F.col("row8.called_phone_number").alias('called_phone_number'),
    F.col("row8.call_date_time").alias('call_date_time'),
    F.col("row8.call_answer_date_time").alias('call_answer_date_time'),
    F.col("row8.call_hang_up_date_time").alias('call_hang_up_date_time'),
    F.col("row8.duration").alias('duration'),
    F.col("row8.talktime").alias('talktime'),
    F.col("row8.call_disposition").alias('call_disposition'),
    F.col("row8.agent_code").alias('agent_code'),
    F.col("row8.lead_id").alias('lead_id'),
    F.col("row8.agent_id").alias('agent_id'),
    F.col("row8.after_call_status").alias('after_call_status'),
    F.col("row8.after_call_sub_status").alias('after_call_sub_status'),
    F.col("row8.before_call_status").alias('before_call_status'),
    F.col("row8.before_call_sub_status").alias('before_call_sub_status'),
    F.col("row8.status").alias('status'),
    F.col("row8.recording_url").alias('recording_url'),
    F.col("row8.disconnected_by").alias('disconnected_by'),
    F.col("row8.asterisk_duration").alias('asterisk_duration'),
    F.col("row8.asterisk_talktime").alias('asterisk_talktime'),
    F.col("row8.call_type").alias('call_type'),
    F.col("row8.hangup_cause_code").alias('hangup_cause_code'),
    F.col("row8.call_category").alias('call_category'),
    F.col("row8.ivr_answer_time").alias('ivr_answer_time'),
    F.col("row8.queue_agent_code").alias('queue_agent_code'),
    F.col("row8.queue_answer_time").alias('queue_answer_time'),
    F.col("row8.queue_enter_time").alias('queue_enter_time'),
    F.col("row8.mark_complete_mode").alias('mark_complete_mode'),
    F.col("row8.mark_complete_time").alias('mark_complete_time'),
    F.col("row8.hangup_crm_time").alias('hangup_crm_time'),
    F.col("row8.lead_open_status").alias('lead_open_status'),
    F.col("row8.pri_number").alias('pri_number'),
    getCurrentDate().alias('etl_load_date'),
    F.lit(jobName).alias('job_name')
)
    # --- tPostgresqlOutput tDBOutput_9 (output)
    _t = f"nivabupa_{env}_history_godseye_catalog.nivabupa_history_godseye_raw.{context.targethistorytablename}"
    _res = write_delta(df_out3.select(F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("call_id").alias("call_id"), F.col("lead_phone_number").alias("lead_phone_number"), F.col("called_phone_number").alias("called_phone_number"), F.col("call_date_time").alias("call_date_time"), F.col("call_answer_date_time").alias("call_answer_date_time"), F.col("call_hang_up_date_time").alias("call_hang_up_date_time"), F.col("duration").alias("duration"), F.col("talktime").alias("talktime"), F.col("call_disposition").alias("call_disposition"), F.col("agent_code").alias("agent_code"), F.col("lead_id").alias("lead_id"), F.col("agent_id").alias("agent_id"), F.col("after_call_status").alias("after_call_status"), F.col("after_call_sub_status").alias("after_call_sub_status"), F.col("before_call_status").alias("before_call_status"), F.col("before_call_sub_status").alias("before_call_sub_status"), F.col("status").alias("status"), F.col("recording_url").alias("recording_url"), F.col("disconnected_by").alias("disconnected_by"), F.col("asterisk_duration").alias("asterisk_duration"), F.col("asterisk_talktime").alias("asterisk_talktime"), F.col("call_type").alias("call_type"), F.col("hangup_cause_code").alias("hangup_cause_code"), F.col("call_category").alias("call_category"), F.col("ivr_answer_time").alias("ivr_answer_time"), F.col("queue_agent_code").alias("queue_agent_code"), F.col("queue_answer_time").alias("queue_answer_time"), F.col("queue_enter_time").alias("queue_enter_time"), F.col("mark_complete_mode").alias("mark_complete_mode"), F.col("mark_complete_time").alias("mark_complete_time"), F.col("hangup_crm_time").alias("hangup_crm_time"), F.col("lead_open_status").alias("lead_open_status"), F.col("pri_number").alias("pri_number"), F.col("etl_load_date").alias("etl_load_date"), F.col("job_name").alias("job_name")), _t, 'INSERT', keys=['id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6
    # schema public resolved at translation time from context.sourcedbmainschema
    df_row11 = by_position(read_sql(f"""
SELECT
  id,
  created_at,
  updated_at,
  call_id,
  lead_phone_number,
  called_phone_number,
  call_date_time,
  call_answer_date_time,
  call_hang_up_date_time,
  duration,
  talktime,
  call_disposition,
  agent_code,
  lead_id,
  agent_id,
  after_call_status,
  after_call_sub_status,
  before_call_status,
  before_call_sub_status,
  status,
  recording_url,
  disconnected_by,
  asterisk_duration,
  asterisk_talktime,
  call_type,
  hangup_cause_code,
  call_category,
  ivr_answer_time,
  queue_agent_code,
  queue_answer_time,
  queue_enter_time,
  mark_complete_mode,
  mark_complete_time,
  hangup_crm_time,
  lead_open_status,
  pri_number
FROM `nivabupa_{env}_public_catalog`.nivabupa_public_raw.`{context.source_table_name}`
WHERE
  `updated_at` > '{context.last_load_date}'
"""), ['id', 'created_at', 'updated_at', 'call_id', 'lead_phone_number', 'called_phone_number', 'call_date_time', 'call_answer_date_time', 'call_hang_up_date_time', 'duration', 'talktime', 'call_disposition', 'agent_code', 'lead_id', 'agent_id', 'after_call_status', 'after_call_sub_status', 'before_call_status', 'before_call_sub_status', 'status', 'recording_url', 'disconnected_by', 'asterisk_duration', 'asterisk_talktime', 'call_type', 'hangup_cause_code', 'call_category', 'ivr_answer_time', 'queue_agent_code', 'queue_answer_time', 'queue_enter_time', 'mark_complete_mode', 'mark_complete_time', 'hangup_crm_time', 'lead_open_status', 'pri_number'])
    df_row11 = talend_schema(df_row11, [('id', 'Integer'), ('created_at', 'Date'), ('updated_at', 'Date'), ('call_id', 'String'), ('lead_phone_number', 'String'), ('called_phone_number', 'String'), ('call_date_time', 'Date'), ('call_answer_date_time', 'Date'), ('call_hang_up_date_time', 'Date'), ('duration', 'String'), ('talktime', 'String'), ('call_disposition', 'String'), ('agent_code', 'String'), ('lead_id', 'Integer'), ('agent_id', 'Integer'), ('after_call_status', 'String'), ('after_call_sub_status', 'String'), ('before_call_status', 'String'), ('before_call_sub_status', 'String'), ('status', 'String'), ('recording_url', 'String'), ('disconnected_by', 'String'), ('asterisk_duration', 'String'), ('asterisk_talktime', 'String'), ('call_type', 'String'), ('hangup_cause_code', 'Integer'), ('call_category', 'String'), ('ivr_answer_time', 'Date'), ('queue_agent_code', 'String'), ('queue_answer_time', 'Date'), ('queue_enter_time', 'Date'), ('mark_complete_mode', 'String'), ('mark_complete_time', 'Date'), ('hangup_crm_time', 'Date'), ('lead_open_status', 'String'), ('pri_number', 'String')])
    # --- tMap tMap_5
    _m = df_row11.alias('row11')
    df_out4 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.lit(jobName).alias('job_name'),
    F.col("row11.id").alias('id'),
    F.col("row11.created_at").alias('created_at'),
    F.col("row11.updated_at").alias('updated_at'),
    F.col("row11.call_id").alias('call_id'),
    F.col("row11.lead_phone_number").alias('lead_phone_number'),
    F.col("row11.called_phone_number").alias('called_phone_number'),
    F.col("row11.call_date_time").alias('call_date_time'),
    F.col("row11.call_answer_date_time").alias('call_answer_date_time'),
    F.col("row11.call_hang_up_date_time").alias('call_hang_up_date_time'),
    F.col("row11.duration").alias('duration'),
    F.col("row11.talktime").alias('talktime'),
    F.col("row11.call_disposition").alias('call_disposition'),
    F.col("row11.agent_code").alias('agent_code'),
    F.col("row11.lead_id").alias('lead_id'),
    F.col("row11.agent_id").alias('agent_id'),
    F.col("row11.after_call_status").alias('after_call_status'),
    F.col("row11.after_call_sub_status").alias('after_call_sub_status'),
    F.col("row11.before_call_status").alias('before_call_status'),
    F.col("row11.before_call_sub_status").alias('before_call_sub_status'),
    F.col("row11.status").alias('status'),
    F.col("row11.recording_url").alias('recording_url'),
    F.col("row11.disconnected_by").alias('disconnected_by'),
    F.col("row11.asterisk_duration").alias('asterisk_duration'),
    F.col("row11.asterisk_talktime").alias('asterisk_talktime'),
    F.col("row11.call_type").alias('call_type'),
    F.col("row11.hangup_cause_code").alias('hangup_cause_code'),
    F.col("row11.call_category").alias('call_category'),
    F.col("row11.ivr_answer_time").alias('ivr_answer_time'),
    F.col("row11.queue_agent_code").alias('queue_agent_code'),
    F.col("row11.queue_answer_time").alias('queue_answer_time'),
    F.col("row11.queue_enter_time").alias('queue_enter_time'),
    F.col("row11.mark_complete_mode").alias('mark_complete_mode'),
    F.col("row11.mark_complete_time").alias('mark_complete_time'),
    F.col("row11.hangup_crm_time").alias('hangup_crm_time'),
    F.col("row11.lead_open_status").alias('lead_open_status'),
    F.col("row11.pri_number").alias('pri_number')
)
    # --- tPostgresqlOutput tDBOutput_10 (output)
    _t = f"nivabupa_{env}_history_godseye_catalog.nivabupa_history_godseye_raw.{context.targethistorytablename}"
    _res = write_delta(df_out4.select(F.col("etl_load_date").alias("etl_load_date"), F.col("job_name").alias("job_name"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("call_id").alias("call_id"), F.col("lead_phone_number").alias("lead_phone_number"), F.col("called_phone_number").alias("called_phone_number"), F.col("call_date_time").alias("call_date_time"), F.col("call_answer_date_time").alias("call_answer_date_time"), F.col("call_hang_up_date_time").alias("call_hang_up_date_time"), F.col("duration").alias("duration"), F.col("talktime").alias("talktime"), F.col("call_disposition").alias("call_disposition"), F.col("agent_code").alias("agent_code"), F.col("lead_id").alias("lead_id"), F.col("agent_id").alias("agent_id"), F.col("after_call_status").alias("after_call_status"), F.col("after_call_sub_status").alias("after_call_sub_status"), F.col("before_call_status").alias("before_call_status"), F.col("before_call_sub_status").alias("before_call_sub_status"), F.col("status").alias("status"), F.col("recording_url").alias("recording_url"), F.col("disconnected_by").alias("disconnected_by"), F.col("asterisk_duration").alias("asterisk_duration"), F.col("asterisk_talktime").alias("asterisk_talktime"), F.col("call_type").alias("call_type"), F.col("hangup_cause_code").alias("hangup_cause_code"), F.col("call_category").alias("call_category"), F.col("ivr_answer_time").alias("ivr_answer_time"), F.col("queue_agent_code").alias("queue_agent_code"), F.col("queue_answer_time").alias("queue_answer_time"), F.col("queue_enter_time").alias("queue_enter_time"), F.col("mark_complete_mode").alias("mark_complete_mode"), F.col("mark_complete_time").alias("mark_complete_time"), F.col("hangup_crm_time").alias("hangup_crm_time"), F.col("lead_open_status").alias("lead_open_status"), F.col("pri_number").alias("pri_number")), _t, 'INSERT', keys=['id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v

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
    sj_tDie_3()  # COMPONENT_OK tSendMail_4 -> tDie_3

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('connectivity failed', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('connectivity failed', 4)

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('connectivity failed', 4)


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
