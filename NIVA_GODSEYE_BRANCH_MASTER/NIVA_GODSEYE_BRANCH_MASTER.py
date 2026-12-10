# Databricks notebook source
# Translated from Talend job NIVA_GODSEYE_BRANCH_MASTER 0.2 (NIVA_GODSEYE_BRANCH_MASTER/process/NIVA_GODSEYE_BRANCH_MASTER_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'NIVA_GODSEYE_BRANCH_MASTER'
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
 'source_table_name': 'branch_master',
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
 'targettablename': 'branch_master',
 'targetdbmainhistoryschema': 'history_godseye',
 'targethistorytablename': 'branch_master_history',
 'config_file_path': '"/home/nivanewbi/context_branch_master.csv"'}  # non-secret values from the Talend context file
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
    sj_tDBConnection_4()  # COMPONENT_OK tJava_1 -> tDBConnection_4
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
    sj_tDBConnection_1()  # COMPONENT_OK tDBConnection_2 -> tDBConnection_1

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
    sj_tDBClose_4()  # SUBJOB_OK tDBClose_3 -> tDBClose_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    try:
        # --- JDBCConnection tDBConnection_4 (godseye_source)
        # @@STUB:N9eff8f620a@@ non_delta_source: JDBCConnection is not a Postgres/Delta component (decision D2)
        raise NotImplementedError("N9eff8f620a: JDBCConnection tDBConnection_4, see todo.json")
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_4 -> tJava_4
        raise
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_4 -> tDBConnection_2

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- JDBCInput tDBInput_3 (godseye_source)
    # @@STUB:N37fffab565@@ non_delta_source: JDBCInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N37fffab565: JDBCInput tDBInput_3, see todo.json")
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row1.id").alias('id'),
    F.col("row1.created_at").alias('created_at'),
    F.col("row1.updated_at").alias('updated_at'),
    F.col("row1.From_Date").alias('From_Date'),
    F.col("row1.To_Date").alias('To_Date'),
    F.col("row1.Bank_Name").alias('Bank_Name'),
    F.col("row1.Sub_Bank").alias('Sub_Bank'),
    F.col("row1.Branch_Code").alias('Branch_Code'),
    F.col("row1.Alpha_Code").alias('Alpha_Code'),
    F.col("row1.Branch_Name").alias('Branch_Name'),
    F.col("row1.Branch_Cat").alias('Branch_Cat'),
    F.col("row1.Zone_Name").alias('Zone_Name'),
    F.col("row1.Division_Name").alias('Division_Name'),
    F.col("row1.City").alias('City'),
    F.col("row1.State").alias('State'),
    F.col("row1.Urban_Semi_Urban").alias('Urban_Semi_Urban'),
    F.col("row1.Focus_Non_Focus").alias('Focus_Non_Focus'),
    F.col("row1.RPM").alias('RPM'),
    F.col("row1.Sr_RPMs").alias('Sr_RPMs'),
    F.col("row1.Regional_Head_TPP").alias('Regional_Head_TPP'),
    F.col("row1.BBH_Region").alias('BBH_Region'),
    F.col("row1.Cluster").alias('Cluster'),
    F.col("row1.Cluster_Head").alias('Cluster_Head'),
    F.col("row1.Circle").alias('Circle'),
    F.col("row1.Circle_Head").alias('Circle_Head'),
    F.col("row1.Zonal_Head").alias('Zonal_Head'),
    F.col("row1.Regional_Head").alias('Regional_Head'),
    F.col("row1.BBH").alias('BBH'),
    F.col("row1.Regional_Head_Code").alias('Regional_Head_Code'),
    F.col("row1.Regional_Head_Name").alias('Regional_Head_Name'),
    F.col("row1.Center_Head_Name").alias('Center_Head_Name'),
    F.col("row1.Network_Type").alias('Network_Type'),
    F.col("row1.is_active").alias('is_active'),
    F.col("row1.file_id").alias('file_id')
)
    # --- tPostgresqlOutput tDBOutput_7 (output)
    _t = f"nivabupa_{env}_godseye_catalog.nivabupa_godseye_raw.{context.targettablename}"
    create_table_if_not_exists(df_out1.select(F.col("etl_load_date").alias("etl_load_date"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("From_Date").alias("From_Date"), F.col("To_Date").alias("To_Date"), F.col("Bank_Name").alias("Bank_Name"), F.col("Sub_Bank").alias("Sub_Bank"), F.col("Branch_Code").alias("Branch_Code"), F.col("Alpha_Code").alias("Alpha_Code"), F.col("Branch_Name").alias("Branch_Name"), F.col("Branch_Cat").alias("Branch_Cat"), F.col("Zone_Name").alias("Zone_Name"), F.col("Division_Name").alias("Division_Name"), F.col("City").alias("City"), F.col("State").alias("State"), F.col("Urban_Semi_Urban").alias("Urban_Semi_Urban"), F.col("Focus_Non_Focus").alias("Focus_Non_Focus"), F.col("RPM").alias("RPM"), F.col("Sr_RPMs").alias("Sr_RPMs"), F.col("Regional_Head_TPP").alias("Regional_Head_TPP"), F.col("BBH_Region").alias("BBH_Region"), F.col("Cluster").alias("Cluster"), F.col("Cluster_Head").alias("Cluster_Head"), F.col("Circle").alias("Circle"), F.col("Circle_Head").alias("Circle_Head"), F.col("Zonal_Head").alias("Zonal_Head"), F.col("Regional_Head").alias("Regional_Head"), F.col("BBH").alias("BBH"), F.col("Regional_Head_Code").alias("Regional_Head_Code"), F.col("Regional_Head_Name").alias("Regional_Head_Name"), F.col("Center_Head_Name").alias("Center_Head_Name"), F.col("Network_Type").alias("Network_Type"), F.col("is_active").alias("is_active"), F.col("file_id").alias("file_id")), _t)
    _res = write_delta(df_out1.select(F.col("etl_load_date").alias("etl_load_date"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("From_Date").alias("From_Date"), F.col("To_Date").alias("To_Date"), F.col("Bank_Name").alias("Bank_Name"), F.col("Sub_Bank").alias("Sub_Bank"), F.col("Branch_Code").alias("Branch_Code"), F.col("Alpha_Code").alias("Alpha_Code"), F.col("Branch_Name").alias("Branch_Name"), F.col("Branch_Cat").alias("Branch_Cat"), F.col("Zone_Name").alias("Zone_Name"), F.col("Division_Name").alias("Division_Name"), F.col("City").alias("City"), F.col("State").alias("State"), F.col("Urban_Semi_Urban").alias("Urban_Semi_Urban"), F.col("Focus_Non_Focus").alias("Focus_Non_Focus"), F.col("RPM").alias("RPM"), F.col("Sr_RPMs").alias("Sr_RPMs"), F.col("Regional_Head_TPP").alias("Regional_Head_TPP"), F.col("BBH_Region").alias("BBH_Region"), F.col("Cluster").alias("Cluster"), F.col("Cluster_Head").alias("Cluster_Head"), F.col("Circle").alias("Circle"), F.col("Circle_Head").alias("Circle_Head"), F.col("Zonal_Head").alias("Zonal_Head"), F.col("Regional_Head").alias("Regional_Head"), F.col("BBH").alias("BBH"), F.col("Regional_Head_Code").alias("Regional_Head_Code"), F.col("Regional_Head_Name").alias("Regional_Head_Name"), F.col("Center_Head_Name").alias("Center_Head_Name"), F.col("Network_Type").alias("Network_Type"), F.col("is_active").alias("is_active"), F.col("file_id").alias("file_id")), _t, 'INSERT', keys=['id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- JDBCInput tDBInput_4 (godseye_source)
    # @@STUB:N3de47654f7@@ non_delta_source: JDBCInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N3de47654f7: JDBCInput tDBInput_4, see todo.json")
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out2 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.col("row2.id").alias('id'),
    F.col("row2.created_at").alias('created_at'),
    F.col("row2.updated_at").alias('updated_at'),
    F.col("row2.From_Date").alias('From_Date'),
    F.col("row2.To_Date").alias('To_Date'),
    F.col("row2.Bank_Name").alias('Bank_Name'),
    F.col("row2.Sub_Bank").alias('Sub_Bank'),
    F.col("row2.Branch_Code").alias('Branch_Code'),
    F.col("row2.Alpha_Code").alias('Alpha_Code'),
    F.col("row2.Branch_Name").alias('Branch_Name'),
    F.col("row2.Branch_Cat").alias('Branch_Cat'),
    F.col("row2.Zone_Name").alias('Zone_Name'),
    F.col("row2.Division_Name").alias('Division_Name'),
    F.col("row2.City").alias('City'),
    F.col("row2.State").alias('State'),
    F.col("row2.Urban_Semi_Urban").alias('Urban_Semi_Urban'),
    F.col("row2.Focus_Non_Focus").alias('Focus_Non_Focus'),
    F.col("row2.RPM").alias('RPM'),
    F.col("row2.Sr_RPMs").alias('Sr_RPMs'),
    F.col("row2.Regional_Head_TPP").alias('Regional_Head_TPP'),
    F.col("row2.BBH_Region").alias('BBH_Region'),
    F.col("row2.Cluster").alias('Cluster'),
    F.col("row2.Cluster_Head").alias('Cluster_Head'),
    F.col("row2.Circle").alias('Circle'),
    F.col("row2.Circle_Head").alias('Circle_Head'),
    F.col("row2.Zonal_Head").alias('Zonal_Head'),
    F.col("row2.Regional_Head").alias('Regional_Head'),
    F.col("row2.BBH").alias('BBH'),
    F.col("row2.Regional_Head_Code").alias('Regional_Head_Code'),
    F.col("row2.Regional_Head_Name").alias('Regional_Head_Name'),
    F.col("row2.Center_Head_Name").alias('Center_Head_Name'),
    F.col("row2.Network_Type").alias('Network_Type'),
    F.col("row2.is_active").alias('is_active'),
    F.col("row2.file_id").alias('file_id')
)
    # --- tPostgresqlOutput tDBOutput_8 (output)
    _t = f"nivabupa_{env}_godseye_catalog.nivabupa_godseye_raw.{context.targettablename}"
    create_table_if_not_exists(df_out2.select(F.col("etl_load_date").alias("etl_load_date"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("From_Date").alias("From_Date"), F.col("To_Date").alias("To_Date"), F.col("Bank_Name").alias("Bank_Name"), F.col("Sub_Bank").alias("Sub_Bank"), F.col("Branch_Code").alias("Branch_Code"), F.col("Alpha_Code").alias("Alpha_Code"), F.col("Branch_Name").alias("Branch_Name"), F.col("Branch_Cat").alias("Branch_Cat"), F.col("Zone_Name").alias("Zone_Name"), F.col("Division_Name").alias("Division_Name"), F.col("City").alias("City"), F.col("State").alias("State"), F.col("Urban_Semi_Urban").alias("Urban_Semi_Urban"), F.col("Focus_Non_Focus").alias("Focus_Non_Focus"), F.col("RPM").alias("RPM"), F.col("Sr_RPMs").alias("Sr_RPMs"), F.col("Regional_Head_TPP").alias("Regional_Head_TPP"), F.col("BBH_Region").alias("BBH_Region"), F.col("Cluster").alias("Cluster"), F.col("Cluster_Head").alias("Cluster_Head"), F.col("Circle").alias("Circle"), F.col("Circle_Head").alias("Circle_Head"), F.col("Zonal_Head").alias("Zonal_Head"), F.col("Regional_Head").alias("Regional_Head"), F.col("BBH").alias("BBH"), F.col("Regional_Head_Code").alias("Regional_Head_Code"), F.col("Regional_Head_Name").alias("Regional_Head_Name"), F.col("Center_Head_Name").alias("Center_Head_Name"), F.col("Network_Type").alias("Network_Type"), F.col("is_active").alias("is_active"), F.col("file_id").alias("file_id")), _t)
    _res = write_delta(df_out2.select(F.col("etl_load_date").alias("etl_load_date"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("From_Date").alias("From_Date"), F.col("To_Date").alias("To_Date"), F.col("Bank_Name").alias("Bank_Name"), F.col("Sub_Bank").alias("Sub_Bank"), F.col("Branch_Code").alias("Branch_Code"), F.col("Alpha_Code").alias("Alpha_Code"), F.col("Branch_Name").alias("Branch_Name"), F.col("Branch_Cat").alias("Branch_Cat"), F.col("Zone_Name").alias("Zone_Name"), F.col("Division_Name").alias("Division_Name"), F.col("City").alias("City"), F.col("State").alias("State"), F.col("Urban_Semi_Urban").alias("Urban_Semi_Urban"), F.col("Focus_Non_Focus").alias("Focus_Non_Focus"), F.col("RPM").alias("RPM"), F.col("Sr_RPMs").alias("Sr_RPMs"), F.col("Regional_Head_TPP").alias("Regional_Head_TPP"), F.col("BBH_Region").alias("BBH_Region"), F.col("Cluster").alias("Cluster"), F.col("Cluster_Head").alias("Cluster_Head"), F.col("Circle").alias("Circle"), F.col("Circle_Head").alias("Circle_Head"), F.col("Zonal_Head").alias("Zonal_Head"), F.col("Regional_Head").alias("Regional_Head"), F.col("BBH").alias("BBH"), F.col("Regional_Head_Code").alias("Regional_Head_Code"), F.col("Regional_Head_Name").alias("Regional_Head_Name"), F.col("Center_Head_Name").alias("Center_Head_Name"), F.col("Network_Type").alias("Network_Type"), F.col("is_active").alias("is_active"), F.col("file_id").alias("file_id")), _t, 'UPDATE_OR_INSERT', keys=['id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- JDBCInput tDBInput_5 (godseye_source)
    # @@STUB:N855ff2d85e@@ non_delta_source: JDBCInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N855ff2d85e: JDBCInput tDBInput_5, see todo.json")
    # --- tMap tMap_4
    _m = df_row12.alias('row12')
    df_copyOfcopyOfout1_0_0 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.lit(jobName).alias('job_name'),
    F.col("row12.id").alias('id'),
    F.col("row12.created_at").alias('created_at'),
    F.col("row12.updated_at").alias('updated_at'),
    F.col("row12.From_Date").alias('From_Date'),
    F.col("row12.To_Date").alias('To_Date'),
    F.col("row12.Bank_Name").alias('Bank_Name'),
    F.col("row12.Sub_Bank").alias('Sub_Bank'),
    F.col("row12.Branch_Code").alias('Branch_Code'),
    F.col("row12.Alpha_Code").alias('Alpha_Code'),
    F.col("row12.Branch_Name").alias('Branch_Name'),
    F.col("row12.Branch_Cat").alias('Branch_Cat'),
    F.col("row12.Zone_Name").alias('Zone_Name'),
    F.col("row12.Division_Name").alias('Division_Name'),
    F.col("row12.City").alias('City'),
    F.col("row12.State").alias('State'),
    F.col("row12.Urban_Semi_Urban").alias('Urban_Semi_Urban'),
    F.col("row12.Focus_Non_Focus").alias('Focus_Non_Focus'),
    F.col("row12.RPM").alias('RPM'),
    F.col("row12.Sr_RPMs").alias('Sr_RPMs'),
    F.col("row12.Regional_Head_TPP").alias('Regional_Head_TPP'),
    F.col("row12.BBH_Region").alias('BBH_Region'),
    F.col("row12.Cluster").alias('Cluster'),
    F.col("row12.Cluster_Head").alias('Cluster_Head'),
    F.col("row12.Circle").alias('Circle'),
    F.col("row12.Circle_Head").alias('Circle_Head'),
    F.col("row12.Zonal_Head").alias('Zonal_Head'),
    F.col("row12.Regional_Head").alias('Regional_Head'),
    F.col("row12.BBH").alias('BBH'),
    F.col("row12.Regional_Head_Code").alias('Regional_Head_Code'),
    F.col("row12.Regional_Head_Name").alias('Regional_Head_Name'),
    F.col("row12.Center_Head_Name").alias('Center_Head_Name'),
    F.col("row12.Network_Type").alias('Network_Type'),
    F.col("row12.is_active").alias('is_active'),
    F.col("row12.file_id").alias('file_id')
)
    # --- tPostgresqlOutput tDBOutput_9 (output)
    _t = f"nivabupa_{env}_history_godseye_catalog.nivabupa_history_godseye_raw.{context.targethistorytablename}"
    create_table_if_not_exists(df_copyOfcopyOfout1_0_0.select(F.col("etl_load_date").alias("etl_load_date"), F.col("job_name").alias("job_name"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("From_Date").alias("From_Date"), F.col("To_Date").alias("To_Date"), F.col("Bank_Name").alias("Bank_Name"), F.col("Sub_Bank").alias("Sub_Bank"), F.col("Branch_Code").alias("Branch_Code"), F.col("Alpha_Code").alias("Alpha_Code"), F.col("Branch_Name").alias("Branch_Name"), F.col("Branch_Cat").alias("Branch_Cat"), F.col("Zone_Name").alias("Zone_Name"), F.col("Division_Name").alias("Division_Name"), F.col("City").alias("City"), F.col("State").alias("State"), F.col("Urban_Semi_Urban").alias("Urban_Semi_Urban"), F.col("Focus_Non_Focus").alias("Focus_Non_Focus"), F.col("RPM").alias("RPM"), F.col("Sr_RPMs").alias("Sr_RPMs"), F.col("Regional_Head_TPP").alias("Regional_Head_TPP"), F.col("BBH_Region").alias("BBH_Region"), F.col("Cluster").alias("Cluster"), F.col("Cluster_Head").alias("Cluster_Head"), F.col("Circle").alias("Circle"), F.col("Circle_Head").alias("Circle_Head"), F.col("Zonal_Head").alias("Zonal_Head"), F.col("Regional_Head").alias("Regional_Head"), F.col("BBH").alias("BBH"), F.col("Regional_Head_Code").alias("Regional_Head_Code"), F.col("Regional_Head_Name").alias("Regional_Head_Name"), F.col("Center_Head_Name").alias("Center_Head_Name"), F.col("Network_Type").alias("Network_Type"), F.col("is_active").alias("is_active"), F.col("file_id").alias("file_id")), _t)
    _res = write_delta(df_copyOfcopyOfout1_0_0.select(F.col("etl_load_date").alias("etl_load_date"), F.col("job_name").alias("job_name"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("From_Date").alias("From_Date"), F.col("To_Date").alias("To_Date"), F.col("Bank_Name").alias("Bank_Name"), F.col("Sub_Bank").alias("Sub_Bank"), F.col("Branch_Code").alias("Branch_Code"), F.col("Alpha_Code").alias("Alpha_Code"), F.col("Branch_Name").alias("Branch_Name"), F.col("Branch_Cat").alias("Branch_Cat"), F.col("Zone_Name").alias("Zone_Name"), F.col("Division_Name").alias("Division_Name"), F.col("City").alias("City"), F.col("State").alias("State"), F.col("Urban_Semi_Urban").alias("Urban_Semi_Urban"), F.col("Focus_Non_Focus").alias("Focus_Non_Focus"), F.col("RPM").alias("RPM"), F.col("Sr_RPMs").alias("Sr_RPMs"), F.col("Regional_Head_TPP").alias("Regional_Head_TPP"), F.col("BBH_Region").alias("BBH_Region"), F.col("Cluster").alias("Cluster"), F.col("Cluster_Head").alias("Cluster_Head"), F.col("Circle").alias("Circle"), F.col("Circle_Head").alias("Circle_Head"), F.col("Zonal_Head").alias("Zonal_Head"), F.col("Regional_Head").alias("Regional_Head"), F.col("BBH").alias("BBH"), F.col("Regional_Head_Code").alias("Regional_Head_Code"), F.col("Regional_Head_Name").alias("Regional_Head_Name"), F.col("Center_Head_Name").alias("Center_Head_Name"), F.col("Network_Type").alias("Network_Type"), F.col("is_active").alias("is_active"), F.col("file_id").alias("file_id")), _t, 'INSERT', keys=['id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- JDBCInput tDBInput_6 (godseye_source)
    # @@STUB:N0dcaae75e1@@ non_delta_source: JDBCInput is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N0dcaae75e1: JDBCInput tDBInput_6, see todo.json")
    # --- tMap tMap_5
    _m = df_row8.alias('row8')
    df_copyOfcopyOfcopyOfout1_0_0 = _m.select(
    getCurrentDate().alias('etl_load_date'),
    F.lit(jobName).alias('job_name'),
    F.col("row8.id").alias('id'),
    F.col("row8.created_at").alias('created_at'),
    F.col("row8.updated_at").alias('updated_at'),
    F.col("row8.From_Date").alias('From_Date'),
    F.col("row8.To_Date").alias('To_Date'),
    F.col("row8.Bank_Name").alias('Bank_Name'),
    F.col("row8.Sub_Bank").alias('Sub_Bank'),
    F.col("row8.Branch_Code").alias('Branch_Code'),
    F.col("row8.Alpha_Code").alias('Alpha_Code'),
    F.col("row8.Branch_Name").alias('Branch_Name'),
    F.col("row8.Branch_Cat").alias('Branch_Cat'),
    F.col("row8.Zone_Name").alias('Zone_Name'),
    F.col("row8.Division_Name").alias('Division_Name'),
    F.col("row8.City").alias('City'),
    F.col("row8.State").alias('State'),
    F.col("row8.Urban_Semi_Urban").alias('Urban_Semi_Urban'),
    F.col("row8.Focus_Non_Focus").alias('Focus_Non_Focus'),
    F.col("row8.RPM").alias('RPM'),
    F.col("row8.Sr_RPMs").alias('Sr_RPMs'),
    F.col("row8.Regional_Head_TPP").alias('Regional_Head_TPP'),
    F.col("row8.BBH_Region").alias('BBH_Region'),
    F.col("row8.Cluster").alias('Cluster'),
    F.col("row8.Cluster_Head").alias('Cluster_Head'),
    F.col("row8.Circle").alias('Circle'),
    F.col("row8.Circle_Head").alias('Circle_Head'),
    F.col("row8.Zonal_Head").alias('Zonal_Head'),
    F.col("row8.Regional_Head").alias('Regional_Head'),
    F.col("row8.BBH").alias('BBH'),
    F.col("row8.Regional_Head_Code").alias('Regional_Head_Code'),
    F.col("row8.Regional_Head_Name").alias('Regional_Head_Name'),
    F.col("row8.Center_Head_Name").alias('Center_Head_Name'),
    F.col("row8.Network_Type").alias('Network_Type'),
    F.col("row8.is_active").alias('is_active'),
    F.col("row8.file_id").alias('file_id')
)
    # --- tPostgresqlOutput tDBOutput_10 (output)
    _t = f"nivabupa_{env}_history_godseye_catalog.nivabupa_history_godseye_raw.{context.targethistorytablename}"
    create_table_if_not_exists(df_copyOfcopyOfcopyOfout1_0_0.select(F.col("etl_load_date").alias("etl_load_date"), F.col("job_name").alias("job_name"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("From_Date").alias("From_Date"), F.col("To_Date").alias("To_Date"), F.col("Bank_Name").alias("Bank_Name"), F.col("Sub_Bank").alias("Sub_Bank"), F.col("Branch_Code").alias("Branch_Code"), F.col("Alpha_Code").alias("Alpha_Code"), F.col("Branch_Name").alias("Branch_Name"), F.col("Branch_Cat").alias("Branch_Cat"), F.col("Zone_Name").alias("Zone_Name"), F.col("Division_Name").alias("Division_Name"), F.col("City").alias("City"), F.col("State").alias("State"), F.col("Urban_Semi_Urban").alias("Urban_Semi_Urban"), F.col("Focus_Non_Focus").alias("Focus_Non_Focus"), F.col("RPM").alias("RPM"), F.col("Sr_RPMs").alias("Sr_RPMs"), F.col("Regional_Head_TPP").alias("Regional_Head_TPP"), F.col("BBH_Region").alias("BBH_Region"), F.col("Cluster").alias("Cluster"), F.col("Cluster_Head").alias("Cluster_Head"), F.col("Circle").alias("Circle"), F.col("Circle_Head").alias("Circle_Head"), F.col("Zonal_Head").alias("Zonal_Head"), F.col("Regional_Head").alias("Regional_Head"), F.col("BBH").alias("BBH"), F.col("Regional_Head_Code").alias("Regional_Head_Code"), F.col("Regional_Head_Name").alias("Regional_Head_Name"), F.col("Center_Head_Name").alias("Center_Head_Name"), F.col("Network_Type").alias("Network_Type"), F.col("is_active").alias("is_active"), F.col("file_id").alias("file_id")), _t)
    _res = write_delta(df_copyOfcopyOfcopyOfout1_0_0.select(F.col("etl_load_date").alias("etl_load_date"), F.col("job_name").alias("job_name"), F.col("id").alias("id"), F.col("created_at").alias("created_at"), F.col("updated_at").alias("updated_at"), F.col("From_Date").alias("From_Date"), F.col("To_Date").alias("To_Date"), F.col("Bank_Name").alias("Bank_Name"), F.col("Sub_Bank").alias("Sub_Bank"), F.col("Branch_Code").alias("Branch_Code"), F.col("Alpha_Code").alias("Alpha_Code"), F.col("Branch_Name").alias("Branch_Name"), F.col("Branch_Cat").alias("Branch_Cat"), F.col("Zone_Name").alias("Zone_Name"), F.col("Division_Name").alias("Division_Name"), F.col("City").alias("City"), F.col("State").alias("State"), F.col("Urban_Semi_Urban").alias("Urban_Semi_Urban"), F.col("Focus_Non_Focus").alias("Focus_Non_Focus"), F.col("RPM").alias("RPM"), F.col("Sr_RPMs").alias("Sr_RPMs"), F.col("Regional_Head_TPP").alias("Regional_Head_TPP"), F.col("BBH_Region").alias("BBH_Region"), F.col("Cluster").alias("Cluster"), F.col("Cluster_Head").alias("Cluster_Head"), F.col("Circle").alias("Circle"), F.col("Circle_Head").alias("Circle_Head"), F.col("Zonal_Head").alias("Zonal_Head"), F.col("Regional_Head").alias("Regional_Head"), F.col("BBH").alias("BBH"), F.col("Regional_Head_Code").alias("Regional_Head_Code"), F.col("Regional_Head_Name").alias("Regional_Head_Name"), F.col("Center_Head_Name").alias("Center_Head_Name"), F.col("Network_Type").alias("Network_Type"), F.col("is_active").alias("is_active"), F.col("file_id").alias("file_id")), _t, 'INSERT', keys=['id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_target2)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_13()  # COMPONENT_ERROR tDBConnection_1 -> tJava_13
        raise
    sj_tDBConnection_5()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_5

def sj_tDBConnection_5():
    """Talend subjob starting at tDBConnection_5."""
    globalMap["__current_component"] = 'tDBConnection_5'
    # --- tPostgresqlConnection tDBConnection_5 (log_db)
    # tPostgresqlConnection tDBConnection_5: nothing to do on Databricks (Delta, no connections)
    pass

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
