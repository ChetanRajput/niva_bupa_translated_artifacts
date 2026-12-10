# Databricks notebook source
# Translated from Talend job claims_registartion_maximus 0.64 (claims_registartion_main/process/claims_registartion_maximus_0.64.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'claims_registartion_maximus'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'config_file_path': 'String',
 'dbclass': 'String',
 'dbdriver': 'String',
 'dbusername': 'String',
 'javaurl': 'String',
 'last_load_date': 'String',
 'saltkey': 'String',
 'secretkey': 'String',
 'proceed_flag': 'Boolean',
 'last_load_date_control_lookup': 'String',
 'last_load_date_control_main': 'String',
 'where': 'String',
 'lookup_table_data_change': 'Boolean',
 'endloop': 'Boolean',
 'endtime': 'Date',
 'limit': 'Integer',
 'offset': 'Long',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'max_rejection_id': 'Integer',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbmainschema2': 'String',
 'targetdbmainschema3': 'String',
 'targetdbmainschema4': 'String',
 'targetdbport': 'String',
 'targetdbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'toemail': 'String',
 'targetjavaurl1': 'String',
 'targetdbserver1': 'String',
 'targetdbport1': 'String',
 'targetdbdatabase1': 'String',
 'targetdbmainschema1': 'String',
 'targetdbusername1': 'String',
 'targetdblogschema1': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'MAXIMUS',
 'source_table_name': None,
 'table_name': None,
 'target_table_name': 'claims_registrations',
 'config_file_path': None,
 'dbclass': None,
 'dbdriver': None,
 'dbusername': None,
 'javaurl': None,
 'last_load_date': None,
 'saltkey': None,
 'secretkey': None,
 'proceed_flag': None,
 'last_load_date_control_lookup': None,
 'last_load_date_control_main': None,
 'where': None,
 'lookup_table_data_change': None,
 'endloop': None,
 'endtime': None,
 'limit': None,
 'offset': None,
 'source_system2': None,
 'sourcedbmainschema2': None,
 'dayscount': None,
 'enddateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'max_rejection_id': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_claims',
 'targetdbmainschema2': None,
 'targetdbmainschema3': None,
 'targetdbmainschema4': None,
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'targetjavaurl1': None,
 'targetdbserver1': None,
 'targetdbport1': None,
 'targetdbdatabase1': None,
 'targetdbmainschema1': None,
 'targetdbusername1': None,
 'targetdblogschema1': None,
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword1 = get_secret(dbutils, 'targetdbpassword1', env)  # enable if a non-Delta source needs it

# COMMAND ----------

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
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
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
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_3 -> tFixedFlowInput_3
    sj_tJava_13()  # SUBJOB_OK tJava_3 -> tJava_13

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_1_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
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
    sj_tJava_9()  # SUBJOB_OK tJava_5 -> tJava_9

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')
    sj_tSetGlobalVar_1()  # SUBJOB_OK tSetGlobalVar_2 -> tSetGlobalVar_1

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_7 -> tDBInput_3
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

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
    globalMap['recordCount'] = int('0')
    context.source_table_name = 'CL_CLM_TXN_VOU'
    context.proceed_flag = False
    context.lookup_table_data_change = False
    globalMap['tDBOutput_5_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_INSERTED'] = int('0')
    globalMap['rejectionCount'] = int('0')
    context.limit = 1000
    context.offset = jint(0)
    context.max_rejection_id = 0
    sj_tDBConnection_1()  # COMPONENT_OK tJava_10 -> tDBConnection_1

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
    sj_tDBConnection_4()  # COMPONENT_OK tDBConnection_3 -> tDBConnection_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass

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
    sj_tDBClose_3()  # COMPONENT_OK tDBClose_2 -> tDBClose_3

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

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_7()  # COMPONENT_OK tJava_13 -> tDBInput_7
    sj_tJava_2()  # SUBJOB_OK tJava_13 -> tJava_2

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (rejected_records)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row5 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
"""), ['max_id'])
    df_row5 = talend_schema(df_row5, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_3 (max_rejection_id)
    _rows_out = []
    for _r in df_row5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row5 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['rejectionCount'] = globalMap.get('tDBOutput_5_NB_LINE_INSERTED')
    if (globalMap.get('rejectionCount') > 0):  # RunIf tSetGlobalVar_1 -> tJava_1
        sj_tJava_1()

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    globalMap['message_rej'] = jconcat(jconcat(jconcat(jconcat('Number of rejected records for table: ', context.target_table_name), ' is :'), globalMap.get('rejectionCount')), '\n\nKindly check rejected_records table for further details.')
    sj_tSendMail_4()  # COMPONENT_OK tJava_1 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Data Quality Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Talend Job has found duplicate records in source. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>'), globalMap.get('message_rej')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_1
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row4 = by_position(read_sql(f"""
SELECT
  `DB_DISABILITY`.`DIS_CODE`,
  `DB_DISABILITY`.`EDESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
"""), ['DIS_CODE', 'EDESC'])
    df_row4 = talend_schema(df_row4, [('DIS_CODE', 'String'), ('EDESC', 'String')])
    # --- tPostgresqlInput tDBInput_10
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_DB_DISABILITY = by_position(read_sql(f"""
SELECT
  `DB_DISABILITY`.`DIS_CODE`,
  `DB_DISABILITY`.`EDESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
"""), ['DIS_CODE', 'EDESC'])
    df_DB_DISABILITY = talend_schema(df_DB_DISABILITY, [('DIS_CODE', 'String'), ('EDESC', 'String')])
    # --- tPostgresqlInput tDBInput_2
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  `DB_DISABILITY`.`DIS_CODE`,
  `DB_DISABILITY`.`EDESC`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
"""), ['DIS_CODE', 'EDESC'])
    df_row7 = talend_schema(df_row7, [('DIS_CODE', 'String'), ('EDESC', 'String')])
    # --- tPostgresqlInput tDBInput_3
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_CL_CLM_TXN_VOU = by_position(read_sql(f"""
SELECT
  a.`VOU_NO`,
  a.`PROV_CODE`,
  a.`PATIENT_NO`,
  a.`CLAIM_TYPE`,
  a.`LINE_OF_TREATMENT`,
  a.`ADM_DATE`,
  a.`DIAG_NOTE`,
  a.`PCSCODE1` AS pcscode1,
  a.`CONT_NO`,
  a.`MBR_NO`,
  a.`MAIN_CLAIM_NO`,
  a.`DIAG_CODE`,
  a.`DIAG_CODE2`,
  a.`DIAG_CODE3`,
  a.`PROC_CODE`,
  a.`PROC_CODE2`,
  a.`REPLICATIONDATETIME`,
  a.`PREAUTH_ID`,
  a.`CRT_DATE`,
  a.`UPD_DATE`,
  CAST(b.`CALL_ID` AS STRING) AS `CALL_ID`,
  b.`PATIENT_NAME`,
  a.`SUBMIT_BY`,
  CAST(a.`BATCH_ID` AS STRING) AS `BATCH_ID`,
  a.`RCV_DATE`,
  a.`NOTES` AS claim_note,
  a.`DSC_DATE` AS discharge_date,
  a.`APPROVER` AS claim_approver,
  fi.`INTIMATION_DATE` AS investigation_start_date,
  fi.`REPORT_SHARING_DATE` AS investigation_end_date,
  am.`AGENCY_NAME` AS investigator_name,
  fi.`FRAUD_STATUS` AS fraud_status,
  a.`PREPOST_IND` AS pre_post_indicator,
  CASE WHEN wn.`AV_SI` IS NULL THEN wt.`AV_SI` ELSE wn.`AV_SI` END AS av_si,
  a.`FIRST_DIAG_DATE` AS first_diagnosis_date,
  a.`PROC_CODE` AS procedure_code,
  a.`PROC_CODE2` AS procedure_code2,
  a.`TD_NAME` AS treatment_doctor_name,
  a.`ACTUAL_ROOM_TYPE` AS actual_room_type,
  a.`PCSCODE2` AS pcscode2
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_TXN_VOU AS a
LEFT JOIN (
  SELECT
    `CONT_NO`,
    `MBR_NO`,
    `CONT_YYMM`,
    MAX(`CALL_ID`) AS `CALL_ID`,
    `PATIENT_NAME`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CT_CALL
  GROUP BY
    `CONT_NO`,
    `MBR_NO`,
    `CONT_YYMM`,
    `PATIENT_NAME`
) AS b
  ON a.`CONT_NO` = b.`CONT_NO`
  AND a.`MBR_NO` = b.`MBR_NO`
  AND a.`CRT_DATE` >= TO_DATE(b.`CONT_YYMM` || '01', 'yyyyMMdd')
  AND a.`CRT_DATE` < TO_DATE(b.`CONT_YYMM` || '01', 'yyyyMMdd') + INTERVAL '1' YEAR
LEFT JOIN (
  SELECT
    MIN(`INTIMATION_DATE`) AS `INTIMATION_DATE`,
    MAX(`REPORT_SHARING_DATE`) AS `REPORT_SHARING_DATE`,
    MAX(`FRAUD_STATUS`) AS `FRAUD_STATUS`,
    MAX(`ASSIGN_TO`) AS `ASSIGN_TO`,
    `VOU_NO`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.FI_FRA_IND_DETAIL
  GROUP BY
    `VOU_NO`
) AS fi
  ON CAST(a.`VOU_NO` AS STRING) = CAST(fi.`VOU_NO` AS STRING)
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.FI_AGENCY_MASTER AS am
  ON TRIM(CAST(fi.`ASSIGN_TO` AS STRING)) = TRIM(CAST(am.`AGENCY_ID` AS STRING))
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_TRACKER_WRK_NEW AS wn
  ON wn.`VOU_NO` = a.`VOU_NO`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_TRACKER_WRK_TOTAL AS wt
  ON wt.`VOU_NO` = a.`VOU_NO`
"""), ['VOU_NO', 'PROV_CODE', 'PATIENT_NO', 'CLAIM_TYPE', 'LINE_OF_TREATMENT', 'ADM_DATE', 'DIAG_NOTE', 'pcscode1', 'CONT_NO', 'MBR_NO', 'MAIN_CLAIM_NO', 'DIAG_CODE', 'DIAG_CODE2', 'DIAG_CODE3', 'PROC_CODE', 'PROC_CODE2', 'REPLICATIONDATETIME', 'PREAUTH_ID', 'CRT_DATE', 'UPD_DATE', 'CALL_ID', 'PATIENT_NAME', 'SUBMIT_BY', 'BATCH_ID', 'RCV_DATE', 'claim_note', 'discharge_date', 'claim_approver', 'investigation_start_date', 'investigation_end_date', 'investigator_name', 'fraud_status', 'pre_post_indicator', 'av_si', 'first_diagnosis_date', 'procedure_code', 'procedure_code2', 'treatment_doctor_name', 'actual_room_type', 'pcscode2'])
    df_CL_CLM_TXN_VOU = talend_schema(df_CL_CLM_TXN_VOU, [('VOU_NO', 'String'), ('PROV_CODE', 'String'), ('PATIENT_NO', 'String'), ('CLAIM_TYPE', 'String'), ('LINE_OF_TREATMENT', 'String'), ('ADM_DATE', 'Date'), ('DIAG_NOTE', 'String'), ('pcscode1', 'String'), ('CONT_NO', 'String'), ('MBR_NO', 'String'), ('MAIN_CLAIM_NO', 'String'), ('DIAG_CODE', 'String'), ('DIAG_CODE2', 'String'), ('DIAG_CODE3', 'String'), ('PROC_CODE', 'String'), ('PROC_CODE2', 'String'), ('REPLICATIONDATETIME', 'Date'), ('PREAUTH_ID', 'BigDecimal'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('CALL_ID', 'String'), ('PATIENT_NAME', 'String'), ('SUBMIT_BY', 'String'), ('BATCH_ID', 'String'), ('RCV_DATE', 'Date'), ('claim_note', 'String'), ('discharge_date', 'Date'), ('claim_approver', 'String'), ('investigation_start_date', 'Date'), ('investigation_end_date', 'Date'), ('investigator_name', 'String'), ('fraud_status', 'String'), ('pre_post_indicator', 'String'), ('av_si', 'String'), ('first_diagnosis_date', 'Date'), ('procedure_code', 'String'), ('procedure_code2', 'String'), ('treatment_doctor_name', 'String'), ('actual_room_type', 'String'), ('pcscode2', 'String')])
    # --- tPostgresqlInput tDBInput_4 (online_claim_id)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  `M_CLAIM_ID` AS claim_id,
  MAX(`W_CLM_WEBSITE_UNIQUE_ID`) AS online_claim_id,
  b.`WDMS_WORKITEM_ID` AS workitem_id
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_CLM_EXT_TABLE AS a
JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLM_WDMS_WORKITEM_MAPPING AS b
  ON a.`W_CLM_WINAME` = b.`WDMS_WORKITEM_ID`
WHERE
  LENGTH(COALESCE(`W_CLM_WEBSITE_UNIQUE_ID`, '')) > 1
  AND `W_CLM_WEBSITE_UNIQUE_ID` NOT LIKE (
    'WEBCLAIM_%'
  )
  AND `W_CLM_SOURCE` IN ('Website', 'Mobile')
GROUP BY
  `M_CLAIM_ID`,
  b.`WDMS_WORKITEM_ID`
"""), ['claim_id', 'online_claim_id', 'workitem_id'])
    df_row8 = talend_schema(df_row8, [('claim_id', 'String'), ('online_claim_id', 'String'), ('workitem_id', 'String')])
    # --- tPostgresqlInput tDBInput_5
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_CA_PREAUTH_EPISODE = by_position(read_sql(f"""
SELECT
  `CA_PREAUTH_EPISODE`.`PREAUTH_ID`,
  `CA_PREAUTH_EPISODE`.`DISCHARGE_DATE`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_EPISODE
"""), ['PREAUTH_ID', 'DISCHARGE_DATE'])
    df_CA_PREAUTH_EPISODE = talend_schema(df_CA_PREAUTH_EPISODE, [('PREAUTH_ID', 'BigDecimal'), ('DISCHARGE_DATE', 'Date')])
    # --- tPostgresqlInput tDBInput_8
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_CL_CLAIM_TRACKER = by_position(read_sql(f"""
SELECT
  `CL_CLAIM_TRACKER`.`VOU_NO`,
  `CL_CLAIM_TRACKER`.`CLAIMED_AMOUNT`,
  `CL_CLAIM_TRACKER`.`CLAIM_INTIMATION_DATE`,
  `CL_CLAIM_TRACKER`.`REOPEN_STATUS` AS reopen_status,
  CLMREPSTAT.`EDESC` AS reopen_status_desc,
  `CHEQUE_DISPATCH_DATE` AS cheque_dispatch_date,
  `CHEQUE_HANDOVER_DATE` AS cheque_handover_date,
  `DOC_RECEPT_DATE` AS doc_received_date,
  `COMP_DOC_RECEPT_DATE` AS comp_doc_received_date,
  `CLAIM_PUTUP_DATE` AS claim_putup_date,
  `FINAL_RESPONSE_DATE` AS debit_date,
  `REOPENING_DATE` AS reopen_date,
  `DECISION_AFTERREOPEN_DATE` AS decision_date_after_reopen,
  `PAID_AMT_AFTERREOPEN` AS paid_amount_after_reopening,
  `ACK_SENT_DATE` AS acknowledge_date,
  `PAYMENT_AFTERREOPEN_DATE` AS payment_after_reopen_date,
  `APP_AMT_AFTERREOPEN` AS approved_amt_after_reopen,
  `FINAL_RESPONSE_DATE` AS debit_note_submission,
  `CLAIM_PUTUP_DATE` AS debit_note_number,
  `CL_CLAIM_TRACKER`.`PAST_MED_HIST` AS past_medical_history
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CL_CLAIM_TRACKER
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS CLMREPSTAT
  ON CLMREPSTAT.`SYS_TYPE` = 'CLAIM_REOPEN_STATUS'
  AND TRIM(CLMREPSTAT.`SYS_CODE`) = TRIM(`CL_CLAIM_TRACKER`.`REOPEN_STATUS`)
"""), ['VOU_NO', 'CLAIMED_AMOUNT', 'CLAIM_INTIMATION_DATE', 'reopen_status', 'reopen_status_desc', 'cheque_dispatch_date', 'cheque_handover_date', 'doc_received_date', 'comp_doc_received_date', 'claim_putup_date', 'debit_date', 'reopen_date', 'decision_date_after_reopen', 'paid_amount_after_reopening', 'acknowledge_date', 'payment_after_reopen_date', 'approved_amt_after_reopen', 'debit_note_submission', 'debit_note_number', 'past_medical_history'])
    df_CL_CLAIM_TRACKER = talend_schema(df_CL_CLAIM_TRACKER, [('VOU_NO', 'BigDecimal'), ('CLAIMED_AMOUNT', 'String'), ('CLAIM_INTIMATION_DATE', 'Date'), ('reopen_status', 'String'), ('reopen_status_desc', 'String'), ('cheque_dispatch_date', 'Date'), ('cheque_handover_date', 'Date'), ('doc_received_date', 'Date'), ('comp_doc_received_date', 'Date'), ('claim_putup_date', 'String'), ('debit_date', 'Date'), ('reopen_date', 'Date'), ('decision_date_after_reopen', 'Date'), ('paid_amount_after_reopening', 'String'), ('acknowledge_date', 'Date'), ('payment_after_reopen_date', 'Date'), ('approved_amt_after_reopen', 'String'), ('debit_note_submission', 'Date'), ('debit_note_number', 'String'), ('past_medical_history', 'String')])
    # --- tMap tMap_1
    _m = df_CL_CLM_TXN_VOU.alias('CL_CLM_TXN_VOU')
    _lk = df_CA_PREAUTH_EPISODE.alias('CA_PREAUTH_EPISODE')
    _lk = dedupe_lookup(_lk, ['PREAUTH_ID'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (safeBigDecimal(F.col("CL_CLM_TXN_VOU.PREAUTH_ID"))).eqNullSafe(F.col("CA_PREAUTH_EPISODE.PREAUTH_ID")), 'left')
    _lk = df_CL_CLAIM_TRACKER.alias('CL_CLAIM_TRACKER')
    _lk = dedupe_lookup(_lk, ['VOU_NO'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (safeBigDecimal(F.col("CL_CLM_TXN_VOU.VOU_NO"))).eqNullSafe(F.col("CL_CLAIM_TRACKER.VOU_NO")), 'left')
    _lk = df_DB_DISABILITY.alias('DB_DISABILITY')
    _lk = dedupe_lookup(_lk, ['DIS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("CL_CLM_TXN_VOU.DIAG_CODE")).eqNullSafe(F.col("DB_DISABILITY.DIS_CODE")), 'left')
    _lk = df_row4.alias('row4')
    _lk = dedupe_lookup(_lk, ['DIS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("CL_CLM_TXN_VOU.procedure_code")).eqNullSafe(F.col("row4.DIS_CODE")), 'left')
    _lk = df_row7.alias('row7')
    _lk = dedupe_lookup(_lk, ['DIS_CODE'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("CL_CLM_TXN_VOU.procedure_code2")).eqNullSafe(F.col("row7.DIS_CODE")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['claim_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("CL_CLM_TXN_VOU.VOU_NO")).eqNullSafe(F.col("row8.claim_id")), 'left')
    # output out1 is not connected
    df_target = _m.select(
    F.col("CL_CLM_TXN_VOU.VOU_NO").alias('claim_id'),
    F.col("CL_CLM_TXN_VOU.PROV_CODE").alias('provider_id'),
    F.col("CL_CLM_TXN_VOU.PATIENT_NO").alias('patient_id'),
    F.col("CL_CLM_TXN_VOU.PATIENT_NAME").alias('patient_name'),
    F.col("CL_CLM_TXN_VOU.CLAIM_TYPE").alias('claim_type'),
    F.col("CL_CLM_TXN_VOU.LINE_OF_TREATMENT").alias('treatment_type'),
    F.col("CL_CLAIM_TRACKER.CLAIM_INTIMATION_DATE").alias('claim_intimation_date'),
    F.col("CL_CLM_TXN_VOU.ADM_DATE").alias('admission_date'),
    F.col("CA_PREAUTH_EPISODE.DISCHARGE_DATE").alias('proposed_discharge_date'),
    F.when((LEN(F.col("CL_CLM_TXN_VOU.DIAG_NOTE")) > F.lit(500)), LEFT(F.col("CL_CLM_TXN_VOU.DIAG_NOTE"), 499)).otherwise(F.col("CL_CLM_TXN_VOU.DIAG_NOTE")).alias('primary_disease_condition'),
    F.col("DB_DISABILITY.EDESC").alias('icd_description'),
    safeBigDecimal(F.col("CL_CLAIM_TRACKER.CLAIMED_AMOUNT")).alias('claimed_amount'),
    F.col("CL_CLM_TXN_VOU.CONT_NO").alias('cont_no'),
    F.col("CL_CLM_TXN_VOU.PREAUTH_ID").cast("string").alias('preauth_id'),
    F.col("CL_CLM_TXN_VOU.SUBMIT_BY").alias('cashless_flag'),
    F.lit(None).alias('lob'),
    F.col("CL_CLM_TXN_VOU.MAIN_CLAIM_NO").alias('main_claim_number'),
    F.col("CL_CLM_TXN_VOU.DIAG_CODE").alias('primary_disease_condition_code_icd'),
    F.col("CL_CLM_TXN_VOU.DIAG_CODE2").alias('secondary_disease_condition_code_icd'),
    F.col("CL_CLM_TXN_VOU.DIAG_CODE3").alias('tertiary_disease_condition_code_icd'),
    F.col("CL_CLM_TXN_VOU.PROC_CODE").alias('primary_procedure_code'),
    F.col("CL_CLM_TXN_VOU.PROC_CODE2").alias('secondary_procedure_code'),
    F.col("CL_CLM_TXN_VOU.CALL_ID").alias('sr_number'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('No').alias('deletion_status'),
    F.col("CL_CLM_TXN_VOU.REPLICATIONDATETIME").alias('replicationdatetime'),
    F.col("CL_CLM_TXN_VOU.MBR_NO").alias('mbr_no'),
    F.col("CL_CLM_TXN_VOU.CRT_DATE").alias('create_datetime_src'),
    F.col("CL_CLM_TXN_VOU.UPD_DATE").alias('upd_datetime_src'),
    F.lit(context.source_system).alias('source_application'),
    F.col("CL_CLM_TXN_VOU.BATCH_ID").alias('batch_id'),
    F.col("CL_CLM_TXN_VOU.RCV_DATE").alias('claim_reported_date'),
    F.col("CL_CLM_TXN_VOU.claim_note").alias('claim_note'),
    F.col("CL_CLAIM_TRACKER.reopen_status").alias('reopen_status'),
    F.col("CL_CLAIM_TRACKER.reopen_status_desc").alias('reopen_status_desc'),
    F.col("CL_CLAIM_TRACKER.cheque_dispatch_date").alias('cheque_dispatch_date'),
    F.col("CL_CLAIM_TRACKER.cheque_handover_date").alias('cheque_handover_date'),
    F.col("CL_CLAIM_TRACKER.doc_received_date").alias('doc_received_date'),
    F.col("CL_CLAIM_TRACKER.comp_doc_received_date").alias('comp_doc_received_date'),
    safeBigDecimal(F.col("CL_CLAIM_TRACKER.claim_putup_date")).alias('claim_putup_date'),
    F.col("CL_CLAIM_TRACKER.debit_date").alias('debit_date'),
    F.col("CL_CLAIM_TRACKER.reopen_date").alias('reopen_date'),
    F.col("CL_CLAIM_TRACKER.decision_date_after_reopen").alias('decision_date_after_reopen'),
    safeBigDecimal(F.col("CL_CLAIM_TRACKER.paid_amount_after_reopening")).alias('paid_amount_after_reopening'),
    F.col("CL_CLAIM_TRACKER.acknowledge_date").alias('acknowledge_date'),
    F.col("CL_CLAIM_TRACKER.payment_after_reopen_date").alias('payment_after_reopen_date'),
    safeBigDecimal(F.col("CL_CLAIM_TRACKER.approved_amt_after_reopen")).alias('approved_amt_after_reopen'),
    F.col("CL_CLAIM_TRACKER.debit_note_submission").alias('debit_note_submission'),
    safeBigDecimal(F.col("CL_CLAIM_TRACKER.debit_note_number")).alias('debit_note_number'),
    F.col("CL_CLM_TXN_VOU.discharge_date").alias('discharge_date'),
    F.col("CL_CLM_TXN_VOU.claim_approver").alias('claim_approver'),
    F.col("CL_CLM_TXN_VOU.investigation_start_date").alias('investigation_start_date'),
    F.col("CL_CLM_TXN_VOU.investigation_end_date").alias('investigation_end_date'),
    F.col("CL_CLM_TXN_VOU.investigator_name").alias('investigator_name'),
    F.col("CL_CLM_TXN_VOU.fraud_status").alias('fraud_status'),
    F.col("CL_CLM_TXN_VOU.pre_post_indicator").alias('pre_post_indicator'),
    safeBigDecimal(F.col("CL_CLM_TXN_VOU.av_si")).alias('av_si'),
    F.col("CL_CLM_TXN_VOU.first_diagnosis_date").alias('first_diagnosis_date'),
    F.col("CL_CLM_TXN_VOU.procedure_code").alias('procedure_code'),
    F.col("CL_CLM_TXN_VOU.procedure_code2").alias('procedure_code2'),
    F.col("CL_CLAIM_TRACKER.past_medical_history").alias('past_medical_history'),
    F.col("row4.EDESC").alias('procedure_description'),
    F.col("row7.EDESC").alias('procedure_description2'),
    F.col("row8.online_claim_id").alias('online_claim_id'),
    F.col("row8.workitem_id").alias('workitem_id'),
    F.col("CL_CLM_TXN_VOU.treatment_doctor_name").alias('treatment_doctor_name'),
    F.col("CL_CLM_TXN_VOU.actual_room_type").alias('actual_room_type'),
    F.col("CL_CLM_TXN_VOU.pcscode1").alias('pcscode1'),
    F.col("CL_CLM_TXN_VOU.pcscode2").alias('pcscode2')
)
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_target, ['claim_id', 'source_application'], case_sensitive=False)
    df_row1 = _uniq
    df_row2 = _dups
    # --- tPostgresqlOutput tDBOutput_10
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row1.select(F.col("claim_id").alias("claim_id"), F.col("provider_id").alias("provider_id"), F.col("patient_id").alias("patient_id"), F.col("patient_name").alias("patient_name"), F.col("claim_type").alias("claim_type"), F.col("treatment_type").alias("treatment_type"), F.col("claim_intimation_date").alias("claim_intimation_date"), F.col("admission_date").alias("admission_date"), F.col("proposed_discharge_date").alias("proposed_discharge_date"), F.col("primary_disease_condition").alias("primary_disease_condition"), F.col("icd_description").alias("icd_description"), F.col("claimed_amount").alias("claimed_amount"), F.col("cont_no").alias("cont_no"), F.col("preauth_id").alias("preauth_id"), F.col("cashless_flag").alias("cashless_flag"), F.col("lob").alias("lob"), F.col("main_claim_number").alias("main_claim_number"), F.col("primary_disease_condition_code_icd").alias("primary_disease_condition_code_icd"), F.col("secondary_disease_condition_code_icd").alias("secondary_disease_condition_code_icd"), F.col("tertiary_disease_condition_code_icd").alias("tertiary_disease_condition_code_icd"), F.col("primary_procedure_code").alias("primary_procedure_code"), F.col("secondary_procedure_code").alias("secondary_procedure_code"), F.col("sr_number").alias("sr_number"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("mbr_no").alias("mbr_no"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("source_application").alias("source_application"), F.col("batch_id").alias("batch_id"), F.col("claim_reported_date").alias("claim_reported_date"), F.col("claim_note").alias("claim_note"), F.col("reopen_status").alias("reopen_status"), F.col("reopen_status_desc").alias("reopen_status_desc"), F.col("cheque_dispatch_date").alias("cheque_dispatch_date"), F.col("cheque_handover_date").alias("cheque_handover_date"), F.col("doc_received_date").alias("doc_received_date"), F.col("comp_doc_received_date").alias("comp_doc_received_date"), F.col("claim_putup_date").alias("claim_putup_date"), F.col("debit_date").alias("debit_date"), F.col("reopen_date").alias("reopen_date"), F.col("decision_date_after_reopen").alias("decision_date_after_reopen"), F.col("paid_amount_after_reopening").alias("paid_amount_after_reopening"), F.col("acknowledge_date").alias("acknowledge_date"), F.col("payment_after_reopen_date").alias("payment_after_reopen_date"), F.col("approved_amt_after_reopen").alias("approved_amt_after_reopen"), F.col("debit_note_submission").alias("debit_note_submission"), F.col("debit_note_number").alias("debit_note_number"), F.col("discharge_date").alias("discharge_date"), F.col("claim_approver").alias("claim_approver"), F.col("investigation_start_date").alias("investigation_start_date"), F.col("investigation_end_date").alias("investigation_end_date"), F.col("investigator_name").alias("investigator_name"), F.col("fraud_status").alias("fraud_status"), F.col("pre_post_indicator").alias("pre_post_indicator"), F.col("av_si").alias("av_si"), F.col("first_diagnosis_date").alias("first_diagnosis_date"), F.col("procedure_code").alias("procedure_code"), F.col("procedure_code2").alias("procedure_code2"), F.col("past_medical_history").alias("past_medical_history"), F.col("procedure_description").alias("procedure_description"), F.col("procedure_description2").alias("procedure_description2"), F.col("online_claim_id").alias("online_claim_id"), F.col("workitem_id").alias("workitem_id"), F.col("treatment_doctor_name").alias("treatment_doctor_name"), F.col("actual_room_type").alias("actual_room_type"), F.col("pcscode1").alias("pcscode1"), F.col("pcscode2").alias("pcscode2")), _t, 'INSERT', keys=['claim_id', 'source_application'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tMap tMap_4
    _m = df_row2.alias('row2')
    df_rej_uniq_full = _m.select(
    sequence_col('s1', (context.max_rejection_id + 1), 1).alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.lit('claim_id ').alias('source_field'),
    concat_java(concat_java(concat_java(concat_java(F.lit('{"claim_id":"'), F.col("row2.claim_id")), F.lit('","source_application ":"')), F.col("row2.source_application")), F.lit('","is duplicate composit key"}')).alias('rejected_record'),
    F.lit('Duplicate key - claim_id and Duplicate on composit key').alias('rejection_reason'),
    F.lit('Claims_registartion_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_5 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_rej_uniq_full.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tJava_7()  # COMPONENT_OK tJava_2 -> tJava_7
    sj_tJava_5()  # SUBJOB_OK tJava_2 -> tJava_5


# COMMAND ----------

def main():
    try:
        sj_tPrejob_1()
        sj_tJava_3()
    except Exception as _exc:
        sj_tLogCatcher_1(_exc)
        raise
    finally:
        sj_tPostjob_1()


run_job(main)
