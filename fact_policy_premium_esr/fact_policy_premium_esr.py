# Databricks notebook source
# Translated from Talend job fact_policy_premium_esr 2.1 (fact_policy_premium_esr/process/fact_policy_premium_esr_2.1.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'fact_policy_premium_esr'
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
 'target_table_name1': 'String',
 'incremental_end_datetime': 'String',
 'config_file_path': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'cn1': 'Integer',
 'cn2': 'Integer',
 'sourcedbmainschema1': 'String',
 'startDate': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '01-01-1900 00:00',
 'source_system': 'cur_sales',
 'source_table_name': None,
 'table_name': None,
 'target_table_name': 'fact_policy_premium_esr',
 'context_file_path': None,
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
 'sourcedbmainschema': 'cur_sales',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.186',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.186/postgres?',
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'dwh_sales',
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
 'target_table_name1': None,
 'incremental_end_datetime': None,
 'config_file_path': '"/home/nivanewbi/context_fact_policy_premium_ESR.csv"',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'cn1': None,
 'cn2': None,
 'sourcedbmainschema1': 'cur_mdm_master',
 'startDate': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword1 = get_secret(dbutils, 'targetdbpassword1', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # only comments
    sj_tJava_7()  # COMPONENT_OK tJava_2 -> tJava_7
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
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ods_data_load_status"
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
    sj_tJava_4()  # SUBJOB_OK tJava_3 -> tJava_4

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
    sj_tJava_6()  # SUBJOB_OK tJava_5 -> tJava_6

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_1_NB_LINE_UPDATED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_7 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = False
    context.source_table_name = 'policy_premium'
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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # only comments
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_3
    sj_tJava_9()  # SUBJOB_OK tJava_6 -> tJava_9

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (policy_premium)
    # schema cur_sales resolved at translation time from context.sourcedbmainschema
    # schema cur_sales resolved at translation time from context.sourcedbmainschema
    # schema cur_sales resolved at translation time from context.sourcedbmainschema
    # schema cur_mdm_master resolved at translation time from context.sourcedbmainschema1
    # schema cur_sales resolved at translation time from context.sourcedbmainschema
    # schema cur_sales resolved at translation time from context.sourcedbmainschema
    df_row2 = by_position(read_sql(f"""
SELECT
  pm.business_model,
  pp.si_type,
  pm.product_type,
  pm.business_type,
  pm.policy_status,
  pm.product_code,
  ppre.transaction_reporting_date,
  ppre.transaction_date,
  pm.policy_issuance_date,
  pm.policy_start_date,
  pm.agent_code,
  pm.emp_code,
  ppre.transaction_desc,
  ppre.transaction_type,
  ppre.deletion_status,
  pp.product_name,
  pm.port_flag,
  pm.channel_name,
  pm.sub_channel_name,
  COALESCE(COALESCE(coi.sub_segment, seg.sub_segment), pm.sourcing_sub_segment_name) AS sourcing_sub_segment_name, /* pm.sourcing_sub_segment_name, */
  SUM(ppre.net_premium),
  SUM(ppre.policy_nol),
  SUM(ppre.nop),
  ppre.source_application,
  UPPER(TRIM(COALESCE(COALESCE(coi.segment, seg.segment), pm.sourcing_segment_name))) AS sourcing_segment_name, /* pm.sourcing_segment_name, */
  am.agent_channel_code
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_premium AS ppre
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pm
  ON ppre.policy_no = pm.policy_number
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS pp
  ON ppre.policy_no = pp.policy_number
LEFT JOIN `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.agent_master AS am
  ON pm.agent_code = am.agent_code
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.segment_sub_segment_coi AS coi
  ON pm.certificate_number = coi.certificate_number
  AND pm.master_policy_number = coi.master_policy_number
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.segment_sub_segment AS seg
  ON pm.master_policy_number = seg.master_policy_number
WHERE
  ppre.transaction_reporting_date >= '{context.startDate}'
  AND COALESCE(ppre.deletion_status, 'no') = 'no'
GROUP BY
  pm.business_model,
  pp.si_type,
  pm.product_type,
  pm.business_type,
  pm.policy_status,
  pm.product_code,
  ppre.transaction_reporting_date,
  ppre.transaction_date,
  pm.policy_issuance_date,
  pm.policy_start_date,
  pm.agent_code,
  pm.emp_code,
  ppre.transaction_desc,
  ppre.transaction_type,
  ppre.deletion_status,
  pp.product_name,
  pm.port_flag,
  pm.channel_name,
  pm.sub_channel_name,
  COALESCE(COALESCE(coi.sub_segment, seg.sub_segment), pm.sourcing_sub_segment_name),
  ppre.source_application,
  COALESCE(COALESCE(coi.segment, seg.segment), pm.sourcing_segment_name),
  am.agent_channel_code
"""), ['business_model', 'si_type', 'product_type', 'business_type', 'policy_status', 'product_code', 'transaction_reporting_date', 'transaction_date', 'policy_issuance_date', 'policy_start_date', 'agent_code', 'emp_code', 'transaction_desc', 'transaction_type', 'deletion_status', 'product_name', 'port_flag', 'channel_name', 'sub_channel_name', 'sourcing_sub_segment_name', 'net_premium', 'policy_nol', 'nop', 'source_application', 'sourcing_segment_name', 'agent_channel_code'])
    df_row2 = talend_schema(df_row2, [('business_model', 'String'), ('si_type', 'String'), ('product_type', 'String'), ('business_type', 'String'), ('policy_status', 'String'), ('product_code', 'String'), ('transaction_reporting_date', 'Date'), ('transaction_date', 'Date'), ('policy_issuance_date', 'Date'), ('policy_start_date', 'Date'), ('agent_code', 'String'), ('emp_code', 'String'), ('transaction_desc', 'String'), ('transaction_type', 'String'), ('deletion_status', 'String'), ('product_name', 'String'), ('port_flag', 'Boolean'), ('channel_name', 'String'), ('sub_channel_name', 'String'), ('sourcing_sub_segment_name', 'String'), ('net_premium', 'BigDecimal'), ('policy_nol', 'BigDecimal'), ('nop', 'BigDecimal'), ('source_application', 'String'), ('sourcing_segment_name', 'String'), ('agent_channel_code', 'String')])
    # --- tPostgresqlInput tDBInput_3 (segment_mapping)
    df_row1 = by_position(read_sql(f"""
SELECT DISTINCT
  UPPER(TRIM(source_souring_segment)),
  display_sourcing_segment
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.segment_mapping
"""), ['source_souring_segment', 'display_sourcing_segment'])
    df_row1 = talend_schema(df_row1, [('source_souring_segment', 'String'), ('display_sourcing_segment', 'String')])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    _lk = df_row1.alias('row1')
    _lk = dedupe_lookup(_lk, ['source_souring_segment'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row2.sourcing_segment_name")).eqNullSafe(F.col("row1.source_souring_segment")), 'left')
    _m = _m.withColumn("__var_sourcing_segment_name", F.when(ISNULL(F.col("row2.channel_name")), F.lit(None)).otherwise(F.when((~F.coalesce(F.upper(F.col("row2.channel_name")) == F.lit('BANCA'), F.lit(False))), F.lit(None)).otherwise(F.when((F.coalesce(F.upper(F.col("row2.channel_name")) == F.lit('BANCA'), F.lit(False)) & (~ISNULL(F.col("row1.display_sourcing_segment")))), F.col("row1.display_sourcing_segment")).otherwise(F.lit('UNSPECIFIED')))))
    df_out1 = _m.select(
    F.col("row2.business_model").alias('business_model'),
    F.col("row2.si_type").alias('si_type'),
    F.col("row2.product_type").alias('product_type'),
    F.col("row2.business_type").alias('business_type'),
    F.col("row2.policy_status").alias('policy_status'),
    F.col("row2.product_code").alias('product_code'),
    F.col("row2.transaction_reporting_date").alias('transaction_reporting_date'),
    F.col("row2.transaction_date").alias('transaction_date'),
    F.col("row2.policy_issuance_date").alias('policy_issuance_date'),
    F.col("row2.policy_start_date").alias('policy_start_date'),
    F.col("row2.agent_code").alias('agent_code'),
    F.col("row2.emp_code").alias('emp_code'),
    F.col("row2.transaction_desc").alias('transaction_desc'),
    F.col("row2.transaction_type").alias('transaction_type'),
    F.col("row2.product_name").alias('product_name'),
    F.col("row2.port_flag").alias('port_flag'),
    F.col("row2.channel_name").alias('channel_name'),
    F.col("row2.sub_channel_name").alias('sub_channel_name'),
    F.col("row2.sourcing_sub_segment_name").alias('sourcing_sub_segment_name'),
    F.col("row2.net_premium").alias('net_premium'),
    F.col("row2.policy_nol").alias('policy_nol'),
    F.col("row2.nop").alias('nop'),
    F.col("row2.source_application").alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("__var_sourcing_segment_name").alias('sourcing_segment_name'),
    F.col("row2.agent_channel_code").alias('agent_channel_code')
)
    # --- tPostgresqlOutputBulkExec tDBOutputBulkExec_1
    # tDBOutputBulkExec_1: Talend bulk-loads via a temporary file; Delta writes directly
    _t = f"nivabupa_{env}_dwh_sales_catalog.nivabupa_dwh_sales_raw.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("business_model").alias("business_model"), F.col("si_type").alias("si_type"), F.col("product_type").alias("product_type"), F.col("business_type").alias("business_type"), F.col("policy_status").alias("policy_status"), F.col("product_code").alias("product_code"), F.col("transaction_reporting_date").alias("transaction_reporting_date"), F.col("transaction_date").alias("transaction_date"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("policy_start_date").alias("policy_start_date"), F.col("agent_code").alias("agent_code"), F.col("emp_code").alias("emp_code"), F.col("transaction_desc").alias("transaction_desc"), F.col("transaction_type").alias("transaction_type"), F.col("product_name").alias("product_name"), F.col("port_flag").alias("port_flag"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("sourcing_sub_segment_name").alias("sourcing_sub_segment_name"), F.col("net_premium").alias("net_premium"), F.col("policy_nol").alias("policy_nol"), F.col("nop").alias("nop"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("sourcing_segment_name").alias("sourcing_segment_name"), F.col("agent_channel_code").alias("agent_channel_code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutputBulkExec_1_" + _k] = _v
    sj_tFileDelete_1()  # COMPONENT_OK tDBOutputBulkExec_1 -> tFileDelete_1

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
  job_name = '{jobName}' AND table_name = '{context.source_table_name}' AND status = 'success'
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
    sj_tJava_1()  # COMPONENT_OK tJavaRow_2 -> tJava_1

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ods_data_load_status"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT_OR_UPDATE', keys=['job_name', 'pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tFileDelete_1():
    """Talend subjob starting at tFileDelete_1."""
    globalMap["__current_component"] = 'tFileDelete_1'
    # --- tFileDelete tFileDelete_1
    # @@STUB:Nd8c35daa32@@ non_delta_source: tFileDelete is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nd8c35daa32: tFileDelete tFileDelete_1, see todo.json")

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    # @@STUB:J24efed8776@@ java_block: static LocalDate.now
    raise NotImplementedError("J24efed8776: tJava tJava_4, see todo.json")
    sj_tJava_2()  # SUBJOB_OK tJava_4 -> tJava_2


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
