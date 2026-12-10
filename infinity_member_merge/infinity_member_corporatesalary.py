# Databricks notebook source
# Translated from Talend job infinity_member_corporatesalary 0.2 (infinity_member_merge/process/infinity_member_corporatesalary_0.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'infinity_member_corporatesalary'
CONTEXT_TYPES = {'TMINUS1': 'String',
 'enddateload': 'String',
 'load_from_date': 'String',
 'target_table_name': 'String',
 'targetdbserver': 'String',
 'targetdbmainschema': 'String',
 'source_table_name': 'String',
 'starttime': 'Date',
 'sourcedbdatabase': 'String',
 'table_name': 'String',
 'last_load_date': 'String',
 'incrementalload': 'Boolean',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'dayscount': 'Integer',
 'targetdblogschema': 'String',
 'context_file_path': 'String',
 'source_system': 'String',
 'sourcedbmainschema': 'String',
 'startdateload': 'String',
 'targetdbdatabase': 'String',
 'toemail': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'last_load_date_main': 'String',
 'partner_code': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'config_file_path': 'String',
 'incremental_daycount': 'Integer',
 'rejected_records_table': 'String',
 'output': 'String',
 'incremental_end_datetime': 'String'}
CONTEXT_DEFAULTS = {'TMINUS1': '2024-12-26 23:59:59',
 'enddateload': None,
 'load_from_date': '2020-03-31 00:00:00',
 'target_table_name': 'infinity_member_merged_table',
 'targetdbserver': '172.23.119.186',
 'targetdbmainschema': 'INFINITY',
 'source_table_name': None,
 'starttime': None,
 'sourcedbdatabase': 'postgres',
 'table_name': None,
 'last_load_date': None,
 'incrementalload': None,
 'fromemail': None,
 'fullload': None,
 'dayscount': None,
 'targetdblogschema': 'log_db',
 'context_file_path': None,
 'source_system': 'INFINITY',
 'sourcedbmainschema': 'INFINITY',
 'startdateload': None,
 'targetdbdatabase': 'postgres',
 'toemail': None,
 'source_system2': None,
 'sourcedbmainschema2': None,
 'endtime': None,
 'last_load_date_main': None,
 'partner_code': None,
 'control_table': 'control',
 'ods_data_load_status_table': 'ods_data_load_status',
 'error_logs_table': 'error_logs',
 'config_file_path': None,
 'incremental_daycount': '5',
 'rejected_records_table': 'rejected_records',
 'output': '/home/nivanewbi/intermediate/',
 'incremental_end_datetime': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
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
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_INSERTED'] = int('0')
    context.source_table_name = 'CORPORATESALARY_Policy_Member'
    context.target_table_name = 'infinity_member_merged_table'
    context.partner_code = 'CORPORATESALARY'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_1 -> tJava_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_3 -> tJava_5

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row2 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}' AND `table_name` = '{context.source_table_name}' AND `status` = 'success'
"""), ['last_load_date'])
    df_row2 = talend_schema(df_row2, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row2.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row2 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_7()  # COMPONENT_OK tJavaRow_1 -> tJava_7

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_4 -> tSendMail_2

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_5 -> tJava_6
        sj_tJava_6()
    if context.incrementalload:  # RunIf tJava_5 -> tJava_8
        sj_tJava_8()
    sj_tJava_9()  # SUBJOB_OK tJava_5 -> tJava_9

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_6 -> tDBInput_2
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (CORPORATESALARY)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row4 = by_position(read_sql(f"""
SELECT
  pm.`ApplicationNumber` AS application_number,
  pm.`IsProposer` AS is_proposer,
  pm.`FirstName` AS first_name,
  pm.`LastName` AS last_name,
  pm.`MiddleName` AS middle_name,
  pm.`TitleCode` AS title_code,
  COALESCE(pm.`FirstName`, '') || ' ' || COALESCE(pm.`MiddleName`, '') || ' ' || COALESCE(pm.`LastName`, '') AS member_name,
  pm.`Gender` AS gender,
  pm.`DoB` AS dob,
  pa.`Address1` AS address1,
  pa.`Address2` AS address2,
  pa.`Address3` AS address3,
  pa.`PinCode` AS pincode,
  pm.`MemberShipNumber` AS membership_number,
  pm.`RelationCode` AS relation_code,
  pa.`Email` AS email,
  pa.`Mobile1` AS mobile1,
  pa.`Mobile2` AS mobile2,
  pa.`City` AS city,
  pm.`OccupationCode` AS occupation_code,
  pm.`MemberNumber` AS member_number,
  pm.`ClientCode` AS memberid,
  pmt.`SumInsured` AS suminsured,
  pmt.`CoiNumber` AS coi_number,
  rm.`Description` AS relationship,
  pmt.`MemberTitle` AS member_title,
  rm.`RelationCode` AS relationship_code,
  pm.`CreatedBy` AS createdby,
  pm.`UpdatedBy` AS updatedby,
  pm.`CreatedDate` AS create_datetime_src,
  pm.`UpdatedDate` AS upd_datetime_src,
  pm.`REPLICATIONDATETIME` AS replicationdatetime,
  '{context.partner_code}' AS partner_code,
  'New Business' AS business_type_flag,
  'no' AS deletion_status,
  'Infinity' AS source_application
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Member AS pm
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Member_Transaction AS pmt
  ON pm.`ApplicationNumber` = pmt.`ApplicationNumber`
  AND pm.`MemberNumber` = pmt.`CoiNumber`
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Address AS pa
  ON pm.`ApplicationNumber` = pa.`ApplicationNumber`
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Relation_M AS rm
  ON pm.`RelationCode` = rm.`Id`
WHERE
  pm.`CreatedDate` > '{context.last_load_date}'
"""), ['application_number', 'is_proposer', 'first_name', 'last_name', 'middle_name', 'title_code', 'member_name', 'gender', 'dob', 'address1', 'address2', 'address3', 'pincode', 'membership_number', 'relation_code', 'email', 'mobile1', 'mobile2', 'city', 'occupation_code', 'member_number', 'memberid', 'suminsured', 'coi_number', 'relationship', 'member_title', 'relationship_code', 'createdby', 'updatedby', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'partner_code', 'business_type_flag', 'deletion_status', 'source_application'])
    df_row4 = talend_schema(df_row4, [('application_number', 'String'), ('is_proposer', 'String'), ('first_name', 'String'), ('last_name', 'String'), ('middle_name', 'String'), ('title_code', 'String'), ('member_name', 'String'), ('gender', 'String'), ('dob', 'Date'), ('address1', 'String'), ('address2', 'String'), ('address3', 'String'), ('pincode', 'String'), ('membership_number', 'String'), ('relation_code', 'String'), ('email', 'String'), ('mobile1', 'String'), ('mobile2', 'String'), ('city', 'String'), ('occupation_code', 'Integer'), ('member_number', 'String'), ('memberid', 'Integer'), ('suminsured', 'Double'), ('coi_number', 'String'), ('relationship', 'String'), ('member_title', 'String'), ('relationship_code', 'String'), ('createdby', 'String'), ('updatedby', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('partner_code', 'String'), ('business_type_flag', 'String'), ('deletion_status', 'String'), ('source_application', 'String')])
    df_row4 = java_trim(df_row4, ['application_number', 'is_proposer', 'first_name', 'last_name', 'middle_name', 'title_code', 'member_name', 'gender', 'address1', 'address2', 'address3', 'pincode', 'membership_number', 'relation_code', 'email', 'mobile1', 'mobile2', 'city', 'member_number', 'coi_number', 'relationship', 'member_title', 'relationship_code', 'createdby', 'updatedby', 'partner_code', 'business_type_flag', 'deletion_status', 'source_application'])  # Talend trims these on read
    # --- tMap tMap_1
    _m = df_row4.alias('row4')
    df_out1 = _m.select(
    F.col("row4.application_number").alias('application_number'),
    F.col("row4.is_proposer").alias('is_proposer'),
    F.col("row4.first_name").alias('first_name'),
    F.col("row4.last_name").alias('last_name'),
    F.col("row4.middle_name").alias('middle_name'),
    F.col("row4.title_code").alias('title_code'),
    F.col("row4.member_name").alias('member_name'),
    F.col("row4.gender").alias('gender'),
    F.col("row4.dob").alias('dob'),
    F.col("row4.address1").alias('address1'),
    F.col("row4.address2").alias('address2'),
    F.col("row4.address3").alias('address3'),
    F.col("row4.pincode").alias('pincode'),
    F.col("row4.membership_number").alias('membership_number'),
    F.col("row4.relation_code").alias('relation_code'),
    F.col("row4.email").alias('email'),
    F.col("row4.mobile1").alias('mobile1'),
    F.col("row4.mobile2").alias('mobile2'),
    F.col("row4.city").alias('city'),
    F.col("row4.occupation_code").alias('occupation_code'),
    F.lit(None).alias('occupation'),
    F.col("row4.member_number").alias('member_number'),
    F.col("row4.memberid").alias('memberid'),
    F.col("row4.suminsured").alias('suminsured'),
    F.col("row4.coi_number").alias('coi_number'),
    F.col("row4.relationship").alias('relationship'),
    F.col("row4.member_title").alias('member_title'),
    F.col("row4.relationship_code").alias('relationship_code'),
    F.col("row4.createdby").alias('createdby'),
    F.col("row4.updatedby").alias('updatedby'),
    F.col("row4.create_datetime_src").alias('create_datetime_src'),
    F.col("row4.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row4.replicationdatetime").alias('replicationdatetime'),
    F.col("row4.partner_code").alias('partner_code'),
    F.col("row4.business_type_flag").alias('business_type_flag'),
    F.col("row4.deletion_status").alias('deletion_status'),
    F.col("row4.source_application").alias('source_application'),
    getCurrentDate().alias('creation_date_and_time')
)
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_out1, ['application_number', 'memberid', 'partner_code'], case_sensitive=False)
    df_row7 = _uniq
    # --- tPostgresqlOutput tDBOutput_1 (infinity_member_merged_table)
    _t = f"nivabupa_{env}_infinity_catalog.nivabupa_infinity_raw.infinity_member_merged_table"
    _res = write_delta(df_row7.select(F.col("application_number").alias("application_number"), F.col("is_proposer").alias("is_proposer"), F.col("first_name").alias("first_name"), F.col("last_name").alias("last_name"), F.col("middle_name").alias("middle_name"), F.col("title_code").alias("title_code"), F.col("member_name").alias("member_name"), F.col("gender").alias("gender"), F.col("dob").alias("dob"), F.col("address1").alias("address1"), F.col("address2").alias("address2"), F.col("address3").alias("address3"), F.col("pincode").alias("pincode"), F.col("membership_number").alias("membership_number"), F.col("relation_code").alias("relation_code"), F.col("email").alias("email"), F.col("mobile1").alias("mobile1"), F.col("mobile2").alias("mobile2"), F.col("city").alias("city"), F.col("occupation_code").alias("occupation_code"), F.col("occupation").alias("occupation"), F.col("member_number").alias("member_number"), F.col("memberid").alias("memberid"), F.col("suminsured").alias("suminsured"), F.col("coi_number").alias("coi_number"), F.col("relationship").alias("relationship"), F.col("member_title").alias("member_title"), F.col("relationship_code").alias("relationship_code"), F.col("createdby").alias("createdby"), F.col("updatedby").alias("updatedby"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("partner_code").alias("partner_code"), F.col("business_type_flag").alias("business_type_flag"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Preprod talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_8 -> tDBInput_3
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = (globalMap.get('tDBOutput_9_NB_LINE_INSERTED') + globalMap.get('tDBOutput_9_NB_LINE_UPDATED'))

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_2
    sj_tJava_2()  # SUBJOB_OK tJava_9 -> tJava_2

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_9_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row3.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_3
    sj_tJava_12()  # SUBJOB_OK tJava_11 -> tJava_12

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date_main),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row1 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out10 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.pid").alias('pid'),
    F.col("row1.root_pid").alias('root_pid'),
    F.col("row1.father_pid").alias('father_pid'),
    F.col("row1.project").alias('project'),
    F.col("row1.job").alias('job'),
    F.col("row1.context").alias('context'),
    F.col("row1.priority").alias('priority'),
    F.col("row1.type").alias('type'),
    F.col("row1.origin").alias('origin'),
    F.col("row1.message").alias('message'),
    F.col("row1.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.job").alias('job_name'),
    F.col("row1.message").alias('message'),
    F.col("row1.root_pid").alias('root_pid')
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
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_out10.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tJavaRow tJavaRow_4
    row1 = single_row(df_row1)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row1['message']
        job_name = row1['job']
        error_time = row1['moment']
        root_pid = row1['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    sj_tDBClose_3()  # COMPONENT_OK tDBClose_1 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    sj_tDBInput_9()  # COMPONENT_OK tJava_2 -> tDBInput_9
    sj_tJava_11()  # SUBJOB_OK tJava_2 -> tJava_11

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_9 (infinity_member_merged_table)
    # schema INFINITY resolved at translation time from context.targetdbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  MAX(create_datetime_src) AS last_load_date
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.`{context.target_table_name}`
WHERE
  partner_code = '{context.partner_code}' AND business_type_flag = 'New Business'
"""), ['last_load_date'])
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date_main = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date_main = '2020-03-31 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_1 -> tJava_4
        raise
    sj_tDBConnection_3()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_3

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (CORPORATESALARY)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_CORPORATESALARY = by_position(read_sql(f"""
SELECT
  pm.`ApplicationNumber` AS application_number,
  pm.`IsProposer` AS is_proposer,
  pm.`FirstName` AS first_name,
  pm.`LastName` AS last_name,
  pm.`MiddleName` AS middle_name,
  pm.`TitleCode` AS title_code,
  COALESCE(pm.`FirstName`, '') || ' ' || COALESCE(pm.`MiddleName`, '') || ' ' || COALESCE(pm.`LastName`, '') AS member_name,
  pm.`Gender` AS gender,
  pm.`DoB` AS dob,
  pa.`Address1` AS address1,
  pa.`Address2` AS address2,
  pa.`Address3` AS address3,
  pa.`PinCode` AS pincode,
  pm.`MemberShipNumber` AS membership_number,
  pm.`RelationCode` AS relation_code,
  pa.`Email` AS email,
  pa.`Mobile1` AS mobile1,
  pa.`Mobile2` AS mobile2,
  pa.`City` AS city,
  pm.`OccupationCode` AS occupation_code,
  pm.`MemberNumber` AS member_number,
  pm.`ClientCode` AS memberid,
  pmt.`SumInsured` AS suminsured,
  pmt.`CoiNumber` AS coi_number,
  rm.`Description` AS relationship,
  pmt.`MemberTitle` AS member_title,
  rm.`RelationCode` AS relationship_code,
  pm.`CreatedBy` AS createdby,
  pm.`UpdatedBy` AS updatedby,
  pm.`CreatedDate` AS create_datetime_src,
  pm.`UpdatedDate` AS upd_datetime_src,
  pm.`REPLICATIONDATETIME` AS replicationdatetime,
  '{context.partner_code}' AS partner_code,
  'New Business' AS business_type_flag,
  'no' AS deletion_status,
  'Infinity' AS source_application
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Member AS pm
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Member_Transaction AS pmt
  ON pm.`ApplicationNumber` = pmt.`ApplicationNumber`
  AND pm.`MemberNumber` = pmt.`CoiNumber`
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Address AS pa
  ON pm.`ApplicationNumber` = pa.`ApplicationNumber`
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Relation_M AS rm
  ON pm.`RelationCode` = rm.`Id`
WHERE
  pm.`UpdatedDate` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR pm.`CreatedDate` /* >= CURRENT_DATE-{context.incremental_daycount}  or */ BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR CAST(pm.`REPLICATIONDATETIME` AS DATE) BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR pmt.`UpdatedDate` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR pmt.`CreatedDate` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR CAST(pmt.`REPLICATIONDATETIME` AS DATE) BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR pa.`UpdatedDate` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR pa.`CreatedDate` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR CAST(pa.`REPLICATIONDATETIME` AS DATE) BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
"""), ['application_number', 'is_proposer', 'first_name', 'last_name', 'middle_name', 'title_code', 'member_name', 'gender', 'dob', 'address1', 'address2', 'address3', 'pincode', 'membership_number', 'relation_code', 'email', 'mobile1', 'mobile2', 'city', 'occupation_code', 'member_number', 'memberid', 'suminsured', 'coi_number', 'relationship', 'member_title', 'relationship_code', 'createdby', 'updatedby', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'partner_code', 'business_type_flag', 'deletion_status', 'source_application'])
    df_CORPORATESALARY = talend_schema(df_CORPORATESALARY, [('application_number', 'String'), ('is_proposer', 'String'), ('first_name', 'String'), ('last_name', 'String'), ('middle_name', 'String'), ('title_code', 'String'), ('member_name', 'String'), ('gender', 'String'), ('dob', 'Date'), ('address1', 'String'), ('address2', 'String'), ('address3', 'String'), ('pincode', 'String'), ('membership_number', 'String'), ('relation_code', 'String'), ('email', 'String'), ('mobile1', 'String'), ('mobile2', 'String'), ('city', 'String'), ('occupation_code', 'Integer'), ('member_number', 'String'), ('memberid', 'Integer'), ('suminsured', 'Double'), ('coi_number', 'String'), ('relationship', 'String'), ('member_title', 'String'), ('relationship_code', 'String'), ('createdby', 'String'), ('updatedby', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('partner_code', 'String'), ('business_type_flag', 'String'), ('deletion_status', 'String'), ('source_application', 'String')])
    df_CORPORATESALARY = java_trim(df_CORPORATESALARY, ['application_number', 'is_proposer', 'first_name', 'last_name', 'middle_name', 'title_code', 'member_name', 'gender', 'address1', 'address2', 'address3', 'pincode', 'membership_number', 'relation_code', 'email', 'mobile1', 'mobile2', 'city', 'member_number', 'coi_number', 'relationship', 'member_title', 'relationship_code', 'createdby', 'updatedby', 'partner_code', 'business_type_flag', 'deletion_status', 'source_application'])  # Talend trims these on read
    # --- tFileInputDelimited tFileInputDelimited_2 (interim)
    # @@STUB:N6e24fa3e45@@ non_delta_source: tFileInputDelimited is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N6e24fa3e45: tFileInputDelimited tFileInputDelimited_2, see todo.json")
    # --- tMap tMap_4
    _m = df_CORPORATESALARY.alias('CORPORATESALARY')
    _lk = df_row16.alias('row16')
    _lk = dedupe_lookup(_lk, ['application_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("CORPORATESALARY.application_number")).eqNullSafe(F.col("row16.application_number")), 'left')
    _m = _m.withColumn("__var_lookupMatch", F.when(ISNULL(F.col("row16.application_number")), F.lit(True)).otherwise(F.lit(False)))
    df_out3 = _m.filter((F.col("__var_lookupMatch") == F.lit(True))).select(
    F.col("CORPORATESALARY.application_number").alias('application_number'),
    F.col("CORPORATESALARY.is_proposer").alias('is_proposer'),
    F.col("CORPORATESALARY.first_name").alias('first_name'),
    F.col("CORPORATESALARY.last_name").alias('last_name'),
    F.col("CORPORATESALARY.middle_name").alias('middle_name'),
    F.col("CORPORATESALARY.title_code").alias('title_code'),
    F.col("CORPORATESALARY.member_name").alias('member_name'),
    F.col("CORPORATESALARY.gender").alias('gender'),
    F.col("CORPORATESALARY.dob").alias('dob'),
    F.col("CORPORATESALARY.address1").alias('address1'),
    F.col("CORPORATESALARY.address2").alias('address2'),
    F.col("CORPORATESALARY.address3").alias('address3'),
    F.col("CORPORATESALARY.pincode").alias('pincode'),
    F.col("CORPORATESALARY.membership_number").alias('membership_number'),
    F.col("CORPORATESALARY.relation_code").alias('relation_code'),
    F.col("CORPORATESALARY.email").alias('email'),
    F.col("CORPORATESALARY.mobile1").alias('mobile1'),
    F.col("CORPORATESALARY.mobile2").alias('mobile2'),
    F.col("CORPORATESALARY.city").alias('city'),
    F.col("CORPORATESALARY.occupation_code").alias('occupation_code'),
    F.lit(None).alias('occupation'),
    F.col("CORPORATESALARY.member_number").alias('member_number'),
    F.col("CORPORATESALARY.memberid").alias('memberid'),
    F.col("CORPORATESALARY.suminsured").alias('suminsured'),
    F.col("CORPORATESALARY.coi_number").alias('coi_number'),
    F.col("CORPORATESALARY.relationship").alias('relationship'),
    F.col("CORPORATESALARY.member_title").alias('member_title'),
    F.col("CORPORATESALARY.relationship_code").alias('relationship_code'),
    F.col("CORPORATESALARY.createdby").alias('createdby'),
    F.col("CORPORATESALARY.updatedby").alias('updatedby'),
    F.col("CORPORATESALARY.create_datetime_src").alias('create_datetime_src'),
    F.col("CORPORATESALARY.upd_datetime_src").alias('upd_datetime_src'),
    F.col("CORPORATESALARY.replicationdatetime").alias('replicationdatetime'),
    F.col("CORPORATESALARY.partner_code").alias('partner_code'),
    F.col("CORPORATESALARY.business_type_flag").alias('business_type_flag'),
    F.col("CORPORATESALARY.deletion_status").alias('deletion_status'),
    F.col("CORPORATESALARY.source_application").alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tUniqRow tUniqRow_2
    _uniq, _dups = tUniqRow(df_out3, ['application_number', 'memberid', 'partner_code'], case_sensitive=False)
    df_row9 = _uniq
    # --- tPostgresqlOutput tDBOutput_9 (infinity_member_merged_table)
    _t = f"nivabupa_{env}_infinity_catalog.nivabupa_infinity_raw.infinity_member_merged_table"
    _res = write_delta(df_row9.select(F.col("application_number").alias("application_number"), F.col("is_proposer").alias("is_proposer"), F.col("first_name").alias("first_name"), F.col("last_name").alias("last_name"), F.col("middle_name").alias("middle_name"), F.col("title_code").alias("title_code"), F.col("member_name").alias("member_name"), F.col("gender").alias("gender"), F.col("dob").alias("dob"), F.col("address1").alias("address1"), F.col("address2").alias("address2"), F.col("address3").alias("address3"), F.col("pincode").alias("pincode"), F.col("membership_number").alias("membership_number"), F.col("relation_code").alias("relation_code"), F.col("email").alias("email"), F.col("mobile1").alias("mobile1"), F.col("mobile2").alias("mobile2"), F.col("city").alias("city"), F.col("occupation_code").alias("occupation_code"), F.col("occupation").alias("occupation"), F.col("member_number").alias("member_number"), F.col("memberid").alias("memberid"), F.col("suminsured").alias("suminsured"), F.col("coi_number").alias("coi_number"), F.col("relationship").alias("relationship"), F.col("member_title").alias("member_title"), F.col("relationship_code").alias("relationship_code"), F.col("createdby").alias("createdby"), F.col("updatedby").alias("updatedby"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("partner_code").alias("partner_code"), F.col("business_type_flag").alias("business_type_flag"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE_OR_INSERT', keys=['application_number', 'memberid', 'partner_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (CORPORATESALARY)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row11 = by_position(read_sql(f"""
SELECT
  pm.`ApplicationNumber` AS application_number,
  pm.`IsProposer` AS is_proposer,
  pm.`FirstName` AS first_name,
  pm.`LastName` AS last_name,
  pm.`MiddleName` AS middle_name,
  pm.`TitleCode` AS title_code,
  COALESCE(pm.`FirstName`, '') || ' ' || COALESCE(pm.`MiddleName`, '') || ' ' || COALESCE(pm.`LastName`, '') AS member_name,
  pm.`Gender` AS gender,
  pm.`DoB` AS dob,
  pa.`Address1` AS address1,
  pa.`Address2` AS address2,
  pa.`Address3` AS address3,
  pa.`PinCode` AS pincode,
  pm.`MemberShipNumber` AS membership_number,
  pm.`RelationCode` AS relation_code,
  pa.`Email` AS email,
  pa.`Mobile1` AS mobile1,
  pa.`Mobile2` AS mobile2,
  pa.`City` AS city,
  pm.`OccupationCode` AS occupation_code,
  pm.`MemberNumber` AS member_number,
  pm.`ClientCode` AS memberid,
  pmt.`SumInsured` AS suminsured,
  pmt.`CoiNumber` AS coi_number,
  rm.`Description` AS relationship,
  pmt.`MemberTitle` AS member_title,
  rm.`RelationCode` AS relationship_code,
  pm.`CreatedBy` AS createdby,
  pm.`UpdatedBy` AS updatedby,
  pm.`CreatedDate` AS create_datetime_src,
  pm.`UpdatedDate` AS upd_datetime_src,
  pm.`REPLICATIONDATETIME` AS replicationdatetime,
  '{context.partner_code}' AS partner_code,
  'New Business' AS business_type_flag,
  'no' AS deletion_status,
  'Infinity' AS source_application
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Member AS pm
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Member_Transaction AS pmt
  ON pm.`ApplicationNumber` = pmt.`ApplicationNumber`
  AND pm.`MemberNumber` = pmt.`CoiNumber`
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Address AS pa
  ON pm.`ApplicationNumber` = pa.`ApplicationNumber`
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Relation_M AS rm
  ON pm.`RelationCode` = rm.`Id`
WHERE
  pm.`UpdatedDate` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR pm.`CreatedDate` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  OR CAST(pm.`REPLICATIONDATETIME` AS DATE) BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}' /* >= CURRENT_DATE-{context.incremental_daycount}  or */
"""), ['application_number', 'is_proposer', 'first_name', 'last_name', 'middle_name', 'title_code', 'member_name', 'gender', 'dob', 'address1', 'address2', 'address3', 'pincode', 'membership_number', 'relation_code', 'email', 'mobile1', 'mobile2', 'city', 'occupation_code', 'member_number', 'memberid', 'suminsured', 'coi_number', 'relationship', 'member_title', 'relationship_code', 'createdby', 'updatedby', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'partner_code', 'business_type_flag', 'deletion_status', 'source_application'])
    df_row11 = talend_schema(df_row11, [('application_number', 'String'), ('is_proposer', 'String'), ('first_name', 'String'), ('last_name', 'String'), ('middle_name', 'String'), ('title_code', 'String'), ('member_name', 'String'), ('gender', 'String'), ('dob', 'Date'), ('address1', 'String'), ('address2', 'String'), ('address3', 'String'), ('pincode', 'String'), ('membership_number', 'String'), ('relation_code', 'String'), ('email', 'String'), ('mobile1', 'String'), ('mobile2', 'String'), ('city', 'String'), ('occupation_code', 'Integer'), ('member_number', 'String'), ('memberid', 'Integer'), ('suminsured', 'Double'), ('coi_number', 'String'), ('relationship', 'String'), ('member_title', 'String'), ('relationship_code', 'String'), ('createdby', 'String'), ('updatedby', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('partner_code', 'String'), ('business_type_flag', 'String'), ('deletion_status', 'String'), ('source_application', 'String')])
    df_row11 = java_trim(df_row11, ['application_number', 'is_proposer', 'first_name', 'last_name', 'middle_name', 'title_code', 'member_name', 'gender', 'address1', 'address2', 'address3', 'pincode', 'membership_number', 'relation_code', 'email', 'mobile1', 'mobile2', 'city', 'member_number', 'coi_number', 'relationship', 'member_title', 'relationship_code', 'createdby', 'updatedby', 'partner_code', 'business_type_flag', 'deletion_status', 'source_application'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_5 (CORPORATESALARY)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row12 = by_position(read_sql(f"""
SELECT
  application_number
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_member_merged_table
WHERE
  partner_code = '{context.partner_code}' AND business_type_flag = 'New Business'
"""), ['application_number'])
    df_row12 = talend_schema(df_row12, [('application_number', 'String')])
    df_row12 = java_trim(df_row12, ['application_number'])  # Talend trims these on read
    # --- tMap tMap_3
    _m = df_row11.alias('row11')
    _lk = df_row12.alias('row12')
    _lk = dedupe_lookup(_lk, ['application_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row11.application_number")).eqNullSafe(F.col("row12.application_number")), 'inner')
    df_copyOfout1 = _m.select(
    F.col("row11.application_number").alias('application_number'),
    F.col("row11.is_proposer").alias('is_proposer'),
    F.col("row11.first_name").alias('first_name'),
    F.col("row11.last_name").alias('last_name'),
    F.col("row11.middle_name").alias('middle_name'),
    F.col("row11.title_code").alias('title_code'),
    F.col("row11.member_name").alias('member_name'),
    F.col("row11.gender").alias('gender'),
    F.col("row11.dob").alias('dob'),
    F.col("row11.address1").alias('address1'),
    F.col("row11.address2").alias('address2'),
    F.col("row11.address3").alias('address3'),
    F.col("row11.pincode").alias('pincode'),
    F.col("row11.membership_number").alias('membership_number'),
    F.col("row11.relation_code").alias('relation_code'),
    F.col("row11.email").alias('email'),
    F.col("row11.mobile1").alias('mobile1'),
    F.col("row11.mobile2").alias('mobile2'),
    F.col("row11.city").alias('city'),
    F.col("row11.occupation_code").alias('occupation_code'),
    F.col("row11.member_number").alias('member_number'),
    F.col("row11.memberid").alias('memberid'),
    F.col("row11.suminsured").alias('suminsured'),
    F.col("row11.coi_number").alias('coi_number'),
    F.col("row11.relationship").alias('relationship'),
    F.col("row11.member_title").alias('member_title'),
    F.col("row11.relationship_code").alias('relationship_code'),
    F.col("row11.createdby").alias('createdby'),
    F.col("row11.updatedby").alias('updatedby'),
    F.col("row11.create_datetime_src").alias('create_datetime_src'),
    F.col("row11.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row11.replicationdatetime").alias('replicationdatetime'),
    F.col("row11.partner_code").alias('partner_code'),
    F.col("row11.business_type_flag").alias('business_type_flag'),
    F.col("row11.deletion_status").alias('deletion_status'),
    F.col("row11.source_application").alias('source_application')
)
    df_out2 = _m.select(
    F.col("row11.application_number").alias('application_number')
)
    # --- tPostgresqlOutput tDBOutput_8 (infinity_member_merged_table)
    _t = f"nivabupa_{env}_infinity_catalog.nivabupa_infinity_raw.infinity_member_merged_table"
    _res = write_delta(df_copyOfout1.select(F.col("application_number").alias("application_number"), F.col("is_proposer").alias("is_proposer"), F.col("first_name").alias("first_name"), F.col("last_name").alias("last_name"), F.col("middle_name").alias("middle_name"), F.col("title_code").alias("title_code"), F.col("member_name").alias("member_name"), F.col("gender").alias("gender"), F.col("dob").alias("dob"), F.col("address1").alias("address1"), F.col("address2").alias("address2"), F.col("address3").alias("address3"), F.col("pincode").alias("pincode"), F.col("membership_number").alias("membership_number"), F.col("relation_code").alias("relation_code"), F.col("email").alias("email"), F.col("mobile1").alias("mobile1"), F.col("mobile2").alias("mobile2"), F.col("city").alias("city"), F.col("occupation_code").alias("occupation_code"), F.col("member_number").alias("member_number"), F.col("memberid").alias("memberid"), F.col("suminsured").alias("suminsured"), F.col("coi_number").alias("coi_number"), F.col("relationship").alias("relationship"), F.col("member_title").alias("member_title"), F.col("relationship_code").alias("relationship_code"), F.col("createdby").alias("createdby"), F.col("updatedby").alias("updatedby"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("partner_code").alias("partner_code"), F.col("business_type_flag").alias("business_type_flag"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application")), _t, 'DELETE', keys=['application_number', 'partner_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tFileOutputDelimited tFileOutputDelimited_1 (interim)
    # @@STUB:N6cee2c2ffd@@ non_delta_source: tFileOutputDelimited is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("N6cee2c2ffd: tFileOutputDelimited tFileOutputDelimited_1, see todo.json")
    sj_tDBInput_6()  # SUBJOB_OK tDBInput_3 -> tDBInput_6

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (CORPORATESALARY)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row13 = by_position(read_sql(f"""
SELECT
  pm.`ApplicationNumber` AS application_number,
  pm.`IsProposer` AS is_proposer,
  pm.`FirstName` AS first_name,
  pm.`LastName` AS last_name,
  pm.`MiddleName` AS middle_name,
  pm.`TitleCode` AS title_code,
  COALESCE(pm.`FirstName`, '') || ' ' || COALESCE(pm.`MiddleName`, '') || ' ' || COALESCE(pm.`LastName`, '') AS member_name,
  pm.`Gender` AS gender,
  pm.`DoB` AS dob,
  pa.`Address1` AS address1,
  pa.`Address2` AS address2,
  pa.`Address3` AS address3,
  pa.`PinCode` AS pincode,
  pm.`MemberShipNumber` AS membership_number,
  pm.`RelationCode` AS relation_code,
  pa.`Email` AS email,
  pa.`Mobile1` AS mobile1,
  pa.`Mobile2` AS mobile2,
  pa.`City` AS city,
  pm.`OccupationCode` AS occupation_code,
  pm.`MemberNumber` AS member_number,
  pm.`ClientCode` AS memberid,
  pmt.`SumInsured` AS suminsured,
  pmt.`CoiNumber` AS coi_number,
  rm.`Description` AS relationship,
  pmt.`MemberTitle` AS member_title,
  rm.`RelationCode` AS relationship_code,
  pm.`CreatedBy` AS createdby,
  pm.`UpdatedBy` AS updatedby,
  pm.`CreatedDate` AS create_datetime_src,
  pm.`UpdatedDate` AS upd_datetime_src,
  pm.`REPLICATIONDATETIME` AS replicationdatetime,
  '{context.partner_code}' AS partner_code,
  'New Business' AS business_type_flag,
  'no' AS deletion_status,
  'Infinity' AS source_application
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Member AS pm
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Member_Transaction AS pmt
  ON pm.`ApplicationNumber` = pmt.`ApplicationNumber`
  AND pm.`MemberNumber` = pmt.`CoiNumber`
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Policy_Address AS pa
  ON pm.`ApplicationNumber` = pa.`ApplicationNumber`
LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.{context.partner_code}_Relation_M AS rm
  ON pm.`RelationCode` = rm.`Id`
WHERE
  pm.`UpdatedDate` > '2020-03-31 00:00:00'
  OR pm.`CreatedDate` > '2020-03-31 00:00:00'
"""), ['application_number', 'is_proposer', 'first_name', 'last_name', 'middle_name', 'title_code', 'member_name', 'gender', 'dob', 'address1', 'address2', 'address3', 'pincode', 'membership_number', 'relation_code', 'email', 'mobile1', 'mobile2', 'city', 'occupation_code', 'member_number', 'memberid', 'suminsured', 'coi_number', 'relationship', 'member_title', 'relationship_code', 'createdby', 'updatedby', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'partner_code', 'business_type_flag', 'deletion_status', 'source_application'])
    df_row13 = talend_schema(df_row13, [('application_number', 'String'), ('is_proposer', 'String'), ('first_name', 'String'), ('last_name', 'String'), ('middle_name', 'String'), ('title_code', 'String'), ('member_name', 'String'), ('gender', 'String'), ('dob', 'Date'), ('address1', 'String'), ('address2', 'String'), ('address3', 'String'), ('pincode', 'String'), ('membership_number', 'String'), ('relation_code', 'String'), ('email', 'String'), ('mobile1', 'String'), ('mobile2', 'String'), ('city', 'String'), ('occupation_code', 'Integer'), ('member_number', 'String'), ('memberid', 'Integer'), ('suminsured', 'Double'), ('coi_number', 'String'), ('relationship', 'String'), ('member_title', 'String'), ('relationship_code', 'String'), ('createdby', 'String'), ('updatedby', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('partner_code', 'String'), ('business_type_flag', 'String'), ('deletion_status', 'String'), ('source_application', 'String')])
    df_row13 = java_trim(df_row13, ['application_number', 'is_proposer', 'first_name', 'last_name', 'middle_name', 'title_code', 'member_name', 'gender', 'address1', 'address2', 'address3', 'pincode', 'membership_number', 'relation_code', 'email', 'mobile1', 'mobile2', 'city', 'member_number', 'coi_number', 'relationship', 'member_title', 'relationship_code', 'createdby', 'updatedby', 'partner_code', 'business_type_flag', 'deletion_status', 'source_application'])  # Talend trims these on read
    # --- tFileInputDelimited tFileInputDelimited_1 (interim)
    # @@STUB:Nc3a629c184@@ non_delta_source: tFileInputDelimited is not a Postgres/Delta component (decision D2)
    raise NotImplementedError("Nc3a629c184: tFileInputDelimited tFileInputDelimited_1, see todo.json")
    # --- tMap tMap_5
    _m = df_row13.alias('row13')
    _lk = df_row14.alias('row14')
    _lk = dedupe_lookup(_lk, ['application_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row13.application_number")).eqNullSafe(F.col("row14.application_number")), 'inner')
    df_out6 = _m.select(
    F.col("row13.application_number").alias('application_number'),
    F.col("row13.is_proposer").alias('is_proposer'),
    F.col("row13.first_name").alias('first_name'),
    F.col("row13.last_name").alias('last_name'),
    F.col("row13.middle_name").alias('middle_name'),
    F.col("row13.title_code").alias('title_code'),
    F.col("row13.member_name").alias('member_name'),
    F.col("row13.gender").alias('gender'),
    F.col("row13.dob").alias('dob'),
    F.col("row13.address1").alias('address1'),
    F.col("row13.address2").alias('address2'),
    F.col("row13.address3").alias('address3'),
    F.col("row13.pincode").alias('pincode'),
    F.col("row13.membership_number").alias('membership_number'),
    F.col("row13.relation_code").alias('relation_code'),
    F.col("row13.email").alias('email'),
    F.col("row13.mobile1").alias('mobile1'),
    F.col("row13.mobile2").alias('mobile2'),
    F.col("row13.city").alias('city'),
    F.col("row13.occupation_code").alias('occupation_code'),
    F.col("row13.member_number").alias('member_number'),
    F.col("row13.memberid").alias('memberid'),
    F.col("row13.suminsured").alias('suminsured'),
    F.col("row13.coi_number").alias('coi_number'),
    F.col("row13.relationship").alias('relationship'),
    F.col("row13.member_title").alias('member_title'),
    F.col("row13.relationship_code").alias('relationship_code'),
    F.col("row13.createdby").alias('createdby'),
    F.col("row13.updatedby").alias('updatedby'),
    F.col("row13.create_datetime_src").alias('create_datetime_src'),
    F.col("row13.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row13.replicationdatetime").alias('replicationdatetime'),
    F.col("row13.partner_code").alias('partner_code'),
    F.col("row13.business_type_flag").alias('business_type_flag'),
    F.col("row13.deletion_status").alias('deletion_status'),
    F.col("row13.source_application").alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tUniqRow tUniqRow_3
    _uniq, _dups = tUniqRow(df_out6, ['application_number', 'memberid', 'partner_code'], case_sensitive=False)
    df_row15 = _uniq
    # --- tPostgresqlOutput tDBOutput_10 (infinity_member_merged_table)
    _t = f"nivabupa_{env}_infinity_catalog.nivabupa_infinity_raw.infinity_member_merged_table"
    _res = write_delta(df_row15.select(F.col("application_number").alias("application_number"), F.col("is_proposer").alias("is_proposer"), F.col("first_name").alias("first_name"), F.col("last_name").alias("last_name"), F.col("middle_name").alias("middle_name"), F.col("title_code").alias("title_code"), F.col("member_name").alias("member_name"), F.col("gender").alias("gender"), F.col("dob").alias("dob"), F.col("address1").alias("address1"), F.col("address2").alias("address2"), F.col("address3").alias("address3"), F.col("pincode").alias("pincode"), F.col("membership_number").alias("membership_number"), F.col("relation_code").alias("relation_code"), F.col("email").alias("email"), F.col("mobile1").alias("mobile1"), F.col("mobile2").alias("mobile2"), F.col("city").alias("city"), F.col("occupation_code").alias("occupation_code"), F.col("member_number").alias("member_number"), F.col("memberid").alias("memberid"), F.col("suminsured").alias("suminsured"), F.col("coi_number").alias("coi_number"), F.col("relationship").alias("relationship"), F.col("member_title").alias("member_title"), F.col("relationship_code").alias("relationship_code"), F.col("createdby").alias("createdby"), F.col("updatedby").alias("updatedby"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("partner_code").alias("partner_code"), F.col("business_type_flag").alias("business_type_flag"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT', keys=['application_number', 'memberid', 'partner_code'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    sj_tDBInput_4()  # SUBJOB_OK tDBInput_6 -> tDBInput_4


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
