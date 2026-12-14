-- The Q4 draft's two audit queries (q4-unity-catalog.md "Auditing access in the system tables"), with the
-- catalog changed from bizdata.core to dbx_proof.bizdata and the window from 30 days to the run (:since),
-- plus discovery queries for the action names, request_params keys and clients actually recorded.
-- Run by scripts/audit_sample.py, one statement per `;` at a line end; emails are redacted to roles there.

-- name: draft_get_table
select event_time, user_identity.email, identity_metadata.run_by, identity_metadata.run_as,
       action_name, request_params.full_name_arg as table_name, response.status_code
from system.access.audit
where event_date >= date(:since)
  and service_name = 'unityCatalog'
  and action_name = 'getTable'
  and request_params.full_name_arg like 'dbx_proof.bizdata.%'
order by event_time desc
limit 200;

-- name: draft_query_history
select start_time, executed_by, executed_as, client_application,
       statement_type, read_rows, produced_rows, statement_text
from system.query.history
where start_time >= :since
  and statement_text ilike '%dbx_proof.bizdata.%'
order by start_time desc
limit 200;

-- name: audit_actions_in_window
select service_name, action_name, count(*) as events
from system.access.audit
where event_time >= :since
group by service_name, action_name
order by events desc;

-- name: audit_bizdata_actions_and_keys
select action_name, user_identity.email, sort_array(map_keys(request_params)) as request_param_keys,
       count(*) as events
from system.access.audit
where event_time >= :since
  and (request_params.full_name_arg like 'dbx_proof.bizdata%'
       or request_params.table_full_name like 'dbx_proof.bizdata%'
       or request_params.securable_full_name like 'dbx_proof.bizdata%'
       or request_params.name like 'dbx_proof.bizdata%')
group by action_name, user_identity.email, sort_array(map_keys(request_params))
order by events desc;

-- name: query_history_clients
select executed_by, executed_as, client_application, count(*) as statements
from system.query.history
where start_time >= :since
  and statement_text ilike '%dbx_proof.bizdata.%'
group by executed_by, executed_as, client_application
order by statements desc;

-- name: freshness
select 'system.access.audit' as source, max(event_time) as latest, count(*) as rows_since
from system.access.audit where event_time >= :since
union all
select 'system.query.history', max(start_time), count(*)
from system.query.history where start_time >= :since;

-- name: audit_all_time
select min(event_time) as earliest, max(event_time) as latest, count(*) as rows_ever
from system.access.audit;

-- name: get_table_by_schema
select split(request_params.full_name_arg, '[.]')[0] || '.' || split(request_params.full_name_arg, '[.]')[1]
           as schema_name,
       count(*) as events, min(event_time) as first_event, max(event_time) as last_event
from system.access.audit
where event_time >= :since and action_name = 'getTable'
group by 1
order by events desc;

-- name: table_reads_by_action
select action_name, request_params.table_full_name as table_name, user_identity.email as identity,
       count(*) as events
from system.access.audit
where event_time >= :since
  and action_name in ('generateTemporaryTableCredential', 'metadataAndPermissionsSnapshot', 'getTable')
  and coalesce(request_params.table_full_name, request_params.full_name_arg) like 'dbx_proof.bizdata%'
group by 1, 2, 3
order by events desc;
