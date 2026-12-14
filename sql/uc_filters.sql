-- BizData's caller check (BizData-wt/caller-token db/caller.sql and db/rls.sql) as Unity Catalog row filters
-- and column masks on dbx_proof.bizdata. Applied by scripts/uc_setup.py, one statement per `;` at a line end.
--
-- The caller is current_user(), which Databricks authenticates (a user's email or a service principal's
-- application id); principal_identity maps it to a BizData principal_map sub. There is no token to verify.
-- An identity that isn't mapped gets null from current_person(), and null matches nothing.
--
-- The service group is checked with is_member(): on this workspace is_account_group_member() is false for
-- every group (evidence/feature-check.json), so the group has to be a workspace group.
--
-- The filter functions read owner-only, unfiltered copies in dbx_proof.bizdata_lookup, never the scoped tables:
-- Unity Catalog refuses a row filter or mask whose function reads another table that has a row filter or mask
-- (UNSUPPORTED_NESTED_ROW_OR_COLUMN_ACCESS_POLICY, evidence/uc-claims.json). The copies are built from the same
-- export as the scoped tables, so they must be rebuilt whenever engagement_access or time_entries change; no
-- service principal has any privilege on that schema.

create schema if not exists dbx_proof.bizdata_lookup
comment 'Owner-only, unfiltered lookups the bizdata filter functions read (nested row filters are not supported)';

create or replace table dbx_proof.bizdata_lookup.engagement_access as
select * from read_files('/Volumes/dbx_proof/bizdata/files/engagement_access.parquet', format => 'parquet');

create or replace table dbx_proof.bizdata_lookup.engagements as
select id, client_id from read_files('/Volumes/dbx_proof/bizdata/files/engagements.parquet', format => 'parquet');

create or replace table dbx_proof.bizdata_lookup.person_engagements as
select distinct person_id, engagement_id
from read_files('/Volumes/dbx_proof/bizdata/files/time_entries.parquet', format => 'parquet');

create or replace function dbx_proof.bizdata.current_person()
returns int
comment 'BizData current_person(): the person_id current_user() maps to, or null'
return (select m.person_id
        from dbx_proof.bizdata.principal_identity pi
        join dbx_proof.bizdata.principal_map m on m.sub = pi.sub
        where pi.identity = current_user());

-- engagement_access: BizData's policy exactly (person_id = current_person()), without the service bypass,
-- because Postgres returns a service principal only its own access rows.
create or replace function dbx_proof.bizdata.rf_engagement_access(person_id int)
returns boolean
return person_id = dbx_proof.bizdata.current_person();

-- engagements, time_entries, invoices, sow_line_items: the engagement is in the caller's engagement_access,
-- or the caller is in bizdata_service.
create or replace function dbx_proof.bizdata.rf_engagement(eid int)
returns boolean
return is_member('bizdata_service')
    or exists (select 1 from dbx_proof.bizdata_lookup.engagement_access ea
               where ea.engagement_id = eid
                 and ea.person_id = dbx_proof.bizdata.current_person());

-- clients: visible exactly when one of its engagements is.
create or replace function dbx_proof.bizdata.rf_client(cid int)
returns boolean
return exists (select 1 from dbx_proof.bizdata_lookup.engagements e
               where e.client_id = cid
                 and (is_member('bizdata_service')
                      or exists (select 1 from dbx_proof.bizdata_lookup.engagement_access ea
                                 where ea.engagement_id = e.id
                                   and ea.person_id = dbx_proof.bizdata.current_person())));

-- people: the caller, plus everyone who filed time on an engagement the caller can see.
create or replace function dbx_proof.bizdata.rf_person(pid int)
returns boolean
return pid = dbx_proof.bizdata.current_person()
    or exists (select 1 from dbx_proof.bizdata_lookup.person_engagements te
               where te.person_id = pid
                 and (is_member('bizdata_service')
                      or exists (select 1 from dbx_proof.bizdata_lookup.engagement_access ea
                                 where ea.engagement_id = te.engagement_id
                                   and ea.person_id = dbx_proof.bizdata.current_person())));

-- people.cost_rate and people.bill_rate: an addition, not a port (BizData hides whole rows instead). Real
-- values for bizdata_service, the person themselves, or a lead on an engagement the person filed time on.
create or replace function dbx_proof.bizdata.mask_rate(rate decimal(10,2), pid int)
returns decimal(10,2)
return case
    when is_member('bizdata_service') then rate
    when pid = dbx_proof.bizdata.current_person() then rate
    when exists (select 1 from dbx_proof.bizdata_lookup.person_engagements te
                 join dbx_proof.bizdata_lookup.engagement_access ea on ea.engagement_id = te.engagement_id
                 where te.person_id = pid
                   and ea.person_id = dbx_proof.bizdata.current_person()
                   and ea.role = 'lead') then rate
    else null
end;

alter table dbx_proof.bizdata.engagement_access set row filter dbx_proof.bizdata.rf_engagement_access on (person_id);
alter table dbx_proof.bizdata.engagements set row filter dbx_proof.bizdata.rf_engagement on (id);
alter table dbx_proof.bizdata.time_entries set row filter dbx_proof.bizdata.rf_engagement on (engagement_id);
alter table dbx_proof.bizdata.invoices set row filter dbx_proof.bizdata.rf_engagement on (engagement_id);
alter table dbx_proof.bizdata.sow_line_items set row filter dbx_proof.bizdata.rf_engagement on (engagement_id);
alter table dbx_proof.bizdata.clients set row filter dbx_proof.bizdata.rf_client on (id);
alter table dbx_proof.bizdata.people set row filter dbx_proof.bizdata.rf_person on (id);
alter table dbx_proof.bizdata.people alter column cost_rate set mask dbx_proof.bizdata.mask_rate using columns (id);
alter table dbx_proof.bizdata.people alter column bill_rate set mask dbx_proof.bizdata.mask_rate using columns (id);
