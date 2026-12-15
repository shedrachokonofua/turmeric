//! Native restricted read surfaces (spec §10, §11): one closed credential per
//! normalized effective access restriction.
//!
//! The project reader ([`crate::ensure_project`]) is restricted only by
//! `project_id`. A subject with at least one access-policy assignment resolves
//! to [`EffectiveAccess`] with a [`Restrictions`] value: mandatory typed
//! data-view predicates, hidden physical event columns and hidden raw
//! event/person JSON keys. This module provisions a second, closed ClickHouse
//! credential that enforces exactly that restriction natively.
//!
//! # Chosen implementation
//!
//! ClickHouse has no column masks, and a view executes with the invoker's
//! privileges, so a plain view over `turmeric.events` would force the reader to
//! hold `SELECT` on the raw JSON columns it is meant to hide. The tested
//! implementation therefore splits enforcement by what ClickHouse enforces
//! natively:
//!
//! - **Row population** is a per-user row policy whose `USING` expression is
//!   `project_id = '<project>'` intersected with every mandatory predicate.
//!   Policies evaluate on the raw table columns without consulting the
//!   invoker's column grants, so a predicate over `properties` stays exact even
//!   though the reader never sees the raw JSON. Person predicates use the
//!   compiler's latest-nonempty-profile rule through a per-surface
//!   `person_pass` dictionary (a dictionary lookup inside a policy is
//!   grant-checked, so the reader is granted `dictGet` on that dictionary and
//!   nothing else). The dictionary reloads at its 60–120 s lifetime; each
//!   reload scans the project's events once, and a miss inside that window
//!   fails closed. A predicate is evaluated on the intended raw input before
//!   any mask, never on sanitized output.
//! - **Hidden physical columns** are absent from the reader's column grants and
//!   projected as typed `NULL` by the surface view, so `SELECT *` returns
//!   nulls while a direct read of the raw column is refused by the server.
//! - **Hidden JSON keys** are removed by sanitizer `MATERIALIZED` columns on
//!   `turmeric.events` (one per namespace in use). Key names live in the
//!   private ungranted `turmeric_internal.hidden_key_rows` table and the
//!   `turmeric.hidden_keys` dictionary, never in the shared table definition,
//!   so `create_table_query` names only the dictionary. The writer needs
//!   `dictGet ON turmeric.hidden_keys`; the restricted reader has no grant on
//!   it.
//!   Parts written before the column
//!   existed are backfilled with `MATERIALIZE COLUMN` before the surface is
//!   ready: ClickHouse otherwise
//!   evaluates the expression on read with the reader's privileges, which lack
//!   the raw JSON grant and would yield an empty document. The surface view
//!   projects the sanitized column under the
//!   original name, so the compiler's single property projection and its
//!   `properties` / `person_properties` contract are unchanged. A sanitized
//!   document is value-faithful on every visible key (ClickHouse's JSON parser may
//!   normalize number text, exactly as `JSONExtract` does for the project
//!   reader) and contains no hidden key at all: raw JSON, `JSONExtract*`, and
//!   key enumeration cannot recover the value or the key name. A sanitized
//!   person profile keeps only whether its raw document was empty, not any
//!   hidden key or value, so the compiler's latest-nonempty-profile selection
//!   picks the newest profile even when every one of its keys was hidden.
//! - **Everything else is denied by privilege.** The surface database contains
//!   the `events` and `replay_index` views plus ungranted support objects
//!   (`person_pass_source`, `person_pass` and `person_pass_secret` when
//!   needed; `replay_admitted_mv`, `replay_excluded_mv` and
//!   `eligible_sessions` always). The reader is granted column-level `SELECT`
//!   on the canonical fourteen-column event projection, full `SELECT` on the
//!   five definition mirrors it needs to resolve definitions under the same
//!   project policies, `SELECT` on both surface views, and `dictGet` on the
//!   project identity dictionary plus the surface person dictionary. The raw
//!   shared replay index and the private admission state are never granted.
//!   The unrestricted shared role is never granted. `sessions`, the channel
//!   tables other than `replay_index`, `usage_daily`, `person_distinct_id`,
//!   the global and other-project dictionaries, every `system.*` table,
//!   settings manipulation and `remote`/`url`/`file`/`s3`/`postgres`-class
//!   sources are unreachable. A precomputed aggregate over excluded rows is
//!   therefore never exposed; allowed session analyses recompute from the
//!   surface events. The definer replay projection joins a per-surface
//!   eligibility state whose markers are written synchronously by
//!   materialized views, so one visible event cannot authorize a mixed
//!   session's index, gap counts or assets.
//! - **Limits are held.** The reader binds the shared `turmeric_ro` profile
//!   (readonly, execution/memory/row caps). Restricted users share one quota
//!   per project with that project's reader, and the project reader leaves the
//!   shared role quota while the project quota exists, so a policy does not
//!   multiply (one bucket, not one per user) or silently reset the project
//!   allowance (it moves, documented in spec §10). Provisioning is capped at
//!   64 surfaces globally, 8 per project and 64 shared sanitizer columns.
//!   Every required full-table sanitizer backfill — a missing column, a drifted
//!   kind or a changed expression — is limited to 4 per project and 16
//!   cluster-wide in a rolling hour. The preflight checks both budgets and the
//!   live-column ceiling before hidden-key rows or sanitizer DDL, and the
//!   ledger survives deprovisioning. An exact ready column is free, and an
//!   interrupted pending rewrite resumes without a second charge because the
//!   original reservation already paid for that rewrite. A surface beyond a
//!   cap fails closed rather than growing shared-table state or I/O without
//!   bound.
//!
//! # Descriptor and readiness
//!
//! [`RestrictedDescriptor`] is the closed, nonsecret interface shared with the
//! operational bootstrap and the query compiler: the surface and its
//! credential selector, the authorized project, the effective authority
//! id+revision it was provisioned for, the restriction digest, the
//! provisioner's enforcement contract revision, and the canonical safe
//! source/identity names. No document, token, or password chooses or appears
//! in it. The surface name is derived here from the project, normalized
//! restrictions and surface layout revision; callers cannot name it. Native
//! DDL is not atomic, so [`restricted_descriptor`] returns `Some` only after
//! every object, policy, dictionary, sanitizer backfill and grant re-checks; a
//! failed or partial provision never becomes ready, and
//! [`RestrictedDescriptor::matches`] refuses a descriptor once the effective
//! authority or enforcement contract revision changes.
//!
//! # Limitations
//!
//! - The sanitizer columns and the identity dictionary are shared-table objects:
//!   each distinct restriction set adds at most two materialized columns to
//!   `turmeric.events`, and inserts compute them. A full-table
//!   `MATERIALIZE COLUMN` is limited by the private rolling-hour ledger (four
//!   per project, sixteen cluster-wide) and the live-column ceiling, checked
//!   before surface DDL; the ledger survives deprovisioning, and every
//!   required backfill — including a changed expression — consumes it. An
//!   exact ready column is free and an interrupted pending rewrite resumes
//!   from the reservation it already made. Surfaces are per normalized
//!   restriction set, not per subject, so subjects with identical restrictions
//!   share one credential.
//! - Person predicates are served by a dictionary with `LIFETIME(MIN 60 MAX 120)`
//!   whose source aggregates the latest nonempty profile per resolved identity.
//!   Its reload scans the project's events once per 60–120 s lifetime; a
//!   surface without person predicates pays none of that. Within the window a
//!   row's membership may lag identity merges or profile changes, and a miss
//!   fails closed (the row is excluded), matching the eventual consistency of
//!   the identity dictionaries.
//! - `sessions`, `usage_daily` and the channel tables other than
//!   `replay_index` are deliberately denied rather than masked: their aggregate
//!   states cannot be re-filtered by an outer event predicate. Allowed analyses
//!   recompute from the surface events. `replay_index` is the exception because
//!   its rows are session metadata, not an aggregate: a definer projection
//!   join admits a session only when at least one of its events is inside the
//!   data view and none was ever excluded. The admission markers are appended
//!   synchronously by the writer and survive event TTL, so a session that
//!   becomes mixed is denied at the next query. A session with no admitted
//!   rows is invisible, and a mixed session is invisible too.

use std::collections::BTreeSet;

use clickhouse::Client;
use sha2::{Digest, Sha256};
use turmeric_control::Project;
use turmeric_query::{
    ColumnSelector, EffectiveAccess, EffectiveScope, FilterOperator, FilterSource, FilterValue,
    KeySelector, Parameter, PropertyAccess, PropertyFilter, Restrictions, predicate_on,
};
use uuid::Uuid;

use crate::{
    Credentials, DATABASE, Error, Limits, MAX_PASSWORD_BYTES, PROFILE, QUOTA_INTERVAL_SECS, Result,
    assign_quota, generate_password, ident, identity_dictionary_ddl, identity_dictionary_name,
    literal, user_name, validate_ch_project_id,
};

/// The enforcement contract revision recorded in every restricted descriptor.
///
/// Bump it whenever an already published surface would enforce or sanitize
/// stored values differently in a way the previous binary cannot serve, so a
/// credential built for the old enforcement is never reused. A change to the
/// surface's view, policy, dictionary or grant *shape* must also bump
/// `SURFACE_LAYOUT_REVISION`, which is part of the derived surface name: that
/// creates a new surface and retires the old one.
///
/// An expression-only sanitizer change keeps the surface name, view, grants,
/// column name and credential, but still advances this revision.
/// `MATERIALIZED` values already stored in existing parts were computed by the
/// previous expression; `MODIFY COLUMN` does not recompute them. Until sync has
/// backfilled every part and readiness has re-checked the result, the old
/// descriptor must not select the surface. An interrupted rewrite is safe to
/// resume, but not safe to serve: on-read evaluation under the restricted grant
/// yields an empty document, and readiness refuses the pending marker.
pub const RESTRICTED_SCHEMA_REVISION: u64 = 8;

/// Revision of the surface object layout (view, policy, dictionary, grants and
/// column names). It is part of the derived surface name, so moving it creates
/// a new surface; a sanitizer-expression change keeps it.
const SURFACE_LAYOUT_REVISION: u64 = 7;
/// Prefix of a restricted surface database, user and row policy.
pub const SURFACE_PREFIX: &str = "turmeric_r_";

/// Hard ceilings on provisioned restricted surfaces and shared-table sanitizer
/// columns. Together with the rolling materialization ledger they bound
/// cross-tenant column growth, full-table rewrites and their frequency; a
/// refused provision fails closed. The surface ceiling counts distinct
/// restriction sets, not physical surfaces left behind by one retiring
/// enforcement revision.
const MAX_RESTRICTED_SURFACES: u64 = 64;
const MAX_RESTRICTED_SURFACES_PER_PROJECT: u64 = 8;
const MAX_SANITIZER_COLUMNS: u64 = 64;
/// Prefix of the per-project shared quota restricted readers use.
pub const PROJECT_QUOTA_PREFIX: &str = "turmeric_rq_";

/// Definition mirrors the compiler reads for definitions; they carry no
/// restricted values, only the project guard applies.
const MIRRORS: [&str; 5] = [
    "virtual_events",
    "property_rules",
    "lookup_tables",
    "lookup_rows",
    "endpoint_patterns",
];

/// Per-surface materialized views that remember every admitted and every
/// excluded event for the life of the surface. They feed the private
/// `replay_session_state` table synchronously as the writer inserts events, so
/// a session that becomes mixed is denied at the next query rather than after
/// a dictionary lifetime.
const REPLAY_ADMITTED_VIEW: &str = "replay_admitted_mv";
const REPLAY_EXCLUDED_VIEW: &str = "replay_excluded_mv";
/// The ungranted view the definer replay projection joins.
const ELIGIBLE_SESSIONS_VIEW: &str = "eligible_sessions";
/// The private shared admission state. It lives outside `turmeric` so neither
/// the reader nor shared-role enumeration can reach it.
const REPLAY_SESSION_STATE: &str = "replay_session_state";

/// How long a `person_pass` dictionary may serve a loaded value, in seconds.
const PERSON_PASS_LIFETIME_MIN: u64 = 60;
const PERSON_PASS_LIFETIME_MAX: u64 = 120;

/// Canonical safe logical source and identity names for one surface. The
/// compiler swaps only the table and dictionary names into otherwise unchanged
/// compiled SQL.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RestrictedSources {
    /// The event projection: `<surface>.events`.
    pub events: String,
    /// The identity dictionary to resolve distinct ids through.
    pub identity: String,
    /// The replay metadata projection: `<surface>.replay_index`.
    ///
    /// A project reader reads `turmeric.replay_index`. A restricted reader
    /// reads the surface view, whose base-table row policy admits only
    /// sessions whose complete event set is inside the mandatory data view.
    /// `#[serde(default)]` lets a version-2 document written before this
    /// source existed parse; such an entry never matches a fresh descriptor
    /// because the expected source is nonempty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub replay: String,
}

/// The closed, nonsecret capability descriptor for one normalized restricted
/// access context.
///
/// It couples the authorized project, the effective authority id and revision
/// it was provisioned for, the restriction digest, the applied provisioner
/// schema revision, the canonical source/identity mapping and the credential
/// selector (the ClickHouse user). It never carries a password.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RestrictedDescriptor {
    /// The authenticated project's `ch_project_id`.
    pub project: String,
    /// The authorized control-plane project id.
    pub project_id: Uuid,
    /// Surface database, row-policy name and credential selector.
    pub user: String,
    /// Authorized effective authority id at provision time.
    pub authority_id: String,
    /// Authorized effective authority revision at provision time.
    pub authority_revision: i64,
    /// Digest of the normalized restrictions the surface enforces.
    pub restriction_digest: String,
    /// Enforcement contract revision recorded when the descriptor was built.
    pub schema_revision: u64,
    /// Canonical safe source and identity mapping.
    pub sources: RestrictedSources,
}

impl RestrictedDescriptor {
    /// The surface database name (also the user and row-policy name).
    pub fn surface(&self) -> &str {
        &self.user
    }

    /// The qualified, quoted name of the surface's event view: the canonical
    /// projection a restricted reader compiles against, with the sanitized
    /// `properties` and no stored property column.
    pub fn events_view(&self) -> String {
        format!("{}.events", ident(self.surface()))
    }

    /// Whether this descriptor still describes `access` for `ch_project_id`:
    /// the same project, the same normalized restrictions, the current
    /// authority id and revision, and this provisioner's enforcement contract
    /// revision. A changed binding, policy version, restriction set or
    /// sanitizer expression makes it stale.
    pub fn matches(&self, ch_project_id: &str, access: &EffectiveAccess) -> bool {
        if self.project != ch_project_id
            || self.project_id != access.project_id
            || self.authority_id != access.authority.id
            || self.authority_revision != access.authority.revision
            || self.schema_revision != RESTRICTED_SCHEMA_REVISION
        {
            return false;
        }
        let Ok(scope) = restricted_scope(access) else {
            return false;
        };
        let Ok(normalized) = Normalized::new(scope) else {
            return false;
        };
        let Ok((surface, digest)) = normalized.identity(ch_project_id) else {
            return false;
        };
        self.user == surface
            && self.restriction_digest == digest
            && self.sources == normalized.sources(&surface, ch_project_id)
    }
}

/// The normalized restrictions of a restricted context, or a deliberate error
/// for an unrestricted one. An unassigned subject is the existing project
/// isolation: it reads through the project reader, not a restricted surface.
fn restricted_scope(access: &EffectiveAccess) -> Result<&Restrictions> {
    match &access.scope {
        EffectiveScope::Restricted(restrictions) => Ok(restrictions),
        EffectiveScope::Unrestricted => Err(Error::Unrestricted),
    }
}

/// Canonical digest of one project's normalized restriction set. Order of
/// selectors and predicates never changes the digest; a changed project does.
pub fn restricted_restriction_digest(ch_project_id: &str, restrictions: &Restrictions) -> String {
    // Unsupported restrictions cannot be normalized; the digest then covers the
    // validated shape only, and provisioning reports the explicit error.
    let normalized =
        Normalized::new(restrictions).unwrap_or_else(|_| Normalized::raw(restrictions));
    normalized.digest(ch_project_id)
}

/// The surface name and restriction digest for one restricted context, without
/// touching ClickHouse. Both are derived from trusted inputs only.
pub fn restricted_surface_name(
    ch_project_id: &str,
    restrictions: &Restrictions,
) -> Result<(String, String)> {
    validate_ch_project_id(ch_project_id)?;
    Normalized::new(restrictions)?.identity(ch_project_id)
}

/// Canonically ordered restrictions with the JSON-key namespaces split for the
/// sanitizer and predicate builders.
struct Normalized {
    predicates: Vec<PropertyFilter>,
    hidden_columns: Vec<ColumnSelector>,
    hidden_keys: Vec<KeySelector>,
}

impl Normalized {
    fn new(restrictions: &Restrictions) -> Result<Self> {
        for filter in &restrictions.predicates {
            match filter.source {
                FilterSource::Event | FilterSource::Person => {}
                FilterSource::Group => {
                    return Err(Error::UnsupportedRestriction(
                        "group data-view predicates; no group store exists in this version"
                            .to_owned(),
                    ));
                }
            }
            if filter.group_type.is_some() {
                return Err(Error::UnsupportedRestriction(
                    "group data-view predicates; no group store exists in this version".to_owned(),
                ));
            }
            for value in &filter.values {
                if let FilterValue::Number(number) = value
                    && !number.is_finite()
                {
                    return Err(Error::UnsupportedRestriction(
                        "non-finite numeric predicate value".to_owned(),
                    ));
                }
            }
        }
        let mut predicates = restrictions.predicates.clone();
        predicates.sort_by_cached_key(canonical_filter);
        predicates.dedup_by(|left, right| canonical_filter(left) == canonical_filter(right));
        let mut hidden_columns = restrictions.hidden_columns.clone();
        hidden_columns.sort_by_key(|column| column.as_str());
        hidden_columns.dedup_by(|left, right| left.as_str() == right.as_str());
        let mut hidden_keys = restrictions.hidden_keys.clone();
        for key in &hidden_keys {
            if matches!(key, KeySelector::Group { .. }) {
                return Err(Error::UnsupportedRestriction(
                    "group hidden keys; no group store exists in this version".to_owned(),
                ));
            }
        }
        hidden_keys.sort_by_cached_key(ToString::to_string);
        hidden_keys.dedup_by(|left, right| left.to_string() == right.to_string());
        Ok(Self {
            predicates,
            hidden_columns,
            hidden_keys,
        })
    }

    /// Order-independent form for digesting a restriction set that cannot be
    /// provisioned, so [`restricted_restriction_digest`] stays total.
    fn raw(restrictions: &Restrictions) -> Self {
        let mut predicates = restrictions.predicates.clone();
        predicates.sort_by_cached_key(canonical_filter);
        predicates.dedup_by(|left, right| canonical_filter(left) == canonical_filter(right));
        let mut hidden_columns = restrictions.hidden_columns.clone();
        hidden_columns.sort_by_key(|column| column.as_str());
        hidden_columns.dedup_by(|left, right| left.as_str() == right.as_str());
        let mut hidden_keys = restrictions.hidden_keys.clone();
        hidden_keys.sort_by_cached_key(ToString::to_string);
        hidden_keys.dedup_by(|left, right| left.to_string() == right.to_string());
        Self {
            predicates,
            hidden_columns,
            hidden_keys,
        }
    }

    fn event_predicates(&self) -> Vec<&PropertyFilter> {
        self.predicates
            .iter()
            .filter(|filter| filter.source == FilterSource::Event)
            .collect()
    }

    fn person_predicates(&self) -> Vec<&PropertyFilter> {
        self.predicates
            .iter()
            .filter(|filter| filter.source == FilterSource::Person)
            .collect()
    }

    /// Hidden raw event-property keys, in canonical order.
    fn event_keys(&self) -> Vec<&str> {
        self.hidden_keys
            .iter()
            .filter_map(|key| match key {
                KeySelector::Event(key) => Some(key.as_str()),
                _ => None,
            })
            .collect()
    }

    /// Hidden raw person-property keys, in canonical order.
    fn person_keys(&self) -> Vec<&str> {
        self.hidden_keys
            .iter()
            .filter_map(|key| match key {
                KeySelector::Person(key) => Some(key.as_str()),
                _ => None,
            })
            .collect()
    }

    fn hidden(&self, column: ColumnSelector) -> bool {
        self.hidden_columns.contains(&column)
    }

    fn digest(&self, ch_project_id: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(b"turmeric.restricted.restrictions.v1\n");
        hasher.update(ch_project_id.as_bytes());
        hasher.update(b"\n");
        for column in &self.hidden_columns {
            hasher.update(b"column\t");
            hasher.update(column.as_str().as_bytes());
            hasher.update(b"\n");
        }
        for key in &self.hidden_keys {
            let text = key.to_string();
            // A tab or newline in the selector would let two different key
            // sets produce the same digest stream. Such a key cannot come
            // from a validated policy, but the library type is public, so
            // only that key takes the length-prefixed form; every ordinary
            // selector keeps the original encoding and therefore its surface
            // name across this change.
            if text.bytes().any(|byte| byte == b'\t' || byte == b'\n') {
                hasher.update(b"key-escaped\t");
                digest_field(&mut hasher, text.as_bytes());
            } else {
                hasher.update(b"key\t");
                hasher.update(text.as_bytes());
                hasher.update(b"\n");
            }
        }
        for filter in &self.predicates {
            hasher.update(b"predicate\t");
            hasher.update(canonical_filter(filter).as_bytes());
            hasher.update(b"\n");
        }
        hex(&hasher.finalize())
    }

    /// The surface name and its restriction digest for one project.
    fn identity(&self, ch_project_id: &str) -> Result<(String, String)> {
        validate_ch_project_id(ch_project_id)?;
        let digest = self.digest(ch_project_id);
        let mut hasher = Sha256::new();
        hasher.update(b"turmeric.restricted.surface.v1\n");
        hasher.update(ch_project_id.as_bytes());
        hasher.update(b"\n");
        hasher.update(SURFACE_LAYOUT_REVISION.to_be_bytes());
        hasher.update(b"\n");
        hasher.update(digest.as_bytes());
        let suffix = hex(&hasher.finalize())[..12].to_owned();
        Ok((
            format!("{SURFACE_PREFIX}{}{suffix}", project_prefix(ch_project_id)),
            digest,
        ))
    }

    fn sources(&self, surface: &str, ch_project_id: &str) -> RestrictedSources {
        RestrictedSources {
            events: format!("{surface}.events"),
            identity: identity_dictionary_name(ch_project_id),
            replay: format!("{surface}.replay_index"),
        }
    }
}

/// Writes one field as its byte length followed by its bytes, so a value that
/// contains the field separator of another encoding cannot change the field
/// boundaries. Two restriction sets hash equal only when their fields are
/// identical in canonical order.
fn digest_field(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

/// Canonical serialization of one predicate: values are order-insensitive
/// (`is` compares a set), so they sort by their own JSON before digesting.
fn canonical_filter(filter: &PropertyFilter) -> String {
    let mut copy = filter.clone();
    copy.values
        .sort_by_cached_key(|value| serde_json::to_string(value).unwrap_or_else(|_| String::new()));
    serde_json::to_string(&copy).unwrap_or_else(|_| String::new())
}

fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push_str(&format!("{byte:02x}"));
    }
    text
}

/// The ClickHouse column a hidable physical selector names.
fn physical(selector: ColumnSelector) -> &'static str {
    selector
        .as_str()
        .strip_prefix("events.")
        .expect("every column selector is namespaced under events")
}

/// The ClickHouse type a hidden column is projected as, for a typed NULL. A
/// `Map` cannot be nullable, so it projects the bare NULL; both read as SQL
/// NULL through the surface.
fn column_type(selector: ColumnSelector) -> &'static str {
    match selector {
        ColumnSelector::EventsUuid => "UUID",
        ColumnSelector::EventsTs
        | ColumnSelector::EventsClientTs
        | ColumnSelector::EventsReceivedAt => "DateTime64(3, 'UTC')",
        _ => "String",
    }
}

/// Sanitizer column name for one JSON namespace of a surface.
fn sanitizer_column(surface: &str, person: bool) -> String {
    let suffix = surface.strip_prefix(SURFACE_PREFIX).unwrap_or(surface);
    format!("trp_{suffix}_{}", if person { "pp" } else { "p" })
}

/// The sanitizer comment: marks the object as this provisioner's and pins the
/// expression so a changed definition is re-created rather than silently kept.
fn sanitizer_comment(surface: &str, expression: &str) -> String {
    format!(
        "turmeric-restricted:{surface}:{}",
        &hex(&{
            let mut hasher = Sha256::new();
            hasher.update(expression.as_bytes());
            hasher.finalize()
        })[..16]
    )
}

/// The ready marker written only after the sanitizer has been materialized
/// into existing parts. A pending column (base comment) is never ready.
fn sanitizer_ready_comment(surface: &str, expression: &str) -> String {
    format!("{}:ready", sanitizer_comment(surface, expression))
}

/// A `MATERIALIZED` expression removing the keys listed in the shared
/// ungranted hidden-key dictionary from JSON column `column`, re-encoding each
/// surviving key with proper JSON escaping. Values are the raw sub-documents,
/// so visible values round-trip; ClickHouse's JSON parser may normalize number
/// text, exactly as `JSONExtract` does for the project reader. The project gate
/// runs before that parse, so other tenants parse only the empty string. Empty
/// or unparseable input yields `{}` rather than an error.
///
/// With `snapshot_presence`, a raw document other than `{}` keeps a leading
/// space inside the sanitized object. A person profile whose only keys were
/// hidden therefore still reads as the latest nonempty profile: the compiler's
/// `person_properties != '{}'` selection picks it instead of resurrecting an
/// older visible profile, while every JSON accessor treats the object as empty.
/// The marker carries no key, value or key count. Raw `{}` keeps exactly `{}`,
/// so the documented nonempty fallback still applies to an empty newer profile.
///
/// The key names are rows in `turmeric_internal.hidden_key_rows`, never part
/// of this expression: `create_table_query` is readable through
/// `system.tables`, and shared sanitizer columns would otherwise print every
/// project's hidden selectors. The dictionary is ungranted to the reader; the
/// writer needs `dictGet ON turmeric.hidden_keys` for new inserts.
fn sanitized_json(
    column: &str,
    surface: &str,
    namespace: &str,
    project: &str,
    snapshot_presence: bool,
) -> String {
    let dictionary = literal(&format!("{DATABASE}.{HIDDEN_KEY_DICTIONARY}"));
    let project = literal(project);
    let prefix = if snapshot_presence {
        format!("if(project_id = {project}, if({column} != '{{}}', '{{ ', '{{'), '{{')")
    } else {
        "'{'".to_owned()
    };
    format!(
        "concat({prefix}, arrayStringConcat(arrayMap(t -> concat(toJSONString(t.1), ':', t.2), arrayFilter(t -> (NOT dictGetOrDefault({dictionary}, 'hidden', tuple({surface}, {namespace}, t.1), toUInt8(0))), JSONExtractKeysAndValuesRaw(if(project_id = {project}, {column}, '')))), ','), '}}')",
        prefix = prefix,
        dictionary = dictionary,
        surface = literal(surface),
        namespace = literal(namespace)
    )
}

/// Renders one predicate value as an escaped ClickHouse literal. This is the
/// provisioning transport only: predicate data is typed and validated, never
/// SQL text.
fn literal_parameter(value: Parameter) -> String {
    match value {
        Parameter::String(value) => literal(&value),
        Parameter::Int64(value) => value.to_string(),
        Parameter::UInt32(value) => value.to_string(),
        Parameter::UInt64(value) => value.to_string(),
        Parameter::Float64(value) => {
            debug_assert!(value.is_finite(), "validated predicate numbers are finite");
            format!("{value}")
        }
        Parameter::Bool(value) => u8::from(value).to_string(),
    }
}

/// One mandatory person predicate as a boolean expression over the latest
/// nonempty profile `json`. `is_not_set` is the compiler's `NOT IN` membership,
/// so it becomes `NOT (is_set)` over the same profile.
fn person_terms(predicates: &[&PropertyFilter], json: &str) -> Result<Vec<String>> {
    let mut terms = Vec::with_capacity(predicates.len());
    for filter in predicates {
        let negated = filter.operator == FilterOperator::IsNotSet;
        let mut effective = (*filter).clone();
        if negated {
            effective.operator = FilterOperator::IsSet;
        }
        let predicate = predicate_on(
            json,
            &effective.key,
            &effective,
            FilterSource::Person,
            PropertyAccess::StoredColumns,
            &mut literal_parameter,
        )?;
        terms.push(if negated {
            format!("NOT ({predicate})")
        } else {
            format!("({predicate})")
        });
    }
    Ok(terms)
}

/// The `USING` expression of the surface's event row policy: the project guard,
/// every event predicate on the raw JSON, and the person-predicate membership
/// check. Evaluated on the intended raw inputs, before any mask.
fn events_policy_using(
    ch_project_id: &str,
    surface: &str,
    normalized: &Normalized,
    person_secret: Option<&str>,
) -> Result<String> {
    let mut parts = vec![format!("project_id = {}", literal(ch_project_id))];
    for filter in normalized.event_predicates() {
        // The policy runs on turmeric.events, which carries the stored copies.
        // A hidden allowlisted key is still absent from the surface view, so
        // the reader's SELECT cannot name the column. The compiler has no
        // source for that view yet; when it does, it must not name prop_*.
        let predicate = predicate_on(
            "properties",
            &filter.key,
            filter,
            FilterSource::Event,
            PropertyAccess::StoredColumns,
            &mut literal_parameter,
        )?;
        parts.push(format!("({predicate})"));
    }
    let terms = person_terms(&normalized.person_predicates(), "properties")?;
    if !terms.is_empty() {
        let secret = person_secret.ok_or_else(|| {
            Error::UnsupportedRestriction("person predicate has no surface secret".to_owned())
        })?;
        let identity = turmeric_protocol::identity::resolution_sql(ch_project_id, "distinct_id")
            .map_err(|error| Error::UnsupportedRestriction(error.to_string()))?;
        parts.push(format!(
            "dictGetOrDefault({}, 'allowed', tuple({identity}, {}), 0) = 1",
            literal(&format!("{surface}.person_pass")),
            literal(secret)
        ));
    }
    Ok(parts.join(" AND "))
}

/// The `SOURCE` query of the surface's `person_pass` dictionary: one row per
/// identity in the project (mapped ids and raw distinct ids, so an unmapped
/// identity is present too) with the conjunction of the normalized person
/// predicates evaluated over its latest nonempty profile, or `{}` when it has
/// none. This mirrors the compiler's `IN (SELECT person ... argMax(...))`
/// membership server-side, without exposing a profile.
fn person_pass_source(
    ch_project_id: &str,
    normalized: &Normalized,
    secret: &str,
) -> Result<String> {
    let terms = person_terms(
        &normalized.person_predicates(),
        "ifNull(profiles.properties, '{}')",
    )?;
    let conjunction = terms.join(" AND ");
    let ids = format!(
        "project_id = {} AND expire_at > now()",
        literal(ch_project_id)
    );
    Ok(format!(
        "SELECT ids.person AS person, {secret} AS secret, toUInt8({conjunction}) AS allowed \
         FROM ( \
             SELECT DISTINCT distinct_id AS person \
             FROM {DATABASE}.person_distinct_id FINAL WHERE {ids} \
             UNION DISTINCT \
             SELECT DISTINCT person_id AS person \
             FROM {DATABASE}.person_distinct_id FINAL WHERE {ids} \
             UNION DISTINCT \
             SELECT DISTINCT distinct_id AS person \
             FROM {DATABASE}.events WHERE project_id = {project} \
         ) AS ids \
        LEFT JOIN ( \
             SELECT {identity} AS person, \
                    argMax(e.person_properties, tuple(e.ts, e.uuid)) AS properties \
             FROM {DATABASE}.events AS e \
             WHERE e.project_id = {project} AND e.person_properties != '{{}}' \
             GROUP BY person \
         ) AS profiles ON profiles.person = ids.person",
        identity = turmeric_protocol::identity::resolution_sql(ch_project_id, "e.distinct_id")
            .map_err(|error| Error::UnsupportedRestriction(error.to_string()))?,
        secret = literal(secret),
        project = literal(ch_project_id)
    ))
}

/// `SELECT` for one per-surface admission marker. `admitted` selects the
/// surface event predicate, its complement selects the excluded marker. The
/// materialized view runs with the provisioner's privileges and writes to the
/// private state table, so the writer keeps only its existing event insert.
fn replay_state_view_source(
    ch_project_id: &str,
    surface: &str,
    normalized: &Normalized,
    person_secret: Option<&str>,
    admitted: bool,
) -> Result<String> {
    let policy = events_policy_using(ch_project_id, surface, normalized, person_secret)?;
    let filter = if admitted {
        format!("({policy})")
    } else {
        format!("NOT ({policy})")
    };
    let (yes, no) = if admitted {
        ("toUInt8(1)", "toUInt8(0)")
    } else {
        ("toUInt8(0)", "toUInt8(1)")
    };
    Ok(format!(
        "SELECT {surface} AS surface, project_id, session_id, \
         maxState({yes}) AS admitted, maxState({no}) AS excluded \
         FROM {DATABASE}.events \
         WHERE project_id = {project} AND {filter} \
         GROUP BY project_id, session_id",
        surface = literal(surface),
        project = literal(ch_project_id)
    ))
}

/// The ungranted view the replay projection joins: the sessions with at least
/// one admitted event and no excluded event ever recorded for this surface.
/// The state rows are markers written by the materialized views, so an
/// excluded event keeps the session mixed after the event itself expires.
fn eligible_sessions_query(surface: &str, ch_project_id: &str) -> String {
    format!(
        "SELECT session_id FROM {INTERNAL_DATABASE}.{REPLAY_SESSION_STATE} \
         WHERE surface = {surface} AND project_id = {project} \
         GROUP BY session_id \
         HAVING maxMerge(admitted) > 0 AND maxMerge(excluded) = 0",
        surface = literal(surface),
        project = literal(ch_project_id)
    )
}

/// The definer projection of one session's replay metadata. It joins the raw
/// index with the live eligibility view, returns only the trailing chunk
/// segment instead of the session-bearing object key, and masks `session_id`
/// when the policy hides the event column. The reader receives SELECT on this
/// view only; the base table and the eligibility view stay ungranted.
fn replay_view_query(surface: &str, ch_project_id: &str, normalized: &Normalized) -> String {
    let session = if normalized.hidden(ColumnSelector::EventsSessionId) {
        "CAST(NULL, 'Nullable(String)') AS session_id"
    } else {
        "r.session_id AS session_id"
    };
    format!(
        "SELECT r.project_id AS project_id, {session}, r.seq AS seq, \
         arrayElement(splitByChar('/', r.object_key), -1) AS chunk, \
         r.first_ts AS first_ts,r.last_ts AS last_ts,r.asset_refs AS asset_refs \
         FROM {DATABASE}.replay_index AS r \
         INNER JOIN {surface}.{ELIGIBLE_SESSIONS_VIEW} AS e \
         ON e.session_id = r.session_id \
         WHERE r.project_id = {project}",
        project = literal(ch_project_id)
    )
}

/// The surface view's `SELECT` list: the canonical fourteen-column projection
/// (project guard included), hidden physical columns as typed NULL, and each
/// JSON column sanitized under its own original name when keys are hidden.
fn surface_projection(surface: &str, normalized: &Normalized) -> String {
    let mut columns = Vec::with_capacity(ColumnSelector::ALL.len() + 1);
    columns.push("project_id".to_owned());
    for selector in ColumnSelector::ALL {
        let name = physical(selector);
        if normalized.hidden(selector) {
            if selector == ColumnSelector::EventsGroups {
                columns.push(format!("NULL AS {name}"));
            } else {
                columns.push(format!(
                    "CAST(NULL, {}) AS {name}",
                    literal(&format!("Nullable({})", column_type(selector)))
                ));
            }
            continue;
        }
        match selector {
            ColumnSelector::EventsProperties if !normalized.event_keys().is_empty() => {
                columns.push(format!("{} AS {name}", sanitizer_column(surface, false)));
            }
            ColumnSelector::EventsPersonProperties if !normalized.person_keys().is_empty() => {
                columns.push(format!("{} AS {name}", sanitizer_column(surface, true)));
            }
            _ => columns.push(name.to_owned()),
        }
    }
    columns.join(", ")
}

/// The columns the surface reader may `SELECT` on `turmeric.events`: the
/// project guard, every visible physical column, and the sanitizer columns in
/// place of raw JSON columns whose keys are hidden. Hidden columns, internal
/// retention/batch columns and materialized aliases are deliberately absent.
fn granted_event_columns(surface: &str, normalized: &Normalized) -> Vec<String> {
    let mut columns = vec!["project_id".to_owned()];
    for selector in ColumnSelector::ALL {
        if normalized.hidden(selector) {
            continue;
        }
        match selector {
            ColumnSelector::EventsProperties if !normalized.event_keys().is_empty() => {
                columns.push(sanitizer_column(surface, false));
            }
            ColumnSelector::EventsPersonProperties if !normalized.person_keys().is_empty() => {
                columns.push(sanitizer_column(surface, true));
            }
            _ => columns.push(physical(selector).to_owned()),
        }
    }
    columns
}

/// The per-project quota name restricted readers share with the project
/// reader.
pub fn project_quota_name(ch_project_id: &str) -> String {
    format!("{PROJECT_QUOTA_PREFIX}{ch_project_id}")
}

/// The project-attribution prefix of a surface name.
fn project_prefix(ch_project_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"turmeric.restricted.project.v1\n");
    hasher.update(ch_project_id.as_bytes());
    hex(&hasher.finalize())[..12].to_owned()
}

/// One row of `system.columns` for the sanitizer re-assertion.
#[derive(clickhouse::Row, serde::Deserialize)]
struct ColumnState {
    default_kind: String,
    default_expression: String,
    comment: String,
}

/// Readiness row for one row policy.
#[derive(clickhouse::Row, serde::Deserialize)]
struct PolicyState {
    table: String,
    select_filter: Option<String>,
    apply_to_list: Vec<String>,
}

/// Readiness row for one dictionary.
#[derive(clickhouse::Row, serde::Deserialize)]
struct DictionaryState {
    status: String,
}

/// One explicit privilege of the surface user.
#[derive(clickhouse::Row, serde::Deserialize)]
struct GrantState {
    access_type: String,
    database: Option<String>,
    table: Option<String>,
    column: Option<String>,
    is_partial_revoke: u8,
    grant_option: u8,
}

/// One role granted to the surface user.
#[derive(clickhouse::Row, serde::Deserialize)]
struct RoleGrant {
    granted_role_name: String,
}

/// One quota's grantee list.
#[derive(clickhouse::Row, serde::Deserialize)]
struct QuotaState {
    apply_to_list: Vec<String>,
}

/// The user's single settings-profile element.
#[derive(clickhouse::Row, serde::Deserialize)]
struct ProfileElement {
    profile_name: Option<String>,
    role_name: Option<String>,
    setting_name: Option<String>,
    inherit_profile: Option<String>,
}

/// The formatted text of one query, for comparing stored DDL to what this
/// provisioner builds.
#[derive(clickhouse::Row, serde::Deserialize)]
struct Formatted {
    query: String,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct Count {
    rows: u64,
}

async fn count(admin: &Client, sql: &str, bind: &[&str]) -> Result<u64> {
    let mut query = admin.query(sql);
    for value in bind {
        query = query.bind(*value);
    }
    Ok(query.fetch_one::<Count>().await?.rows)
}

/// Name of the ungranted view that holds a surface's person-predicate source
/// query. The reader has no privilege on it; only the dictionary's own
/// (privileged) source connection reads it, so `SHOW CREATE DICTIONARY` cannot
/// expose the hidden predicate literals.
const PERSON_PASS_SOURCE_VIEW: &str = "person_pass_source";

/// The ungranted row holding the surface's person-lookup secret. The secret is
/// a dictionary key component, so `dictGet` cannot test an arbitrary identity
/// unless the caller also knows this value; it is not exposed in metadata.
const PERSON_PASS_SECRET_ROWS: &str = "person_pass_secret";

/// The private ungranted key registry and its tenant-visible dictionary. Key
/// names are rows keyed by `(surface, namespace, key)`, so they never appear in
/// shared table metadata and survive a ClickHouse restart. The table lives in
/// [`INTERNAL_DATABASE`], outside both shared-role enumeration and project
/// row-policy targets. The writer needs `dictGet ON turmeric.hidden_keys`; the
/// restricted reader has no grant.
pub(crate) const HIDDEN_KEY_ROWS: &str = "hidden_key_rows";
pub(crate) const HIDDEN_KEY_DICTIONARY: &str = "hidden_keys";
/// Internal, non-tenant objects created by the restricted provisioner. They
/// are deliberately outside `turmeric`, so the shared role's table enumeration
/// and the per-project row-policy loop cannot grant or target them.
const INTERNAL_DATABASE: &str = "turmeric_internal";
const MATERIALIZATION_BUDGET: &str = "sanitizer_materializations";
const MATERIALIZATION_WINDOW_SECS: u64 = 3_600;
const MAX_MATERIALIZATIONS: u64 = 16;
const MAX_MATERIALIZATIONS_PER_PROJECT: u64 = 4;

/// The server's canonical formatting of `expression` in a `WHERE` clause. Row
/// policies store exactly this text, so readiness can compare a stored policy
/// with what the current restrictions build instead of trusting its name.
async fn formatted_where(admin: &Client, expression: &str) -> Result<String> {
    let formatted = admin
        .query("SELECT formatQuery(?) AS query")
        .bind(format!("SELECT 1 WHERE {expression}"))
        .fetch_one::<Formatted>()
        .await?
        .query;
    Ok(formatted
        .strip_prefix("SELECT 1\nWHERE ")
        .unwrap_or(&formatted)
        .to_owned())
}

/// The server's canonical formatting of one `SELECT`, for comparing a stored
/// view with the projection this revision builds.
async fn formatted_query(admin: &Client, sql: &str) -> Result<String> {
    Ok(admin
        .query("SELECT formatQuery(?) AS query")
        .bind(sql)
        .fetch_one::<Formatted>()
        .await?
        .query)
}

/// Collapses whitespace outside single-quoted literals. Stored `as_select` is
/// single-line canonical text while `formatQuery` pretty-prints the same
/// tokens, so whitespace is the only difference readiness may ignore.
fn sql_tokens(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut quoted = false;
    let mut escaped = false;
    let mut spaced = false;
    for character in sql.chars() {
        if quoted {
            out.push(character);
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '\'' {
                quoted = false;
            }
        } else if character == '\'' {
            quoted = true;
            spaced = false;
            out.push(character);
        } else if character.is_whitespace() {
            if !spaced && !out.ends_with('(') {
                out.push(' ');
            }
            spaced = true;
        } else {
            if character == ')' && out.ends_with(' ') {
                out.pop();
            }
            spaced = false;
            out.push(character);
        }
    }
    out.trim().to_owned()
}

/// The current grantee list of one quota, or `None` when it does not exist.
async fn quota_apply_to(admin: &Client, name: &str) -> Result<Option<Vec<String>>> {
    let quota: Option<QuotaState> = admin
        .query("SELECT apply_to_list FROM system.quotas WHERE name = ?")
        .bind(name)
        .fetch_optional()
        .await?;
    Ok(quota.map(|quota| quota.apply_to_list))
}

/// Creates the internal, non-tenant registry and materialization ledger. Both
/// objects live outside `turmeric`, so neither the shared role nor a project
/// row policy can reach them. A registry created before rows carried a
/// generation is rebuilt once, with every existing row preserved at
/// generation zero: the version only orders replacement, so a live row stays
/// live until a tombstone replaces it.
async fn ensure_internal_registry(admin: &Client) -> Result<()> {
    for statement in [
        format!("CREATE DATABASE IF NOT EXISTS {INTERNAL_DATABASE}"),
        format!(
            "CREATE TABLE IF NOT EXISTS {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} \
             (surface String, namespace String, key String, hidden UInt8, \
             generation UInt64) \
             ENGINE = ReplacingMergeTree(generation) ORDER BY (surface, namespace, key)"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {INTERNAL_DATABASE}.{MATERIALIZATION_BUDGET} \
             (project_id String, surface String, at DateTime DEFAULT now()) \
             ENGINE = MergeTree ORDER BY (project_id, at) \
             TTL at + INTERVAL 1 DAY DELETE"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {INTERNAL_DATABASE}.{REPLAY_SESSION_STATE} \
             (surface String, project_id String, session_id String, \
              admitted AggregateFunction(max, UInt8), \
              excluded AggregateFunction(max, UInt8)) \
             ENGINE = AggregatingMergeTree \
             ORDER BY (surface, project_id, session_id)"
        ),
    ] {
        admin.query(&statement).execute().await?;
    }
    // A table created before rows carried a generation has no version column,
    // so `ReplacingMergeTree` keeps an arbitrary duplicate and a tombstone
    // cannot win. Rebuild it once; its rows come back at generation zero,
    // where the version only orders replacement, so a live row stays live.
    // A process that died between the rename and the drop leaves `_v0`; copy
    // it again (same-generation rows deduplicate on read) and finish.
    let backup = format!("{HIDDEN_KEY_ROWS}_v0");
    let interrupted = count(
        admin,
        "SELECT count() AS rows FROM system.tables WHERE database = ? AND name = ?",
        &[INTERNAL_DATABASE, &backup],
    )
    .await?;
    if interrupted > 0 {
        admin
            .query(&format!(
                "INSERT INTO {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} \
                 (surface, namespace, key, hidden, generation) \
                 SELECT surface, namespace, key, hidden, toUInt64(0) \
                 FROM {INTERNAL_DATABASE}.{backup}"
            ))
            .execute()
            .await?;
        admin
            .query(&format!("DROP TABLE {INTERNAL_DATABASE}.{backup}"))
            .execute()
            .await?;
    }
    let versioned = count(
        admin,
        "SELECT count() AS rows FROM system.tables \
         WHERE database = ? AND name = ? AND engine_full LIKE '%generation%'",
        &[INTERNAL_DATABASE, HIDDEN_KEY_ROWS],
    )
    .await?;
    if versioned == 0 {
        admin
            .query(&format!(
                "RENAME TABLE {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} \
                 TO {INTERNAL_DATABASE}.{backup}"
            ))
            .execute()
            .await?;
        admin
            .query(&format!(
                "CREATE TABLE {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} \
                 (surface String, namespace String, key String, hidden UInt8, \
                 generation UInt64) \
                 ENGINE = ReplacingMergeTree(generation) \
                 ORDER BY (surface, namespace, key)"
            ))
            .execute()
            .await?;
        admin
            .query(&format!(
                "INSERT INTO {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} \
                 (surface, namespace, key, hidden, generation) \
                 SELECT surface, namespace, key, hidden, toUInt64(0) \
                 FROM {INTERNAL_DATABASE}.{backup}"
            ))
            .execute()
            .await?;
        admin
            .query(&format!("DROP TABLE {INTERNAL_DATABASE}.{backup}"))
            .execute()
            .await?;
    }
    Ok(())
}

/// Registers the surface's hidden key names in the shared ungranted registry.
///
/// The sanitizer expressions call `dictGet`; the key names are rows, never part
/// of the shared table definition. The registry is a `ReplacingMergeTree` keyed
/// by generation, so a re-assertion writes the replacement rows and the
/// tombstones for the keys this surface no longer hides *before* the shared
/// dictionary reloads. An `ALTER DELETE` that landed first would leave every
/// other surface's reload reading this surface's keys as visible until the
/// replacement insert committed, and a failed insert would leave that window
/// open permanently. A tombstone is a higher-generation row with `hidden = 0`.
async fn ensure_hidden_keys(admin: &Client, surface: &str, normalized: &Normalized) -> Result<()> {
    let mut rows: Vec<(&str, &str)> = Vec::new();
    rows.extend(
        normalized
            .event_keys()
            .into_iter()
            .map(|key| ("event", key)),
    );
    rows.extend(
        normalized
            .person_keys()
            .into_iter()
            .map(|key| ("person", key)),
    );
    if rows.is_empty() {
        return Ok(());
    }
    ensure_internal_registry(admin).await?;
    let generation = registry_generation(admin).await?;
    let live = rows
        .iter()
        .map(|(namespace, key)| {
            format!(
                "({}, {}, {}, toUInt8(1), toUInt64({generation}))",
                literal(surface),
                literal(namespace),
                literal(key)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    admin
        .query(&format!(
            "INSERT INTO {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} \
             (surface, namespace, key, hidden, generation) VALUES {live}"
        ))
        .execute()
        .await?;
    admin
        .query(&format!(
            "INSERT INTO {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} \
             (surface, namespace, key, hidden, generation) \
             SELECT surface, namespace, key, toUInt8(0), toUInt64({generation}) \
             FROM {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} FINAL \
             WHERE surface = {} AND NOT ((namespace, key) IN ({}))",
            literal(surface),
            rows.iter()
                .map(|(namespace, key)| format!("({}, {})", literal(namespace), literal(key)))
                .collect::<Vec<_>>()
                .join(", ")
        ))
        .execute()
        .await?;
    ensure_hidden_key_dictionary(admin).await?;
    reload_hidden_key_dictionary(admin).await
}

/// The next registry generation: strictly above every generation already
/// stored, so a replacement always wins the `ReplacingMergeTree` and a reload
/// during the write still sees the previous generation's rows.
async fn registry_generation(admin: &Client) -> Result<u64> {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct Generation {
        generation: u64,
    }
    let current: Generation = admin
        .query(&format!(
            "SELECT ifNull(max(generation), 0) AS generation \
             FROM {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS}"
        ))
        .fetch_one()
        .await?;
    Ok(current.generation.saturating_add(1))
}

/// Creates the shared hidden-key dictionary when it is absent or is still the
/// legacy table. Replacing an existing dictionary reloads it immediately, so a
/// re-assertion never does that before its rows are written.
async fn ensure_hidden_key_dictionary(admin: &Client) -> Result<()> {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct EngineState {
        engine: String,
    }
    let existing: Option<EngineState> = admin
        .query("SELECT engine FROM system.tables WHERE database = ? AND name = ?")
        .bind(DATABASE)
        .bind(HIDDEN_KEY_DICTIONARY)
        .fetch_optional()
        .await?;
    match existing {
        Some(state) if state.engine == "Dictionary" => return Ok(()),
        Some(_) => {
            admin
                .query(&format!(
                    "DROP TABLE IF EXISTS {DATABASE}.{HIDDEN_KEY_DICTIONARY}"
                ))
                .execute()
                .await?;
        }
        None => {}
    }
    let source = format!(
        "SELECT surface, namespace, key, hidden \
         FROM {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} FINAL \
         WHERE hidden = 1"
    );
    admin
        .query(&format!(
            "CREATE DICTIONARY IF NOT EXISTS {DATABASE}.{HIDDEN_KEY_DICTIONARY} \
             (surface String, namespace String, key String, hidden UInt8) \
             PRIMARY KEY surface, namespace, key \
             SOURCE(CLICKHOUSE(QUERY {})) \
             LIFETIME(0) \
             LAYOUT(COMPLEX_KEY_HASHED())",
            literal(&source)
        ))
        .execute()
        .await?;
    Ok(())
}

/// Reloads the shared dictionary once the registry rows it must observe are
/// committed. `LIFETIME(0)` never reloads on its own, so this is the only
/// point at which a surface's keys become visible or disappear.
async fn reload_hidden_key_dictionary(admin: &Client) -> Result<()> {
    let dictionary = count(
        admin,
        "SELECT count() AS rows FROM system.dictionaries WHERE database = ? AND name = ?",
        &[DATABASE, HIDDEN_KEY_DICTIONARY],
    )
    .await?;
    if dictionary == 0 {
        return Ok(());
    }
    // A deprovision running concurrently with another provisioner's
    // `CREATE OR REPLACE DICTIONARY` can observe the dictionary between the
    // drop and the recreate. Reloading a dictionary that no longer exists is
    // not this surface's failure: the next provision recreates it.
    if let Err(error) = admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY {DATABASE}.{HIDDEN_KEY_DICTIONARY}"
        ))
        .execute()
        .await
    {
        let message = error.to_string();
        if !message.contains("not found") {
            return Err(Error::ClickHouse(error));
        }
        tracing::info!(
            event = "chaccess.restricted.hidden_keys.reload_skipped",
            "hidden-key dictionary disappeared before reload; leaving it for the next provision"
        );
    }
    Ok(())
}

/// Tombstones one surface's key rows when the private registry exists, then
/// reloads the shared dictionary so the removal is observed. Idempotent for a
/// surface that failed before registering keys. The rows stay, at generation
/// zero: deleting them first would open the same reload window as a
/// re-assertion.
async fn clear_hidden_keys(admin: &Client, surface: &str) -> Result<()> {
    let exists = count(
        admin,
        "SELECT count() AS rows FROM system.tables WHERE database = ? AND name = ?",
        &[INTERNAL_DATABASE, HIDDEN_KEY_ROWS],
    )
    .await?;
    if exists == 0 {
        return Ok(());
    }
    let generation = registry_generation(admin).await?;
    admin
        .query(&format!(
            "INSERT INTO {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} \
             (surface, namespace, key, hidden, generation) \
             SELECT surface, namespace, key, toUInt8(0), toUInt64({generation}) \
             FROM {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} FINAL \
             WHERE surface = {} AND hidden = 1",
            literal(surface)
        ))
        .execute()
        .await?;
    reload_hidden_key_dictionary(admin).await
}

/// The `(namespace, key)` literals of the keys a surface must have registered,
/// for the readiness comparison. Empty only when the surface hides no key.
fn registry_key_set(normalized: &Normalized) -> String {
    normalized
        .event_keys()
        .into_iter()
        .map(|key| ("event", key))
        .chain(
            normalized
                .person_keys()
                .into_iter()
                .map(|key| ("person", key)),
        )
        .map(|(namespace, key)| format!("({}, {})", literal(namespace), literal(key)))
        .collect::<Vec<_>>()
        .join(", ")
}

/// How many distinct keys the registry must hold for this surface.
fn expected_key_count(normalized: &Normalized) -> u64 {
    (normalized.event_keys().len() + normalized.person_keys().len()) as u64
}

/// Creates or re-asserts the sanitizer columns the restriction needs. A column
/// with the exact expected expression and ready marker is kept. A changed
/// expression on an existing `MATERIALIZED` column is modified in place, so the
/// surface view and its column grant stay valid while existing parts are
/// backfilled; any other drift is dropped and re-created deliberately, never
/// kept as `IF NOT EXISTS` drift.
///
/// ClickHouse evaluates a `MATERIALIZED` expression on read for parts written
/// before the column existed, using the reader's column grants. The restricted
/// reader has no grant on the raw JSON column, so that evaluation yields the
/// empty document; the column must therefore be backfilled into existing parts
/// (`MATERIALIZE COLUMN`) before the surface can be ready. The mutation waits
/// (`mutations_sync = 2`) and only then is the ready marker written. New
/// inserts and merges by the privileged writer store the value themselves.
async fn ensure_sanitizers(
    admin: &Client,
    ch_project_id: &str,
    surface: &str,
    normalized: &Normalized,
) -> Result<()> {
    for (person, hidden) in [
        (false, normalized.event_keys()),
        (true, normalized.person_keys()),
    ] {
        if hidden.is_empty() {
            continue;
        }
        let base = if person {
            "person_properties"
        } else {
            "properties"
        };
        let namespace = if person { "person" } else { "event" };
        let column = sanitizer_column(surface, person);
        let expression = sanitized_json(base, surface, namespace, ch_project_id, person);
        let pending = sanitizer_comment(surface, &expression);
        let ready = sanitizer_ready_comment(surface, &expression);
        let existing: Option<ColumnState> = admin
            .query(
                "SELECT default_kind, default_expression, comment FROM system.columns \
                 WHERE database = ? AND table = 'events' AND name = ?",
            )
            .bind(DATABASE)
            .bind(&column)
            .fetch_optional()
            .await?;
        let exact = existing.as_ref().is_some_and(|state| {
            state.default_kind == "MATERIALIZED" && state.default_expression == expression
        });
        if existing
            .as_ref()
            .is_some_and(|state| exact && state.comment == ready)
        {
            continue;
        }
        let resumable = existing
            .as_ref()
            .is_some_and(|state| exact && (state.comment == pending || state.comment == ready));
        if existing.is_some() && !resumable {
            let materialized = existing
                .as_ref()
                .is_some_and(|state| state.default_kind == "MATERIALIZED");
            if !exact && materialized {
                admin
                    .query(&format!(
                        "ALTER TABLE {DATABASE}.events MODIFY COLUMN {} String MATERIALIZED {} \
                         COMMENT {}",
                        ident(&column),
                        expression,
                        literal(&pending)
                    ))
                    .execute()
                    .await?;
            } else {
                admin
                    .query(&format!(
                        "ALTER TABLE {DATABASE}.events DROP COLUMN IF EXISTS {}",
                        ident(&column)
                    ))
                    .execute()
                    .await?;
            }
        }
        admin
            .query(&format!(
                "ALTER TABLE {DATABASE}.events ADD COLUMN IF NOT EXISTS {} String MATERIALIZED {} COMMENT {}",
                ident(&column),
                expression,
                literal(&pending)
            ))
            .execute()
            .await?;
        admin
            .query(&format!(
                "ALTER TABLE {DATABASE}.events MATERIALIZE COLUMN {} SETTINGS mutations_sync = 2",
                ident(&column)
            ))
            .execute()
            .await?;
        admin
            .query(&format!(
                "ALTER TABLE {DATABASE}.events COMMENT COLUMN {} {}",
                ident(&column),
                literal(&ready)
            ))
            .execute()
            .await?;
    }
    Ok(())
}

/// Creates or re-asserts the surface database and its data view. The replay
/// projection is created by [`ensure_replay_state`] after the admission
/// markers exist. `CREATE OR REPLACE` deliberately rewrites a drifted
/// definition on every provision.
async fn ensure_view(
    admin: &Client,
    ch_project_id: &str,
    surface: &str,
    normalized: &Normalized,
) -> Result<()> {
    admin
        .query(&format!("CREATE DATABASE IF NOT EXISTS {}", ident(surface)))
        .execute()
        .await?;
    let projection = surface_projection(surface, normalized);
    admin
        .query(&format!(
            "CREATE OR REPLACE VIEW {}.events AS SELECT {projection} \
             FROM {DATABASE}.events WHERE project_id = {}",
            ident(surface),
            literal(ch_project_id)
        ))
        .execute()
        .await?;
    Ok(())
}

/// Creates or re-asserts the per-surface replay admission machinery: the two
/// marker materialized views and their private state, the ungranted
/// eligibility view, and the definer replay projection. The markers are
/// populated before the projection is created and backfilled from the current
/// events, so a fully permitted session's index is immediately visible while a
/// mixed session stays denied.
async fn ensure_replay_state(
    admin: &Client,
    project: &Project,
    surface: &str,
    normalized: &Normalized,
    person_secret: Option<&str>,
) -> Result<()> {
    ensure_internal_registry(admin).await?;
    let admitted = replay_state_view_source(
        &project.ch_project_id,
        surface,
        normalized,
        person_secret,
        true,
    )?;
    let excluded = replay_state_view_source(
        &project.ch_project_id,
        surface,
        normalized,
        person_secret,
        false,
    )?;
    for (name, query) in [
        (REPLAY_ADMITTED_VIEW, &admitted),
        (REPLAY_EXCLUDED_VIEW, &excluded),
    ] {
        admin
            .query(&format!(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS {}.{} TO {INTERNAL_DATABASE}.{} AS {query}",
                ident(surface),
                ident(name),
                REPLAY_SESSION_STATE
            ))
            .execute()
            .await?;
        admin
            .query(&format!(
                "ALTER TABLE {}.{} MODIFY QUERY {query}",
                ident(surface),
                ident(name)
            ))
            .execute()
            .await?;
    }
    for query in [&admitted, &excluded] {
        admin
            .query(&format!(
                "INSERT INTO {INTERNAL_DATABASE}.{REPLAY_SESSION_STATE} {query}"
            ))
            .execute()
            .await?;
    }
    admin
        .query(&format!(
            "CREATE OR REPLACE VIEW {}.{} AS {}",
            ident(surface),
            ident(ELIGIBLE_SESSIONS_VIEW),
            eligible_sessions_query(surface, &project.ch_project_id)
        ))
        .execute()
        .await?;
    admin
        .query(&format!(
            "CREATE OR REPLACE VIEW {}.replay_index SQL SECURITY DEFINER AS {}",
            ident(surface),
            replay_view_query(surface, &project.ch_project_id, normalized)
        ))
        .execute()
        .await?;
    Ok(())
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct SecretState {
    secret: String,
}

/// Creates or re-asserts the `person_pass` dictionary when the restriction has
/// person predicates, then reloads it so readiness observes a loaded value.
///
/// The predicate source lives in an ungranted view. ClickHouse lets any user
/// with `dictGet` run `SHOW CREATE DICTIONARY`, so putting the restrictions in
/// the dictionary's `SOURCE` would print their literals; the dictionary now
/// names the view and the reader has no privilege that can inspect it.
async fn ensure_person_pass(
    admin: &Client,
    ch_project_id: &str,
    surface: &str,
    normalized: &Normalized,
) -> Result<Option<String>> {
    if normalized.person_predicates().is_empty() {
        return Ok(None);
    }
    admin
        .query(&format!(
            "CREATE TABLE IF NOT EXISTS {}.{} (secret String) \
             ENGINE = MergeTree ORDER BY tuple()",
            ident(surface),
            ident(PERSON_PASS_SECRET_ROWS)
        ))
        .execute()
        .await?;
    let existing: Option<SecretState> = admin
        .query(&format!(
            "SELECT secret FROM {}.{} LIMIT 1",
            ident(surface),
            ident(PERSON_PASS_SECRET_ROWS)
        ))
        .fetch_optional()
        .await?;
    let secret = match existing {
        Some(state) => state.secret,
        None => {
            let secret = Uuid::new_v4().simple().to_string();
            admin
                .query(&format!(
                    "INSERT INTO {}.{} (secret) VALUES ({})",
                    ident(surface),
                    ident(PERSON_PASS_SECRET_ROWS),
                    literal(&secret)
                ))
                .execute()
                .await?;
            secret
        }
    };
    let source = person_pass_source(ch_project_id, normalized, &secret)?;
    admin
        .query(&format!(
            "CREATE OR REPLACE VIEW {}.{} AS {}",
            ident(surface),
            ident(PERSON_PASS_SOURCE_VIEW),
            source
        ))
        .execute()
        .await?;
    let query = format!(
        "SELECT person, secret, allowed FROM {}.{}",
        ident(surface),
        ident(PERSON_PASS_SOURCE_VIEW)
    );
    admin
        .query(&format!(
            "CREATE OR REPLACE DICTIONARY {}.person_pass \
             (person String, secret String, allowed UInt8) PRIMARY KEY person, secret \
             SOURCE(CLICKHOUSE(QUERY {})) \
             LIFETIME(MIN {PERSON_PASS_LIFETIME_MIN} MAX {PERSON_PASS_LIFETIME_MAX}) \
             LAYOUT(COMPLEX_KEY_HASHED())",
            ident(surface),
            literal(&query)
        ))
        .execute()
        .await?;
    admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY {}.{}",
            ident(surface),
            ident("person_pass")
        ))
        .execute()
        .await?;
    Ok(Some(secret))
}

/// Creates or re-asserts every row policy of the surface: the event policy
/// carries the whole restriction and the mirror policies only the project
/// guard. The replay projection has no row policy: it is a definer view whose
/// eligibility comes from the synchronous admission markers, not from a
/// staleable per-session lookup.
async fn ensure_policies(
    admin: &Client,
    ch_project_id: &str,
    surface: &str,
    normalized: &Normalized,
    person_secret: Option<&str>,
) -> Result<()> {
    let events = events_policy_using(ch_project_id, surface, normalized, person_secret)?;
    let project_only = format!("project_id = {}", literal(ch_project_id));
    for (table, using) in std::iter::once(("events", events.as_str()))
        .chain(MIRRORS.iter().map(|table| (*table, project_only.as_str())))
    {
        for statement in [
            format!(
                "CREATE ROW POLICY IF NOT EXISTS {} ON {DATABASE}.{} FOR SELECT USING {} TO {}",
                ident(surface),
                ident(table),
                using,
                ident(surface)
            ),
            format!(
                "ALTER ROW POLICY {} ON {DATABASE}.{} FOR SELECT USING {} TO {}",
                ident(surface),
                ident(table),
                using,
                ident(surface)
            ),
        ] {
            admin.query(&statement).execute().await?;
        }
    }
    Ok(())
}

/// Resets every table, dictionary, system and source privilege the surface
/// reader might hold, then grants exactly the closed capability set. The reset
/// makes an administrative drift grant (or a previous revision of this
/// surface) visible as a transition this call removes; readers fail closed for
/// the duration, as with the project role's own drift repair.
async fn apply_grants(
    admin: &Client,
    ch_project_id: &str,
    surface: &str,
    normalized: &Normalized,
) -> Result<()> {
    let user = ident(surface);
    // `REVOKE ALL ON *.*` removes every explicit privilege, including a wider
    // table, column, dictionary or source grant an administrator may have
    // added. It is the only form that does not leave a broader privilege next
    // to the exact grants below (and ClickHouse accepts it when nothing is
    // held).
    admin
        .query(&format!("REVOKE ALL ON *.* FROM {user}"))
        .execute()
        .await?;
    let roles: Vec<RoleGrant> = admin
        .query(
            "SELECT granted_role_name FROM system.role_grants \
             WHERE user_name = ? AND role_name IS NULL ORDER BY granted_role_name",
        )
        .bind(surface)
        .fetch_all()
        .await?;
    for role in roles {
        admin
            .query(&format!(
                "REVOKE {} FROM {user}",
                ident(&role.granted_role_name)
            ))
            .execute()
            .await?;
    }
    admin
        .query(&format!("ALTER USER {user} DEFAULT ROLE NONE"))
        .execute()
        .await?;
    let leftovers: Vec<GrantState> = admin
        .query(
            "SELECT toString(access_type) AS access_type, database, table, column, \
             is_partial_revoke, grant_option \
             FROM system.grants WHERE user_name = ? ORDER BY access_type, database, table, column",
        )
        .bind(surface)
        .fetch_all()
        .await?;
    if let Some(first) = leftovers.first() {
        return Err(Error::UnsupportedRestriction(format!(
            "cannot reset an existing ClickHouse privilege on {surface}: {}",
            first.access_type
        )));
    }

    let columns = granted_event_columns(surface, normalized)
        .iter()
        .map(|column| ident(column))
        .collect::<Vec<_>>()
        .join(", ");
    let mut statements = vec![format!(
        "GRANT SELECT({columns}) ON {DATABASE}.events TO {user}"
    )];
    // The raw replay index stays ungranted. The reader sees only the definer
    // projection, whose eligibility is evaluated inside the view.
    for mirror in MIRRORS {
        statements.push(format!(
            "GRANT SELECT ON {DATABASE}.{} TO {user}",
            ident(mirror)
        ));
    }
    statements.push(format!(
        "GRANT SELECT ON {}.events TO {user}",
        ident(surface)
    ));
    statements.push(format!(
        "GRANT SELECT ON {}.replay_index TO {user}",
        ident(surface)
    ));
    statements.push(format!(
        "GRANT dictGet ON {DATABASE}.{} TO {user}",
        ident(&identity_dictionary_name(ch_project_id))
    ));
    if !normalized.person_predicates().is_empty() {
        statements.push(format!(
            "GRANT dictGet ON {}.person_pass TO {user}",
            ident(surface)
        ));
    }
    for statement in statements {
        admin.query(&statement).execute().await?;
    }
    Ok(())
}

/// The project reader and every surface user of one project: the grantees of
/// the project's single quota bucket.
async fn project_quota_grantees(admin: &Client, project: &Project) -> Result<Vec<String>> {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct UserName {
        name: String,
    }
    let surfaces: Vec<UserName> = admin
        .query("SELECT name FROM system.users WHERE startsWith(name, ?) ORDER BY name")
        .bind(format!(
            "{SURFACE_PREFIX}{}",
            project_prefix(&project.ch_project_id)
        ))
        .fetch_all()
        .await?;
    let mut grantees: Vec<String> = surfaces.into_iter().map(|row| row.name).collect();
    let reader = user_name(&project.ch_project_id)?;
    if count(
        admin,
        "SELECT count() AS rows FROM system.users WHERE name = ?",
        &[&reader],
    )
    .await?
        > 0
    {
        grantees.push(reader);
    }
    grantees.sort();
    grantees.dedup();
    Ok(grantees)
}

/// Replaces a quota's grantee list only when it differs. `ALTER QUOTA ... TO`
/// preserves the interval counters (verified on the pinned server), but an
/// unchanged list does not need the transition either.
async fn set_quota_grantees(admin: &Client, quota: &str, grantees: &[String]) -> Result<()> {
    let current: BTreeSet<String> = quota_apply_to(admin, quota)
        .await?
        .unwrap_or_default()
        .into_iter()
        .collect();
    let wanted: BTreeSet<&str> = grantees.iter().map(String::as_str).collect();
    if current
        .iter()
        .map(String::as_str)
        .eq(wanted.iter().copied())
    {
        return Ok(());
    }
    let list = if grantees.is_empty() {
        "NONE".to_owned()
    } else {
        grantees
            .iter()
            .map(|grantee| ident(grantee))
            .collect::<Vec<_>>()
            .join(", ")
    };
    admin
        .query(&format!("ALTER QUOTA {} TO {list}", ident(quota)))
        .execute()
        .await?;
    Ok(())
}

/// Ensures the per-project quota (one bucket, no key, the same limits as the
/// shared role quota), grants it to the project reader and every surface
/// reader of that project, and removes surfaced readers from the shared role
/// quota so the project allowance is one bucket rather than one per user.
async fn assign_project_quota(admin: &Client, project: &Project, limits: Limits) -> Result<()> {
    let quota = project_quota_name(&project.ch_project_id);
    let definition = format!(
        "FOR INTERVAL {QUOTA_INTERVAL_SECS} SECOND \
         MAX read_rows = {}, read_bytes = {}, query_selects = {}",
        limits.quota_max_read_rows, limits.quota_max_read_bytes, limits.quota_max_query_selects,
    );
    for statement in [
        format!("CREATE QUOTA IF NOT EXISTS {} {definition}", ident(&quota)),
        format!("ALTER QUOTA {} {definition}", ident(&quota)),
    ] {
        admin.query(&statement).execute().await?;
    }
    let grantees = project_quota_grantees(admin, project).await?;
    set_quota_grantees(admin, &quota, &grantees).await?;
    // The shared role quota must stop charging a project that now has its own
    // bucket; otherwise its readers would carry two independent allowances.
    assign_quota(admin).await?;
    Ok(())
}

/// Rebuilds a project's quota grantees without touching a quota that does not
/// exist: deprovision and failure paths never create or reset accounting.
async fn refresh_project_quota_grantees(admin: &Client, project: &Project) -> Result<()> {
    let quota = project_quota_name(&project.ch_project_id);
    if quota_apply_to(admin, &quota).await?.is_none() {
        return Ok(());
    }
    let grantees = project_quota_grantees(admin, project).await?;
    set_quota_grantees(admin, &quota, &grantees).await?;
    assign_quota(admin).await?;
    Ok(())
}

/// Keeps a project's reader on its restricted-surface quota when that quota
/// exists, so project provisioning and deprovisioning do not leave the reader
/// either unaccounted or with a second allowance. A no-op for a project that
/// never provisioned a restricted surface.
pub(crate) async fn assign_project_quota_if_present(
    admin: &Client,
    project: &Project,
) -> Result<()> {
    refresh_project_quota_grantees(admin, project).await
}

/// Provisions (or re-asserts) the closed restricted surface for one effective
/// access context, returning fresh credentials only when it created the user.
///
/// An existing surface user keeps its password, so a routine re-provision does
/// not interrupt a running reader. A failure after creating the user drops it,
/// so a retry provisions it freshly and never returns an unreachable password.
pub async fn ensure_restricted(
    admin: &Client,
    project: &Project,
    access: &EffectiveAccess,
) -> Result<Option<Credentials>> {
    ensure_restricted_with_limits(admin, project, access, Limits::default()).await
}

/// Refuses a new surface before any shared-table DDL when the hard global or
/// per-project ceiling is reached. Existing surfaces may always be re-asserted.
///
/// The counts are of native objects that exist now, so a surface that is
/// retired in the document but not yet pruned still occupies its slot: the cap
/// bounds ClickHouse users and databases, not credentials. A replacement that
/// would cross it has to free the slot first, by withdrawing and pruning the
/// surface it replaces.
async fn ensure_surface_capacity(admin: &Client, ch_project_id: &str, surface: &str) -> Result<()> {
    let total = count(
        admin,
        "SELECT count() AS rows FROM system.users WHERE startsWith(name, ?)",
        &[SURFACE_PREFIX],
    )
    .await?;
    let own_databases = count(
        admin,
        "SELECT count() AS rows FROM system.databases WHERE name = ?",
        &[surface],
    )
    .await?;
    let total_databases = count(
        admin,
        "SELECT count() AS rows FROM system.databases WHERE startsWith(name, ?)",
        &[SURFACE_PREFIX],
    )
    .await?;
    if total.max(total_databases.saturating_sub(own_databases)) >= MAX_RESTRICTED_SURFACES {
        return Err(Error::Capacity(
            "global restricted-surface ceiling reached".to_owned(),
        ));
    }
    let prefix = format!("{SURFACE_PREFIX}{}", project_prefix(ch_project_id));
    let project = count(
        admin,
        "SELECT count() AS rows FROM system.users WHERE startsWith(name, ?)",
        &[&prefix],
    )
    .await?;
    let project_databases = count(
        admin,
        "SELECT count() AS rows FROM system.databases WHERE startsWith(name, ?)",
        &[&prefix],
    )
    .await?;
    if project.max(project_databases.saturating_sub(own_databases))
        >= MAX_RESTRICTED_SURFACES_PER_PROJECT
    {
        return Err(Error::Capacity(
            "project restricted-surface ceiling reached".to_owned(),
        ));
    }
    Ok(())
}

#[derive(Debug, Default)]
struct SanitizerPlan {
    new_columns: u64,
    /// Required full-table rewrites: a missing column, a drifted kind, or a
    /// changed expression whose stored parts still carry the previous result.
    /// An exact pending column is an interrupted rewrite whose reservation was
    /// already recorded, so resuming it is free; an exact ready column is
    /// complete and free.
    materializations: u64,
}

/// Preflights the sanitizer columns before any surface-specific DDL. Every
/// column that is not exact-and-ready needs a full-table rewrite and is charged
/// here, except the exact pending marker left by an interrupted run: that
/// rewrite was already recorded when it started. The live-column ceiling and
/// the persistent materialization budget are checked here, so capacity refusal
/// happens before hidden-key rows or sanitizer DDL.
async fn sanitizer_plan(
    admin: &Client,
    ch_project_id: &str,
    surface: &str,
    normalized: &Normalized,
) -> Result<SanitizerPlan> {
    let mut plan = SanitizerPlan::default();
    for person in [false, true] {
        let hidden = if person {
            normalized.person_keys()
        } else {
            normalized.event_keys()
        };
        if hidden.is_empty() {
            continue;
        }
        let base = if person {
            "person_properties"
        } else {
            "properties"
        };
        let namespace = if person { "person" } else { "event" };
        let column = sanitizer_column(surface, person);
        let expression = sanitized_json(base, surface, namespace, ch_project_id, person);
        let pending = sanitizer_comment(surface, &expression);
        let ready = sanitizer_ready_comment(surface, &expression);
        let existing: Option<ColumnState> = admin
            .query(
                "SELECT default_kind, default_expression, comment FROM system.columns \
                 WHERE database = ? AND table = 'events' AND name = ?",
            )
            .bind(DATABASE)
            .bind(&column)
            .fetch_optional()
            .await?;
        let ready_state = existing.as_ref().is_some_and(|state| {
            state.default_kind == "MATERIALIZED"
                && state.default_expression == expression
                && state.comment == ready
        });
        if ready_state {
            continue;
        }
        // The pending marker with the exact expression is an interrupted
        // rewrite. Its ledger row was written before the rewrite started, so
        // resuming it must not charge the project twice.
        let interrupted = existing.as_ref().is_some_and(|state| {
            state.default_kind == "MATERIALIZED"
                && state.default_expression == expression
                && state.comment == pending
        });
        if !interrupted {
            plan.materializations += 1;
        }
        if existing.is_none() {
            plan.new_columns += 1;
        }
    }
    if plan.new_columns > 0 {
        let current = count(
            admin,
            "SELECT count() AS rows FROM system.columns \
             WHERE database = ? AND table = 'events' AND name LIKE 'trp_%'",
            &[DATABASE],
        )
        .await?;
        if current + plan.new_columns > MAX_SANITIZER_COLUMNS {
            return Err(Error::Capacity(
                "shared sanitizer-column ceiling reached".to_owned(),
            ));
        }
    }
    Ok(plan)
}

/// Records and checks full-table sanitizer materializations. The ledger is in
/// the private database and is deliberately not cleaned with the surface: a
/// deprovision must not refund the cross-tenant I/O a project already spent.
async fn reserve_materializations(
    admin: &Client,
    ch_project_id: &str,
    surface: &str,
    needed: u64,
) -> Result<()> {
    if needed == 0 {
        return Ok(());
    }
    ensure_internal_registry(admin).await?;
    let window = format!("now() - INTERVAL {MATERIALIZATION_WINDOW_SECS} SECOND");
    let project = count(
        admin,
        &format!(
            "SELECT count() AS rows FROM {INTERNAL_DATABASE}.{MATERIALIZATION_BUDGET} \
             WHERE project_id = ? AND at > {window}"
        ),
        &[ch_project_id],
    )
    .await?;
    let global = count(
        admin,
        &format!(
            "SELECT count() AS rows FROM {INTERNAL_DATABASE}.{MATERIALIZATION_BUDGET} \
             WHERE at > {window}"
        ),
        &[],
    )
    .await?;
    if project.saturating_add(needed) > MAX_MATERIALIZATIONS_PER_PROJECT
        || global.saturating_add(needed) > MAX_MATERIALIZATIONS
    {
        return Err(Error::Capacity(
            "sanitizer materialization budget exhausted".to_owned(),
        ));
    }
    admin
        .query(&format!(
            "INSERT INTO {INTERNAL_DATABASE}.{MATERIALIZATION_BUDGET} \
             (project_id, surface, at) SELECT {}, {}, now() FROM numbers({needed})",
            literal(ch_project_id),
            literal(surface)
        ))
        .execute()
        .await?;
    Ok(())
}

/// Removes one test surface's ledger rows.
///
/// Production deprovision deliberately does not refund the I/O a project
/// already spent. A service test that provisions a fresh surface on every run
/// would otherwise exhaust the cluster-wide rolling budget, and a failure
/// between provision and teardown would leave that spend behind. Tests call
/// this for the surfaces they created; it changes no native object.
pub async fn release_test_materializations(admin: &Client, surface: &str) -> Result<()> {
    let exists = count(
        admin,
        "SELECT count() AS rows FROM system.tables WHERE database = ? AND name = ?",
        &[INTERNAL_DATABASE, MATERIALIZATION_BUDGET],
    )
    .await?;
    if exists == 0 {
        return Ok(());
    }
    admin
        .query(&format!(
            "ALTER TABLE {INTERNAL_DATABASE}.{MATERIALIZATION_BUDGET} \
             DELETE WHERE surface = {} SETTINGS mutations_sync = 2",
            literal(surface)
        ))
        .execute()
        .await?;
    Ok(())
}
/// [`ensure_restricted`] with explicit quota limits. Test-only in practice: the
/// restricted-reader suite proves the per-project quota actually trips and that
/// a policy does not multiply the project's allowance.
pub async fn ensure_restricted_with_limits(
    admin: &Client,
    project: &Project,
    access: &EffectiveAccess,
    limits: Limits,
) -> Result<Option<Credentials>> {
    ensure_restricted_impl(admin, project, access, limits, false, None).await
}

/// Replaces one restricted surface's password after re-asserting every
/// enforcement object. The new credential is returned exactly once; a failure
/// before that point leaves the surface unready and the caller must rotate
/// again. Routine [`ensure_restricted`] never calls this.
pub async fn rotate_restricted(
    admin: &Client,
    project: &Project,
    access: &EffectiveAccess,
) -> Result<Credentials> {
    rotate_restricted_password(admin, project, access, None).await
}

/// [`rotate_restricted`] installing `password` when it is `Some`.
///
/// A published manifest supplies the password it already wrote. `None`
/// generates one, for callers that print the credential instead of mounting it.
pub async fn rotate_restricted_password(
    admin: &Client,
    project: &Project,
    access: &EffectiveAccess,
    password: Option<String>,
) -> Result<Credentials> {
    if let Some(password) = &password
        && (password.is_empty() || password.len() > MAX_PASSWORD_BYTES)
    {
        return Err(Error::Readers(
            "reader password is empty or longer than the limit".into(),
        ));
    }
    ensure_restricted_impl(admin, project, access, Limits::default(), true, password)
        .await?
        .ok_or_else(|| Error::Readers("restricted surface rotation produced no credential".into()))
}

async fn ensure_restricted_impl(
    admin: &Client,
    project: &Project,
    access: &EffectiveAccess,
    limits: Limits,
    rotate: bool,
    password: Option<String>,
) -> Result<Option<Credentials>> {
    if access.project_id != project.id {
        return Err(Error::UnsupportedRestriction(
            "effective access belongs to another project".to_owned(),
        ));
    }
    let restrictions = restricted_scope(access)?;
    let normalized = Normalized::new(restrictions)?;
    let (surface, _digest) = normalized.identity(&project.ch_project_id)?;
    let sql_user = ident(&surface);
    let existing = count(
        admin,
        "SELECT count() AS rows FROM system.users WHERE name = ?",
        &[&surface],
    )
    .await?;
    let created = existing == 0;
    if created {
        ensure_surface_capacity(admin, &project.ch_project_id, &surface).await?;
    }
    let password = if created || rotate {
        Some(password.unwrap_or_else(generate_password))
    } else {
        None
    };
    // A created user exists before its policies and grants, so it must not be
    // reachable in that window. This throwaway password is never returned or
    // published; the final ALTER installs the credential the caller receives.
    let bootstrap = created.then(generate_password);
    let plan = sanitizer_plan(admin, &project.ch_project_id, &surface, &normalized).await?;
    reserve_materializations(
        admin,
        &project.ch_project_id,
        &surface,
        plan.materializations,
    )
    .await?;

    let provisioned = async {
        // The reader binds the same readonly profile as the project reader.
        crate::ensure_profile(admin).await?;
        ensure_hidden_keys(admin, &surface, &normalized).await?;
        ensure_sanitizers(admin, &project.ch_project_id, &surface, &normalized).await?;
        // The project identity dictionary is shared project infrastructure; a
        // surface re-asserts it so provisioning does not depend on ordering.
        admin
            .query(&identity_dictionary_ddl(&project.ch_project_id))
            .execute()
            .await?;
        ensure_view(admin, &project.ch_project_id, &surface, &normalized).await?;
        let person_secret =
            ensure_person_pass(admin, &project.ch_project_id, &surface, &normalized).await?;
        ensure_replay_state(
            admin,
            project,
            &surface,
            &normalized,
            person_secret.as_deref(),
        )
        .await?;
        match (created, bootstrap.as_deref()) {
            (true, Some(bootstrap)) => admin
                .query(&format!(
                    "CREATE USER IF NOT EXISTS {sql_user} IDENTIFIED BY {} SETTINGS PROFILE {PROFILE}",
                    literal(bootstrap)
                ))
                .execute()
                .await?,
            _ => admin
                .query(&format!(
                    "CREATE USER IF NOT EXISTS {sql_user} SETTINGS PROFILE {PROFILE}"
                ))
                .execute()
                .await?,
        }
        ensure_policies(
            admin,
            &project.ch_project_id,
            &surface,
            &normalized,
            person_secret.as_deref(),
        )
        .await?;
        apply_grants(admin, &project.ch_project_id, &surface, &normalized).await?;
        assign_project_quota(admin, project, limits).await?;
        // Credential and profile last: before this statement the user carries
        // an unpublished password, so no reader can observe a partial surface.
        match password.as_deref() {
            Some(password) => admin
                .query(&format!(
                    "ALTER USER {sql_user} IDENTIFIED BY {} SETTINGS PROFILE {PROFILE}",
                    literal(password)
                ))
                .execute()
                .await?,
            None => admin
                .query(&format!(
                    "ALTER USER {sql_user} SETTINGS PROFILE {PROFILE}"
                ))
                .execute()
                .await?,
        }
        Ok::<(), Error>(())
    }
    .await;
    if let Err(error) = provisioned {
        if created {
            if let Err(cleanup) = cleanup_partial_surface(admin, &surface).await {
                tracing::warn!(
                    event = "chaccess.restricted.rollback_failed",
                    surface = %surface,
                    error = %cleanup,
                    "failed to roll back a partially provisioned surface"
                );
            } else if let Err(cleanup) = assign_project_quota_if_present(admin, project).await {
                tracing::warn!(
                    event = "chaccess.restricted.rollback_failed",
                    surface = %surface,
                    error = %cleanup,
                    "failed to remove a rolled-back surface from the project quota"
                );
            }
        }
        return Err(error);
    }
    tracing::info!(
        event = "chaccess.restricted.ensured",
        surface = %surface,
        ch_project_id = %project.ch_project_id,
        revision = access.authority.revision,
        created,
        "ensured restricted ClickHouse read surface"
    );
    Ok(password.map(|password| Credentials {
        user: surface,
        password,
    }))
}

type GrantKey = (String, Option<String>, Option<String>, Option<String>);

/// The exactly closed explicit-grant set of a surface reader: column-level
/// event reads, the five definition mirrors, the two surface views, and only
/// the dictionary `dictGet` privileges its policies and views need. The raw
/// replay index is not granted; the reader's only replay privilege is SELECT
/// on the definer projection.
fn expected_grants(
    ch_project_id: &str,
    surface: &str,
    normalized: &Normalized,
) -> BTreeSet<GrantKey> {
    let mut grants = BTreeSet::new();
    for column in granted_event_columns(surface, normalized) {
        grants.insert((
            "SELECT".to_owned(),
            Some(DATABASE.to_owned()),
            Some("events".to_owned()),
            Some(column),
        ));
    }
    for mirror in MIRRORS {
        grants.insert((
            "SELECT".to_owned(),
            Some(DATABASE.to_owned()),
            Some(mirror.to_owned()),
            None,
        ));
    }
    grants.insert((
        "SELECT".to_owned(),
        Some(surface.to_owned()),
        Some("events".to_owned()),
        None,
    ));
    grants.insert((
        "SELECT".to_owned(),
        Some(surface.to_owned()),
        Some("replay_index".to_owned()),
        None,
    ));
    grants.insert((
        "dictGet".to_owned(),
        Some(DATABASE.to_owned()),
        Some(identity_dictionary_name(ch_project_id)),
        None,
    ));
    if !normalized.person_predicates().is_empty() {
        grants.insert((
            "dictGet".to_owned(),
            Some(surface.to_owned()),
            Some("person_pass".to_owned()),
            None,
        ));
    }
    grants
}

/// Verifies that the surface for `access` is fully provisioned and returns its
/// closed descriptor. `None` means some object, policy, dictionary or grant is
/// missing or stale: native DDL is not atomic, so nothing is published as ready
/// until every check passes.
pub async fn restricted_descriptor(
    admin: &Client,
    project: &Project,
    access: &EffectiveAccess,
) -> Result<Option<RestrictedDescriptor>> {
    // A missing or drifted piece makes readiness fail closed; the label keeps
    // each site self-describing without building an error payload.
    macro_rules! not_ready {
        ($($what:tt)*) => {
            return Ok(None)
        };
    }
    if access.project_id != project.id {
        return Err(Error::UnsupportedRestriction(
            "effective access belongs to another project".to_owned(),
        ));
    }
    let restrictions = restricted_scope(access)?;
    let normalized = Normalized::new(restrictions)?;
    let (surface, digest) = normalized.identity(&project.ch_project_id)?;
    if count(
        admin,
        "SELECT count() AS rows FROM system.users WHERE name = ?",
        &[&surface],
    )
    .await?
        == 0
    {
        not_ready!("user");
    }
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct ViewState {
        as_select: String,
        create_table_query: String,
    }
    let expected_view = formatted_query(
        admin,
        &format!(
            "SELECT {} FROM {DATABASE}.events WHERE project_id = {}",
            surface_projection(&surface, &normalized),
            literal(&project.ch_project_id)
        ),
    )
    .await?;
    let view: Option<ViewState> = admin
        .query(
            "SELECT as_select, create_table_query FROM system.tables \
             WHERE database = ? AND name = 'events' AND engine = 'View'",
        )
        .bind(&surface)
        .fetch_optional()
        .await?;
    match view {
        Some(view) if sql_tokens(&view.as_select) == sql_tokens(&expected_view) => {}
        _ => not_ready!("view"),
    }
    let expected_replay_view = formatted_query(
        admin,
        &replay_view_query(&surface, &project.ch_project_id, &normalized),
    )
    .await?;
    let replay_view: Option<ViewState> = admin
        .query(
            "SELECT as_select, create_table_query FROM system.tables \
             WHERE database = ? AND name = 'replay_index' AND engine = 'View'",
        )
        .bind(&surface)
        .fetch_optional()
        .await?;
    match replay_view {
        Some(view)
            if sql_tokens(&view.as_select) == sql_tokens(&expected_replay_view)
                && view.create_table_query.contains("SQL SECURITY DEFINER") => {}
        _ => not_ready!("replay view"),
    }
    let expected_eligible = formatted_query(
        admin,
        &eligible_sessions_query(&surface, &project.ch_project_id),
    )
    .await?;
    let eligible: Option<ViewState> = admin
        .query(
            "SELECT as_select, create_table_query FROM system.tables \
             WHERE database = ? AND name = ? AND engine = 'View'",
        )
        .bind(&surface)
        .bind(ELIGIBLE_SESSIONS_VIEW)
        .fetch_optional()
        .await?;
    match eligible {
        Some(view) if sql_tokens(&view.as_select) == sql_tokens(&expected_eligible) => {}
        _ => not_ready!("eligible view"),
    }
    if count(
        admin,
        "SELECT count() AS rows FROM system.tables \
         WHERE database = ? AND name = ? AND engine = 'AggregatingMergeTree'",
        &[INTERNAL_DATABASE, REPLAY_SESSION_STATE],
    )
    .await?
        == 0
    {
        not_ready!("replay state");
    }
    let marker_secret = if normalized.person_predicates().is_empty() {
        None
    } else {
        let state: Option<SecretState> = admin
            .query(&format!(
                "SELECT secret FROM {}.{} LIMIT 1",
                ident(&surface),
                ident(PERSON_PASS_SECRET_ROWS)
            ))
            .fetch_optional()
            .await?;
        match state {
            Some(state) => Some(state.secret),
            None => not_ready!("person secret"),
        }
    };
    for (name, admitted) in [(REPLAY_ADMITTED_VIEW, true), (REPLAY_EXCLUDED_VIEW, false)] {
        let expected = formatted_query(
            admin,
            &replay_state_view_source(
                &project.ch_project_id,
                &surface,
                &normalized,
                marker_secret.as_deref(),
                admitted,
            )?,
        )
        .await?;
        let marker: Option<ViewState> = admin
            .query(
                "SELECT as_select, create_table_query FROM system.tables \
                 WHERE database = ? AND name = ? AND engine = 'MaterializedView'",
            )
            .bind(&surface)
            .bind(name)
            .fetch_optional()
            .await?;
        match marker {
            Some(view) if sql_tokens(&view.as_select) == sql_tokens(&expected) => {}
            _ => not_ready!("replay marker"),
        }
    }
    if !normalized.event_keys().is_empty() || !normalized.person_keys().is_empty() {
        let dictionary: Option<DictionaryState> = admin
            .query(
                "SELECT toString(status) AS status FROM system.dictionaries \
                 WHERE database = ? AND name = ?",
            )
            .bind(DATABASE)
            .bind(HIDDEN_KEY_DICTIONARY)
            .fetch_optional()
            .await?;
        match dictionary {
            Some(state) if state.status == "LOADED" => {}
            _ => not_ready!("hidden-key dictionary"),
        }
        let expected = registry_key_set(&normalized);
        let actual = count(
            admin,
            &format!(
                "SELECT count() AS rows FROM (SELECT DISTINCT namespace, key \
                 FROM {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} FINAL \
                 WHERE surface = ? AND hidden = 1 AND (namespace, key) IN ({expected}))"
            ),
            &[&surface],
        )
        .await?;
        let registered = count(
            admin,
            &format!(
                "SELECT count() AS rows FROM (SELECT DISTINCT namespace, key \
                 FROM {INTERNAL_DATABASE}.{HIDDEN_KEY_ROWS} FINAL \
                 WHERE surface = ? AND hidden = 1)"
            ),
            &[&surface],
        )
        .await?;
        if actual != expected_key_count(&normalized) || registered != actual {
            not_ready!("hidden-key rows");
        }
    }
    for (person, hidden) in [
        (false, normalized.event_keys()),
        (true, normalized.person_keys()),
    ] {
        if hidden.is_empty() {
            continue;
        }
        let column = sanitizer_column(&surface, person);
        let expression = sanitized_json(
            if person {
                "person_properties"
            } else {
                "properties"
            },
            &surface,
            if person { "person" } else { "event" },
            &project.ch_project_id,
            person,
        );
        let state: Option<ColumnState> = admin
            .query(
                "SELECT default_kind, default_expression, comment FROM system.columns \
                 WHERE database = ? AND table = 'events' AND name = ?",
            )
            .bind(DATABASE)
            .bind(&column)
            .fetch_optional()
            .await?;
        match state {
            Some(state)
                if state.default_kind == "MATERIALIZED"
                    && state.default_expression == expression
                    && state.comment == sanitizer_ready_comment(&surface, &expression) => {}
            _ => not_ready!("sanitizer"),
        }
    }
    let events_filter = formatted_where(
        admin,
        &events_policy_using(
            &project.ch_project_id,
            &surface,
            &normalized,
            marker_secret.as_deref(),
        )?,
    )
    .await?;
    let mirror_filter = formatted_where(
        admin,
        &format!("project_id = {}", literal(&project.ch_project_id)),
    )
    .await?;
    let policies: Vec<PolicyState> = admin
        .query(
            "SELECT table, select_filter, apply_to_list FROM system.row_policies \
             WHERE database = ? AND short_name = ?",
        )
        .bind(DATABASE)
        .bind(&surface)
        .fetch_all()
        .await?;
    if policies.len() != MIRRORS.len() + 1 {
        not_ready!("policy count");
    }
    let mut policy_tables = BTreeSet::new();
    for policy in &policies {
        if policy.apply_to_list.len() != 1 || policy.apply_to_list[0] != surface {
            not_ready!("policy grantees");
        }
        let expected = if policy.table == "events" {
            &events_filter
        } else if MIRRORS.contains(&policy.table.as_str()) {
            &mirror_filter
        } else {
            not_ready!("policy table")
        };
        if policy.select_filter.as_deref() != Some(expected.as_str()) {
            not_ready!("policy filter");
        }
        policy_tables.insert(policy.table.as_str());
    }
    if policy_tables.len() != MIRRORS.len() + 1 {
        not_ready!("policy uniqueness");
    }
    if !normalized.person_predicates().is_empty() {
        let dictionary: Option<DictionaryState> = admin
            .query(
                "SELECT toString(status) AS status FROM system.dictionaries \
                 WHERE database = ? AND name = 'person_pass'",
            )
            .bind(&surface)
            .fetch_optional()
            .await?;
        match dictionary {
            Some(state) if state.status == "LOADED" => {}
            _ => not_ready!("dictionary"),
        }
        let secret = match marker_secret.as_deref() {
            Some(secret) => secret,
            None => not_ready!("person secret"),
        };
        let expected_source = formatted_query(
            admin,
            &person_pass_source(&project.ch_project_id, &normalized, secret)?,
        )
        .await?;
        let source_view: Option<ViewState> = admin
            .query(
                "SELECT as_select, create_table_query FROM system.tables \
                 WHERE database = ? AND name = ? AND engine = 'View'",
            )
            .bind(&surface)
            .bind(PERSON_PASS_SOURCE_VIEW)
            .fetch_optional()
            .await?;
        match source_view {
            Some(view) if sql_tokens(&view.as_select) == sql_tokens(&expected_source) => {}
            _ => not_ready!("source view"),
        }
    }
    let expected = expected_grants(&project.ch_project_id, &surface, &normalized);
    let actual: Vec<GrantState> = admin
        .query(
            "SELECT toString(access_type) AS access_type, database, table, column, \
             is_partial_revoke, grant_option \
             FROM system.grants WHERE user_name = ?",
        )
        .bind(&surface)
        .fetch_all()
        .await?;
    if actual.len() != expected.len() {
        not_ready!("grant count");
    }
    let mut actual_grants = BTreeSet::new();
    for grant in actual {
        if grant.is_partial_revoke != 0 || grant.grant_option != 0 {
            not_ready!("grant flags");
        }
        actual_grants.insert((grant.access_type, grant.database, grant.table, grant.column));
    }
    if actual_grants != expected {
        not_ready!("grant set");
    }
    if count(
        admin,
        "SELECT count() AS rows FROM system.role_grants \
         WHERE user_name = ? AND role_name IS NULL",
        &[&surface],
    )
    .await?
        != 0
    {
        not_ready!("role");
    }
    let profile: Vec<ProfileElement> = admin
        .query(
            "SELECT profile_name, role_name, setting_name, inherit_profile \
             FROM system.settings_profile_elements WHERE user_name = ?",
        )
        .bind(&surface)
        .fetch_all()
        .await?;
    match profile.as_slice() {
        [element]
            if element.profile_name.is_none()
                && element.role_name.is_none()
                && element.setting_name.is_none()
                && element.inherit_profile.as_deref() == Some(PROFILE) => {}
        _ => not_ready!("profile"),
    }
    let project_grantees =
        quota_apply_to(admin, &project_quota_name(&project.ch_project_id)).await?;
    if !project_grantees
        .as_ref()
        .is_some_and(|list| list.iter().any(|grantee| grantee == &surface))
    {
        not_ready!("project quota");
    }
    let shared_grantees = quota_apply_to(admin, crate::QUOTA).await?;
    if shared_grantees
        .as_ref()
        .is_some_and(|list| list.iter().any(|grantee| grantee == &surface))
    {
        not_ready!("shared quota");
    }
    Ok(Some(RestrictedDescriptor {
        project: project.ch_project_id.clone(),
        project_id: project.id,
        user: surface.clone(),
        authority_id: access.authority.id.clone(),
        authority_revision: access.authority.revision,
        restriction_digest: digest,
        schema_revision: RESTRICTED_SCHEMA_REVISION,
        sources: normalized.sources(&surface, &project.ch_project_id),
    }))
}

/// Removes the private admission markers of one surface. The marker table is
/// shared across surfaces, so dropping the surface database alone would leave
/// rows that a later surface name could never legitimately reuse.
async fn clear_replay_state(admin: &Client, surface: &str) -> Result<()> {
    // The marker views reference the surface's person dictionary. Drop them
    // before the caller removes that dictionary or deletes state rows: a
    // metadata re-check of a live view would otherwise fail on the missing
    // dictionary and leave the surface half retired.
    //
    // `SYNC` matters: both views read the shared `turmeric.events`, so each is
    // a dependent view in that table's metadata. An asynchronous drop leaves
    // the dependency edge behind while the view is already unresolvable, and a
    // shared-table `ALTER` in that window fails with `UNKNOWN_TABLE` instead of
    // doing its idempotent work. The views hold no data of their own, so
    // waiting for the drop costs nothing.
    let has_database = count(
        admin,
        "SELECT count() AS rows FROM system.databases WHERE name = ?",
        &[surface],
    )
    .await?;
    if has_database != 0 {
        for view in [REPLAY_ADMITTED_VIEW, REPLAY_EXCLUDED_VIEW] {
            admin
                .query(&format!(
                    "DROP TABLE IF EXISTS {}.{} SYNC",
                    ident(surface),
                    ident(view)
                ))
                .execute()
                .await?;
        }
    }
    let has_state = count(
        admin,
        "SELECT count() AS rows FROM system.tables WHERE database = ? AND name = ?",
        &[INTERNAL_DATABASE, REPLAY_SESSION_STATE],
    )
    .await?;
    if has_state != 0 {
        admin
            .query(&format!(
                "ALTER TABLE {INTERNAL_DATABASE}.{REPLAY_SESSION_STATE} \
                 DELETE WHERE surface = {}",
                literal(surface)
            ))
            .execute()
            .await?;
    }
    Ok(())
}

/// Best-effort rollback for a surface that failed before it was published.
/// ClickHouse DDL is not atomic, so remove every object the interrupted
/// provision could have created, not just the user.
async fn cleanup_partial_surface(admin: &Client, surface: &str) -> Result<()> {
    for table in std::iter::once("events").chain(MIRRORS) {
        admin
            .query(&format!(
                "DROP POLICY IF EXISTS {} ON {DATABASE}.{}",
                ident(surface),
                ident(table)
            ))
            .execute()
            .await?;
    }
    admin
        .query(&format!("DROP USER IF EXISTS {}", ident(surface)))
        .execute()
        .await?;
    // The marker views are dependent views of the shared events table: remove
    // them synchronously before any shared-table `ALTER` below, so this
    // rollback never resolves a view its own database drop made unreachable.
    clear_replay_state(admin, surface).await?;
    for person in [false, true] {
        admin
            .query(&format!(
                "ALTER TABLE {DATABASE}.events DROP COLUMN IF EXISTS {}",
                ident(&sanitizer_column(surface, person))
            ))
            .execute()
            .await?;
    }
    clear_hidden_keys(admin, surface).await?;
    admin
        .query(&format!("DROP DATABASE IF EXISTS {}", ident(surface)))
        .execute()
        .await?;
    Ok(())
}

/// Drops the surface for one restriction set: the user, its row policies, the
/// `person_pass` dictionary and source view, the surface database, and the
/// sanitizer columns only this surface used. Idempotent. An existing project
/// quota stays and its grantee list is rebuilt; a never-provisioned surface
/// creates no quota and does not move the reader's accounting.
pub async fn deprovision_restricted(
    admin: &Client,
    project: &Project,
    restrictions: &Restrictions,
) -> Result<()> {
    let normalized = Normalized::new(restrictions)?;
    let (surface, _digest) = normalized.identity(&project.ch_project_id)?;
    deprovision_surface(admin, project, &surface).await
}

/// Retires one surface named by a previously published descriptor.
///
/// This is the artifact owner's removal primitive: after a new manifest no
/// longer carries an authority, the old ClickHouse surface is dropped here.
/// The descriptor must be for `project` and name a provisioner surface; the
/// dropped objects are the same closed set as [`deprovision_restricted`].
pub async fn deprovision_restricted_descriptor(
    admin: &Client,
    project: &Project,
    descriptor: &RestrictedDescriptor,
) -> Result<()> {
    if descriptor.project != project.ch_project_id || descriptor.project_id != project.id {
        return Err(Error::UnsupportedRestriction(
            "restricted descriptor belongs to another project".to_owned(),
        ));
    }
    if !descriptor.user.starts_with(SURFACE_PREFIX)
        || descriptor.user.len() > 128
        || !descriptor.user[SURFACE_PREFIX.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(Error::UnsupportedRestriction(
            "restricted descriptor does not name a provisioner surface".to_owned(),
        ));
    }
    deprovision_surface(admin, project, &descriptor.user).await
}

/// Test seam: `TURMERIC_TEST_FAIL_DEPROVISION=1` makes the next
/// `deprovision_surface` fail before it drops anything. The real CLI cannot be
/// made to fail a prune partway through, and the retry contract needs that
/// failure, so the lifecycle test sets it for one invocation. It is consumed
/// on first use so a later prune in the same process is real.
fn fail_deprovision_once() -> bool {
    static ARMED: std::sync::LazyLock<bool> =
        std::sync::LazyLock::new(|| std::env::var("TURMERIC_TEST_FAIL_DEPROVISION").is_ok());
    if !*ARMED {
        return false;
    }
    static CONSUMED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    !CONSUMED.swap(true, std::sync::atomic::Ordering::Relaxed)
}

async fn deprovision_surface(admin: &Client, project: &Project, surface: &str) -> Result<()> {
    if fail_deprovision_once() {
        return Err(Error::Readers(
            "test seam: deprovision interrupted before any object was dropped".to_owned(),
        ));
    }

    admin
        .query(&format!("DROP USER IF EXISTS {}", ident(surface)))
        .execute()
        .await?;
    for table in std::iter::once("events").chain(MIRRORS) {
        admin
            .query(&format!(
                "DROP POLICY IF EXISTS {} ON {DATABASE}.{}",
                ident(surface),
                ident(table)
            ))
            .execute()
            .await?;
    }
    clear_replay_state(admin, surface).await?;
    admin
        .query(&format!(
            "DROP DICTIONARY IF EXISTS {}.person_pass",
            ident(surface)
        ))
        .execute()
        .await?;
    clear_hidden_keys(admin, surface).await?;
    for person in [false, true] {
        admin
            .query(&format!(
                "ALTER TABLE {DATABASE}.events DROP COLUMN IF EXISTS {}",
                ident(&sanitizer_column(surface, person))
            ))
            .execute()
            .await?;
    }
    admin
        .query(&format!("DROP DATABASE IF EXISTS {}", ident(surface)))
        .execute()
        .await?;
    assign_project_quota_if_present(admin, project).await?;
    tracing::info!(
        event = "chaccess.restricted.deprovisioned",
        surface = %surface,
        ch_project_id = %project.ch_project_id,
        "dropped restricted ClickHouse read surface"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::restricted_restriction_digest;
    use turmeric_query::{KeySelector, Restrictions};

    /// Both sets carry the same two event keys under the old digest encoding:
    /// `key\t` + `event.a\nkey\tevent.b` + `\n` + `key\tevent.c\n` is the same
    /// byte stream as `key\tevent.a\n` + `key\tevent.b\nkey\tevent.c\n`.
    /// Validation now rejects control characters in a key, but the digest must
    /// not depend on that: a key carrying a separator takes a length-prefixed
    /// form, so two different sets never share a surface.
    #[test]
    fn restriction_digests_do_not_collide_across_field_boundaries() {
        let left = Restrictions {
            hidden_keys: vec![
                KeySelector::Event("a\nkey\tevent.b".into()),
                KeySelector::Event("c".into()),
            ],
            ..Restrictions::default()
        };
        let right = Restrictions {
            hidden_keys: vec![
                KeySelector::Event("a".into()),
                KeySelector::Event("b\nkey\tevent.c".into()),
            ],
            ..Restrictions::default()
        };
        assert_ne!(
            restricted_restriction_digest("acme-web", &left),
            restricted_restriction_digest("acme-web", &right),
        );
    }
}
