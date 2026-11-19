//! One trusted read capability for resolution, compilation and execution
//! (spec §11).
//!
//! A capability couples the authenticated ClickHouse client with the closed
//! logical-source mapping selected for its effective access context:
//!
//! - the project reader reads `turmeric.events`, the four project-guarded
//!   definition mirrors and the project identity dictionary, and has the
//!   stored `prop_*` event columns;
//! - a restricted reader reads its provisioned `<surface>.events` view, the
//!   same mirrors under their project policies and the same project identity
//!   dictionary, and has no stored event columns.
//!
//! The mapping is not caller data. [`ProjectReadCapability`] is the explicit
//! no-policy constructor; the restricted implementation is
//! `turmeric_chaccess::ReadCapability`, which the API builds from a ready
//! descriptor. `turmeric-query` cannot depend on that crate (it depends on
//! this one), so it consumes the [`ReadCapability`] trait.
//!
//! Every compiled kind stores the mapping it was compiled against.
//! Execution refuses a capability whose project, event source, identity
//! dictionary or property projection differs, so a restricted compilation can
//! never be paired with the project reader (which would bypass the mandatory
//! row population) and a project compilation can never be paired with a
//! restricted surface (whose columns it does not name). The restriction list
//! is not request data either: the compiler uses it only to refuse an analysis
//! that genuinely needs a hidden structural column, with a typed
//! `restricted-input` error. Hidden JSON keys are masked by the surface
//! sanitizer and keep the ordinary missing/null/type semantics.

use crate::{ColumnSelector, InsightError, Restrictions};

/// Longest table or dictionary source this crate will name in SQL.
const MAX_SOURCE_BYTES: usize = 256;

/// The database every project table, mirror and identity dictionary lives in.
pub(crate) const DATABASE: &str = "turmeric";

/// A trusted read capability. Implementations are server-owned: they select
/// the authenticated client and the sources its credential is allowed to
/// read. The query document cannot influence any method.
pub trait ReadCapability {
    /// The authenticated ClickHouse client. There is no writer fallback.
    fn client(&self) -> &clickhouse::Client;

    /// The authenticated project's `ch_project_id`.
    fn ch_project_id(&self) -> &str;

    /// The canonical event projection: `turmeric.events` for the project
    /// reader, `<surface>.events` for a restricted reader.
    fn event_source(&self) -> &str;

    /// The canonical identity dictionary name. A name without a database is
    /// qualified with [`DATABASE`], matching the descriptor's canonical
    /// `person_identity_<project>` spelling.
    fn identity_source(&self) -> &str;

    /// Whether the event projection carries the compiler-owned stored
    /// `prop_*` columns. A restricted surface does not.
    fn has_materialized_properties(&self) -> bool;

    /// The effective restriction in force, or `None` for the deliberate
    /// no-policy project reader. A restricted context always returns `Some`,
    /// including an empty restriction set. The compiler uses hidden columns
    /// only to refuse a required structural input with a typed error; native
    /// enforcement remains the surface's.
    fn restrictions(&self) -> Option<&Restrictions>;
}

/// The explicit no-policy project-reader capability. This is the
/// unrestricted-within-project context, never a fallback for a restricted one.
#[derive(Clone)]
pub struct ProjectReadCapability {
    client: clickhouse::Client,
    project: String,
    identity: String,
}

impl ProjectReadCapability {
    /// The project reader's authenticated client. Project authorization and
    /// tenant row policies remain the caller's and ClickHouse's job.
    pub fn new(client: clickhouse::Client, ch_project_id: impl Into<String>) -> Self {
        let project = ch_project_id.into();
        let identity = format!("{DATABASE}.person_identity_{project}");
        Self {
            client,
            project,
            identity,
        }
    }
}

impl ReadCapability for ProjectReadCapability {
    fn client(&self) -> &clickhouse::Client {
        &self.client
    }

    fn ch_project_id(&self) -> &str {
        &self.project
    }

    fn event_source(&self) -> &str {
        "turmeric.events"
    }

    fn identity_source(&self) -> &str {
        &self.identity
    }

    fn has_materialized_properties(&self) -> bool {
        true
    }

    fn restrictions(&self) -> Option<&Restrictions> {
        None
    }
}

/// The closed, validated source mapping one compilation uses.
pub(crate) struct ReadPlan<'a> {
    project: &'a str,
    events: String,
    /// The capability's canonical identity source, validated and qualified
    /// once when the plan is built.
    identity: String,
    materialized: bool,
    restrictions: Option<&'a Restrictions>,
}

impl<'a> ReadPlan<'a> {
    /// The explicit project-reader mapping.
    pub(crate) fn project(project: &'a str) -> Result<Self, InsightError> {
        validate_project(project)?;
        Ok(Self {
            project,
            events: format!("{DATABASE}.events"),
            identity: format!("{DATABASE}.person_identity_{project}"),
            materialized: true,
            restrictions: None,
        })
    }

    /// The mapping selected by a trusted capability. The project in the
    /// compile context and the capability must agree.
    pub(crate) fn from_capability(
        capability: &'a dyn ReadCapability,
        project: &'a str,
    ) -> Result<Self, InsightError> {
        validate_project(capability.ch_project_id())?;
        if capability.ch_project_id() != project {
            return Err(InsightError::CompileContext {
                detail: "the read capability belongs to another project".to_owned(),
            });
        }
        validate_source(capability.event_source(), "event source")?;
        validate_source(capability.identity_source(), "identity dictionary")?;
        let identity =
            qualified_identity_checked(capability.identity_source()).ok_or_else(|| {
                InsightError::CompileContext {
                    detail: "invalid identity dictionary in the read capability".to_owned(),
                }
            })?;
        if identity != format!("{DATABASE}.person_identity_{project}") {
            return Err(InsightError::CompileContext {
                detail: "the read capability's identity dictionary is not this project's \
                         canonical dictionary"
                    .to_owned(),
            });
        }
        Ok(Self {
            project,
            events: capability.event_source().to_owned(),
            identity,
            materialized: capability.has_materialized_properties(),
            restrictions: capability.restrictions(),
        })
    }

    pub(crate) fn project_id(&self) -> &str {
        self.project
    }

    pub(crate) fn events(&self) -> &str {
        &self.events
    }

    /// A definition mirror is shared project infrastructure: the restricted
    /// reader is granted the same table under the same project row policy.
    pub(crate) fn mirror(&self, table: &str) -> String {
        format!("{DATABASE}.{table}")
    }

    pub(crate) fn lookup_rows(&self) -> String {
        format!("{DATABASE}.lookup_rows")
    }

    /// The identity expression every kind resolves through. The dictionary
    /// name was validated and qualified once when the plan was built.
    pub(crate) fn identity_sql(&self, distinct_id_sql: &str) -> String {
        format!(
            "dictGetOrDefault('{}', 'person_id', tuple({distinct_id_sql}), {distinct_id_sql})",
            self.identity
        )
    }
    pub(crate) fn property_access(&self) -> crate::materialized::PropertyAccess {
        if self.materialized {
            crate::materialized::PropertyAccess::StoredColumns
        } else {
            crate::materialized::PropertyAccess::JsonOnly
        }
    }

    pub(crate) fn restrictions(&self) -> Option<&Restrictions> {
        self.restrictions
    }

    /// Refuse an analysis that genuinely requires a hidden physical column.
    /// A hidden JSON key is not here: the restricted surface's sanitizer
    /// removes it and the compiler reads the sanitized document, so missing,
    /// null, empty and negative semantics stay the documented masked ones.
    pub(crate) fn require_visible(
        &self,
        columns: &[ColumnSelector],
        feature: &str,
    ) -> Result<(), InsightError> {
        let Some(restrictions) = self.restrictions else {
            return Ok(());
        };
        for column in columns {
            if restrictions.hidden_columns.contains(column) {
                return Err(InsightError::RestrictedInput {
                    selector: column.as_str().to_owned(),
                    feature: feature.to_owned(),
                });
            }
        }
        Ok(())
    }

    pub(crate) fn binding(&self) -> ReadBinding {
        ReadBinding {
            project: self.project.to_owned(),
            events: self.events.clone(),
            identity: self.identity.clone(),
            materialized: self.materialized,
        }
    }
}

/// The immutable source identity stored in every compiled kind. Execution
/// compares it with the supplied capability before sending any SQL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadBinding {
    project: String,
    events: String,
    identity: String,
    materialized: bool,
}

impl ReadBinding {
    pub(crate) fn matches(&self, capability: &dyn ReadCapability) -> bool {
        let Some(identity) = qualified_identity_checked(capability.identity_source()) else {
            return false;
        };
        self.project == capability.ch_project_id()
            && self.events == capability.event_source()
            && self.identity == identity
            && self.materialized == capability.has_materialized_properties()
    }
}

/// The compiled execution error for a capability that does not match the
/// mapping the SQL was compiled against. It carries no query text or tenant
/// data.
pub(crate) fn capability_mismatch() -> clickhouse::error::Error {
    clickhouse::error::Error::Custom(
        "compiled insight is bound to a different read capability".to_owned(),
    )
}

fn validate_project(project: &str) -> Result<(), InsightError> {
    if turmeric_protocol::valid_project_id(project) {
        Ok(())
    } else {
        Err(InsightError::CompileContext {
            detail: "invalid project identifier".to_owned(),
        })
    }
}

fn validate_source(source: &str, kind: &str) -> Result<(), InsightError> {
    if source.is_empty()
        || source.len() > MAX_SOURCE_BYTES
        || !source
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(InsightError::CompileContext {
            detail: format!("invalid {kind} in the read capability"),
        });
    }
    Ok(())
}

fn qualified_identity_checked(source: &str) -> Option<String> {
    if source.is_empty()
        || source.len() > MAX_SOURCE_BYTES
        || !source
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return None;
    }
    if source.contains('.') {
        Some(source.to_owned())
    } else {
        Some(format!("{DATABASE}.{source}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_identity_names_are_qualified_once() {
        assert_eq!(
            qualified_identity_checked("person_identity_dev").as_deref(),
            Some("turmeric.person_identity_dev")
        );
        assert_eq!(
            qualified_identity_checked("turmeric.person_identity_dev").as_deref(),
            Some("turmeric.person_identity_dev")
        );
        assert_eq!(qualified_identity_checked("a`b"), None);
    }

    /// A capability is server-owned, but the compiler still refuses one whose
    /// dictionary is not the project's canonical `person_identity_<project>`:
    /// a stale or hand-edited manifest entry must not make it emit another
    /// project's dictionary (or the project-wide one) into `dictGet`.
    #[test]
    fn a_capability_must_name_the_projects_own_identity_dictionary() {
        struct Fake {
            client: clickhouse::Client,
            project: String,
            identity: String,
        }
        impl ReadCapability for Fake {
            fn client(&self) -> &clickhouse::Client {
                &self.client
            }
            fn ch_project_id(&self) -> &str {
                &self.project
            }
            fn event_source(&self) -> &str {
                "surface.events"
            }
            fn identity_source(&self) -> &str {
                &self.identity
            }
            fn has_materialized_properties(&self) -> bool {
                false
            }
            fn restrictions(&self) -> Option<&Restrictions> {
                None
            }
        }
        let capability = |identity: &str| Fake {
            client: clickhouse::Client::default(),
            project: "project-a".to_owned(),
            identity: identity.to_owned(),
        };
        for canonical in [
            "person_identity_project-a",
            "turmeric.person_identity_project-a",
        ] {
            let fake = capability(canonical);
            let plan = ReadPlan::from_capability(&fake, "project-a")
                .expect("the project's canonical dictionary");
            assert_eq!(plan.identity_sql("distinct_id"), {
                "dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', \
                 tuple(distinct_id), distinct_id)"
            });
        }
        for foreign in [
            "person_identity_project-b",
            "turmeric.person_identity_project-b",
            "person_identity",
        ] {
            let error = ReadPlan::from_capability(&capability(foreign), "project-a")
                .err()
                .unwrap_or_else(|| panic!("{foreign} must be refused"));
            assert!(
                matches!(error, InsightError::CompileContext { .. }),
                "{foreign}: {error:?}"
            );
        }
    }
}
