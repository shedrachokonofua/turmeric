//! The IaC surface every control resource shares (spec §11): the stored versions
//! behind strong ETags, `If-Match` preconditions, the `managed_by` ownership
//! rule and path reference resolution.
//!
//! Resource modules call these helpers inside the transaction that holds the
//! resource's row lock, so a version check, an ownership check and the write
//! that follows cannot interleave with another mutation.

use uuid::Uuid;

use crate::{Error, Result, invalid, validate_slug};

/// What a request asserts about the stored resource before it changes it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Precondition {
    /// `None` when the request carried no `If-Match` header.
    pub if_match: Option<IfMatch>,
    /// The `X-Turmeric-Managed-By` value the request presents.
    pub marker: Option<String>,
}

impl Precondition {
    /// Unconditional and unmarked. Trusted operator paths and tests use it. It
    /// still fails on a managed resource, which needs its owner's marker.
    pub fn unconditional() -> Self {
        Self {
            if_match: Some(IfMatch::Any),
            marker: None,
        }
    }

    /// Matches only the given stored version.
    pub fn version(version: i64) -> Self {
        Self {
            if_match: Some(IfMatch::Versions(vec![version])),
            marker: None,
        }
    }

    /// The same precondition presenting an owner marker.
    pub fn with_marker(mut self, marker: &str) -> Self {
        self.marker = Some(marker.to_owned());
        self
    }
}

/// An `If-Match` header after parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IfMatch {
    /// `*` matches any existing version.
    Any,
    /// Strong entity tags as sent. A tag names one stored representation: the
    /// decimal version is not enough, because a natural key a rename freed can be
    /// reused by a different resource whose version starts at one.
    Tags(Vec<String>),
    /// Strong numeric versions. Library callers (operator paths, tests) name a
    /// version without an identity; HTTP tags always use [`IfMatch::Tags`].
    Versions(Vec<i64>),
}

/// The payload inside an entity tag quotes: the resource identity and version.
/// The identity is the row id, or `"<project id>/<kid>"` for a signing key.
pub fn etag_tag(identity: impl std::fmt::Display, version: i64) -> String {
    format!("{identity}:{version}")
}

/// A path reference: a stable UUID, a natural key (slug, name, IdP subject,
/// kid), or both when the text parses as a UUID.
///
/// Resolution prefers the UUID (`id`) and falls back to the natural key. A PUT
/// whose reference is a UUID that matches nothing creates the resource with
/// that UUID as its id, which is what makes a replayed create idempotent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reference {
    pub id: Option<Uuid>,
    pub natural: String,
}

impl Reference {
    pub fn parse(raw: &str) -> Self {
        Self {
            id: Uuid::parse_str(raw).ok(),
            natural: raw.to_owned(),
        }
    }

    /// The reference for a UUID the caller already holds.
    pub fn by_id(id: Uuid) -> Self {
        Self {
            id: Some(id),
            natural: id.to_string(),
        }
    }
}

/// The outcome of an upsert. Replaying an identical request reports `Unchanged`,
/// which writes no version bump and no audit row.
#[derive(Debug, Clone)]
pub enum Written<T> {
    Created(T),
    Updated(T),
    Unchanged(T),
}

impl<T> Written<T> {
    /// Whether the request created the resource (`201`), as opposed to updating
    /// or confirming it.
    pub fn created(&self) -> bool {
        matches!(self, Self::Created(_))
    }

    pub fn value(&self) -> &T {
        match self {
            Self::Created(value) | Self::Updated(value) | Self::Unchanged(value) => value,
        }
    }

    pub fn into_inner(self) -> T {
        match self {
            Self::Created(value) | Self::Updated(value) | Self::Unchanged(value) => value,
        }
    }
}

/// A `managed_by` field in an update. Absent (`None`) keeps the stored owner,
/// `null` (`Some(None)`) releases it, and a string (`Some(Some(_))`) sets or
/// changes it.
pub type OwnerUpdate = Option<Option<String>>;

/// Validates an owner tag's syntax: the same charset as slugs, safe as a header
/// value and as a path segment.
pub(crate) fn validate_owner(owner: &str) -> Result<()> {
    validate_slug(owner, "managed_by")
}

/// Natural keys and ids are separate namespaces: a reference that is a UUID matches an
/// id first, so a natural key that parses as a UUID could shadow an id. Client-chosen
/// natural keys therefore may not be UUID-shaped.
pub(crate) fn validate_natural_key(value: &str, field: &str) -> Result<()> {
    if Uuid::parse_str(value).is_ok() {
        return Err(invalid(format!(
            "{field} {value:?} must not be a UUID: ids and natural keys are separate namespaces"
        )));
    }
    Ok(())
}

/// The ownership rule (spec §11). Let `stored` be the owner now and `requested`
/// the owner after the update. The marker must equal every owner that is set
/// among the two, so:
///
/// - a managed resource needs its owner's marker, even for a no-op;
/// - claiming an unmanaged resource needs the new owner's marker;
/// - releasing needs the current owner's marker;
/// - transferring from one owner to another is refused: release first.
pub(crate) fn check_owner(
    stored: Option<&str>,
    update: &OwnerUpdate,
    marker: Option<&str>,
) -> Result<()> {
    let requested = match update {
        None => stored,
        Some(value) => value.as_deref(),
    };
    for owner in [stored, requested].into_iter().flatten() {
        if marker != Some(owner) {
            return Err(Error::ManagedBy(owner.to_owned()));
        }
    }
    Ok(())
}

/// Applies `If-Match` to an existing resource at `current`. `required` turns a
/// missing header into [`Error::PreconditionRequired`].
///
/// The HTTP tag is [`etag_tag`]'s identity-bound payload, so a version-one tag
/// from a different resource (a natural key a rename freed) names nothing here.
/// Library callers that assert a bare version still match by version.
pub(crate) fn check_etag(
    current: &str,
    version: i64,
    pre: &Precondition,
    required: bool,
) -> Result<()> {
    match &pre.if_match {
        None if required => Err(Error::PreconditionRequired),
        None | Some(IfMatch::Any) => Ok(()),
        Some(IfMatch::Tags(tags)) if tags.iter().any(|tag| tag == current) => Ok(()),
        Some(IfMatch::Tags(_)) => Err(Error::PreconditionFailed),
        Some(IfMatch::Versions(versions)) if versions.contains(&version) => Ok(()),
        Some(IfMatch::Versions(_)) => Err(Error::PreconditionFailed),
    }
}

pub(crate) fn check_absent(pre: &Precondition) -> Result<()> {
    match pre.if_match {
        None => Ok(()),
        Some(_) => Err(Error::PreconditionFailed),
    }
}

/// The id and natural key a PUT creates. A UUID reference becomes the id, and
/// the natural key comes from the body. A natural reference is the key, and a
/// body natural key, when present, must equal it.
pub(crate) fn create_key(
    reference: &Reference,
    body: Option<&str>,
    field: &str,
) -> Result<(Uuid, String)> {
    let natural = match (reference.id, body) {
        (None, Some(body)) if body != reference.natural => {
            return Err(invalid(format!(
                "{field} must equal the path reference {:?}",
                reference.natural
            )));
        }
        (None, _) => reference.natural.clone(),
        (Some(_), Some(body)) => body.to_owned(),
        (Some(_), None) => return Err(invalid(format!("{field} is required to create this"))),
    };
    Ok((reference.id.unwrap_or_else(Uuid::new_v4), natural))
}

/// The natural key an existing resource keeps or takes. Renaming is allowed only
/// when the resource was reached by its UUID: a natural reference is the key the
/// caller will use next time, so the body may not move it.
pub(crate) fn update_natural(
    reference: &Reference,
    matched_by_id: bool,
    stored: &str,
    body: Option<&str>,
    field: &str,
) -> Result<String> {
    match body {
        None => Ok(stored.to_owned()),
        Some(body) if matched_by_id => Ok(body.to_owned()),
        Some(body) if body == reference.natural => Ok(stored.to_owned()),
        Some(_) => Err(invalid(format!(
            "{field} is the key in the path and cannot change through PUT"
        ))),
    }
}

/// The natural key a create under a reference takes: the path segment, with a body key,
/// when given, required to equal it. For resources whose row id must not be the path
/// UUID, such as a member whose `user_id` is the IdP subject and repeats across orgs.
pub(crate) fn natural_key(
    reference: &Reference,
    body: Option<&str>,
    field: &str,
) -> Result<String> {
    match (reference.id, body) {
        (_, Some(body)) if body != reference.natural => Err(invalid(format!(
            "{field} must equal the path reference {:?}",
            reference.natural
        ))),
        (_, Some(body)) => Ok(body.to_owned()),
        (_, None) => Ok(reference.natural.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owner(value: &str) -> OwnerUpdate {
        Some(Some(value.to_owned()))
    }

    #[test]
    fn owner_marker_must_match_every_owner_touched() {
        // Unmanaged and untouched: nothing to check.
        assert!(check_owner(None, &None, None).is_ok());
        // Managed: the owner's marker, even without a change.
        assert!(check_owner(Some("tofu"), &None, Some("tofu")).is_ok());
        assert!(matches!(
            check_owner(Some("tofu"), &None, None),
            Err(Error::ManagedBy(stored)) if stored == "tofu"
        ));
        assert!(check_owner(Some("tofu"), &None, Some("ui")).is_err());
        // Claim: the new owner's marker.
        assert!(check_owner(None, &owner("tofu"), Some("tofu")).is_ok());
        assert!(check_owner(None, &owner("tofu"), None).is_err());
        // Release: the current owner's marker.
        assert!(check_owner(Some("tofu"), &Some(None), Some("tofu")).is_ok());
        assert!(check_owner(Some("tofu"), &Some(None), None).is_err());
        // Transfer: both owners' markers, which no single request presents.
        assert!(check_owner(Some("tofu"), &owner("other"), Some("tofu")).is_err());
        assert!(check_owner(Some("tofu"), &owner("other"), Some("other")).is_err());
        // Restating the current owner is the managed no-op.
        assert!(check_owner(Some("tofu"), &owner("tofu"), Some("tofu")).is_ok());
    }

    #[test]
    fn if_match_tags_and_requirement() {
        let none = Precondition::default();
        let current = etag_tag("row", 3);
        assert!(matches!(
            check_etag(&current, 3, &none, true),
            Err(Error::PreconditionRequired)
        ));
        assert!(check_etag(&current, 3, &none, false).is_ok());
        assert!(check_etag(&current, 3, &Precondition::unconditional(), true).is_ok());
        assert!(check_etag(&current, 3, &Precondition::version(3), true).is_ok());
        assert!(matches!(
            check_etag(&current, 4, &Precondition::version(3), true),
            Err(Error::PreconditionFailed)
        ));
        let list = Precondition {
            if_match: Some(IfMatch::Tags(vec![etag_tag("row", 2), etag_tag("row", 4)])),
            marker: None,
        };
        assert!(check_etag(&etag_tag("row", 4), 4, &list, true).is_ok());
        // A version-one tag from a different resource names nothing here.
        let foreign = Precondition {
            if_match: Some(IfMatch::Tags(vec![etag_tag("other", 1)])),
            marker: None,
        };
        assert!(matches!(
            check_etag(&etag_tag("row", 1), 1, &foreign, true),
            Err(Error::PreconditionFailed)
        ));
        assert!(check_absent(&none).is_ok());
        assert!(matches!(
            check_absent(&Precondition::unconditional()),
            Err(Error::PreconditionFailed)
        ));
    }

    #[test]
    fn references_prefer_uuid_and_keep_natural_text() {
        let id = Uuid::new_v4();
        let by_id = Reference::parse(&id.to_string());
        assert_eq!(by_id.id, Some(id));
        assert_eq!(Reference::by_id(id), by_id);
        let by_name = Reference::parse("acme");
        assert_eq!(by_name.id, None);
        assert_eq!(by_name.natural, "acme");
    }

    #[test]
    fn creation_key_comes_from_the_path_or_the_body() {
        let by_name = Reference::parse("acme");
        assert_eq!(create_key(&by_name, None, "slug").unwrap().1, "acme");
        assert_eq!(
            create_key(&by_name, Some("acme"), "slug").unwrap().1,
            "acme"
        );
        assert!(create_key(&by_name, Some("other"), "slug").is_err());
        let id = Uuid::new_v4();
        let by_id = Reference::parse(&id.to_string());
        assert_eq!(
            create_key(&by_id, Some("acme"), "slug").unwrap(),
            (id, "acme".to_owned())
        );
        assert!(create_key(&by_id, None, "slug").is_err());
    }

    #[test]
    fn natural_keys_cannot_move_through_their_own_path() {
        let by_name = Reference::parse("acme");
        assert_eq!(
            update_natural(&by_name, false, "acme", None, "slug").unwrap(),
            "acme"
        );
        assert!(update_natural(&by_name, false, "acme", Some("other"), "slug").is_err());
        let id = Uuid::new_v4();
        let by_id = Reference::parse(&id.to_string());
        assert_eq!(
            update_natural(&by_id, true, "acme", Some("renamed"), "slug").unwrap(),
            "renamed"
        );
    }
}
