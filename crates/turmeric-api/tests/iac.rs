//! Real-database contract tests for the IaC rules on control resources (spec §11):
//! strong ETags, `If-Match` preconditions, idempotent PUT, the `managed_by` owner
//! marker and write-once secrets, one test per resource kind. Each test skips
//! without `TURMERIC_DATABASE_URL`, and fails there when `TURMERIC_REQUIRE_SERVICES=1`.
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, HeaderName, Request, StatusCode, header},
};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use turmeric_api::{AppState, router};
use turmeric_control::{Actor, Control, NewApiToken, Role, Scope};
use uuid::Uuid;

const ABOUT_BLANK: &str = "about:blank";
const PRECONDITION_FAILED: &str = "urn:turmeric:problem:precondition-failed";
const PRECONDITION_REQUIRED: &str = "urn:turmeric:problem:precondition-required";
const MANAGED_BY: &str = "urn:turmeric:problem:managed-by";
const MARKER_HEADER: &str = "X-Turmeric-Managed-By";

fn app(control: Control) -> Router {
    router(AppState {
        control,
        sdk: None,
        clickhouse: clickhouse::Client::default(),
        readers: None,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: None,
        kek_lookup: None,
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    })
}

/// The control store behind every test, or `None` when no database is configured.
async fn harness() -> Option<Control> {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert_ne!(
                std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
                Ok("1")
            );
            return None;
        }
    };
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    Some(control)
}

fn suffix() -> String {
    Uuid::new_v4().simple().to_string()
}

/// The strong entity tag of one stored version.
fn tag(version: i64) -> String {
    format!("\"{version}\"")
}

/// The identity-bound tag for a bare `"<version>"` guard, derived from the
/// resource the path names. The server emits `"<identity>:<version>"`; tests
/// that hold a version constant should not have to repeat every id.
fn bound_tag(path: &str, if_match: &str) -> String {
    let Some(version) = if_match
        .strip_prefix('"')
        .and_then(|tag| tag.strip_suffix('"'))
        .filter(|version| !version.is_empty() && version.bytes().all(|byte| byte.is_ascii_digit()))
    else {
        return if_match.to_owned();
    };
    let segments: Vec<&str> = path.split('/').collect();
    if let Some(index) = segments
        .iter()
        .position(|segment| *segment == "signing-keys")
        && index >= 1
        && segments.len() > index + 1
    {
        return format!(
            "\"{}/{}:{version}\"",
            segments[index - 1],
            segments[index + 1]
        );
    }
    match segments
        .iter()
        .rev()
        .find_map(|segment| Uuid::parse_str(segment).ok())
    {
        Some(id) => format!("\"{id}:{version}\""),
        None => if_match.to_owned(),
    }
}

/// The `If-Match` and owner-marker headers one call presents.
#[derive(Default)]
struct Guard {
    if_match: Option<String>,
    marker: Option<String>,
}

impl Guard {
    /// `If-Match` naming one strong version.
    fn at(version: i64) -> Self {
        Self {
            if_match: Some(tag(version)),
            marker: None,
        }
    }

    /// `If-Match: *`, which matches any existing version.
    fn any() -> Self {
        Self {
            if_match: Some("*".to_owned()),
            marker: None,
        }
    }

    /// A verbatim `If-Match`, for weak and malformed tags.
    fn raw(value: &str) -> Self {
        Self {
            if_match: Some(value.to_owned()),
            marker: None,
        }
    }

    /// The same call presenting an owner marker.
    fn marked(self, owner: &str) -> Self {
        Self {
            marker: Some(owner.to_owned()),
            ..self
        }
    }
}

/// One response: the status, the headers the contract names and the JSON body.
struct Reply {
    status: StatusCode,
    etag: Option<String>,
    location: Option<String>,
    body: Value,
}

fn header_text(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    headers
        .get(name)
        .map(|value| value.to_str().unwrap().to_owned())
}

/// One principal's calls: the router and the bearer token it authenticates with.
#[derive(Clone, Copy)]
struct Caller<'a> {
    app: &'a Router,
    token: &'a str,
}

impl Caller<'_> {
    async fn call(&self, method: &str, path: &str, guard: Guard, body: Value) -> Reply {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(header::AUTHORIZATION, format!("Bearer {}", self.token))
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(if_match) = guard.if_match {
            request = request.header(header::IF_MATCH, bound_tag(path, &if_match));
        }
        if let Some(owner) = guard.marker {
            request = request.header(MARKER_HEADER, owner);
        }
        let response = self
            .app
            .clone()
            .oneshot(request.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        if status.is_client_error() {
            assert_eq!(headers[header::CONTENT_TYPE], "application/problem+json");
        }
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        Reply {
            status,
            etag: header_text(&headers, header::ETAG),
            location: header_text(&headers, header::LOCATION),
            body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        }
    }

    async fn get(&self, path: &str) -> Reply {
        self.call("GET", path, Guard::default(), Value::Null).await
    }

    async fn put(&self, path: &str, guard: Guard, body: Value) -> Reply {
        self.call("PUT", path, guard, body).await
    }

    async fn patch(&self, path: &str, guard: Guard, body: Value) -> Reply {
        self.call("PATCH", path, guard, body).await
    }

    async fn post(&self, path: &str, guard: Guard, body: Value) -> Reply {
        self.call("POST", path, guard, body).await
    }

    async fn delete(&self, path: &str, guard: Guard) -> Reply {
        self.call("DELETE", path, guard, Value::Null).await
    }

    /// Reads `path` again and asserts the ETag and the representation are `before`.
    async fn assert_unchanged(&self, path: &str, before: &Reply) {
        let now = self.get(path).await;
        assert_eq!(now.status, StatusCode::OK);
        assert_eq!(now.etag, before.etag);
        assert_eq!(now.body, before.body);
    }
}

/// Asserts an RFC 9457 problem by its status and `type`.
fn assert_problem(reply: &Reply, status: StatusCode, kind: &str) {
    assert_eq!(reply.status, status, "body: {}", reply.body);
    assert_eq!(reply.body["type"], kind, "body: {}", reply.body);
    assert_eq!(reply.body["status"], json!(status.as_u16()));
}

fn assert_stale(reply: &Reply) {
    assert_problem(reply, StatusCode::PRECONDITION_FAILED, PRECONDITION_FAILED);
}

fn assert_precondition_required(reply: &Reply) {
    assert_problem(
        reply,
        StatusCode::PRECONDITION_REQUIRED,
        PRECONDITION_REQUIRED,
    );
}

fn assert_managed_by(reply: &Reply) {
    assert_problem(reply, StatusCode::CONFLICT, MANAGED_BY);
}

fn assert_forbidden(reply: &Reply) {
    assert_problem(reply, StatusCode::FORBIDDEN, ABOUT_BLANK);
}

fn assert_not_found(reply: &Reply) {
    assert_problem(reply, StatusCode::NOT_FOUND, ABOUT_BLANK);
}

fn assert_conflict(reply: &Reply) {
    assert_problem(reply, StatusCode::CONFLICT, ABOUT_BLANK);
}

/// The strong ETag names `version`, and the representation reports that version.
fn assert_version(reply: &Reply, version: i64, reported: &Value) {
    let etag = reply
        .etag
        .as_deref()
        .expect("a stored resource has an ETag");
    assert!(
        etag.ends_with(&format!(":{version}\"")),
        "the tag names version {version}: {etag}"
    );
    assert_eq!(reported, &json!(version), "body: {}", reply.body);
}

/// Audit rows recorded against one resource: a write adds one, a no-op adds none.
async fn audit_rows(c: &Control, resource: Uuid) -> i64 {
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_log WHERE resource_id = $1")
        .bind(resource)
        .fetch_one(c.pool())
        .await
        .unwrap();
    rows
}

/// A representation without its write-only field, `plaintext` or `secret`.
fn without(body: &Value, field: &str) -> Value {
    let mut body = body.clone();
    body.as_object_mut().unwrap().remove(field);
    body
}

/// A virtual-event definition document.
fn virtual_event(event: &str) -> Value {
    json!({"matchers": [{"event": event, "filters": []}]})
}

/// A token that acts as one member, carries every scope and is capped at `role`.
async fn member_token(c: &Control, org: Uuid, member: Uuid, role: Role) -> String {
    c.create_api_token(
        NewApiToken {
            org,
            actor: Actor::Member(member),
            scopes: Scope::ALL.to_vec(),
            project: None,
            min_role: role,
            expires_at: None,
        },
        &Actor::Platform,
    )
    .await
    .unwrap()
    .plaintext
}

/// An org with an owner and a viewer, each acting through its own member token.
struct Tenant {
    org: Uuid,
    owner: String,
    viewer: String,
}

async fn tenant(c: &Control, label: &str, suffix: &str) -> Tenant {
    let org = c
        .create_org(
            &format!("{label}-{suffix}"),
            &format!("Tenant {label}"),
            &Actor::Platform,
        )
        .await
        .unwrap();
    let owner = c
        .add_member(
            org.id,
            &format!("owner-{suffix}"),
            "owner@example.test",
            Role::Owner,
            &Actor::Platform,
        )
        .await
        .unwrap();
    let viewer = c
        .add_member(
            org.id,
            &format!("viewer-{suffix}"),
            "viewer@example.test",
            Role::Viewer,
            &Actor::Platform,
        )
        .await
        .unwrap();
    Tenant {
        org: org.id,
        owner: member_token(c, org.id, owner.id, Role::Owner).await,
        viewer: member_token(c, org.id, viewer.id, Role::Viewer).await,
    }
}

/// Creates a project through the API; returns its id and the id of its active key. The
/// create response and a later read name the same representation under one ETag.
async fn create_project(a: &Router, t: &Tenant, suffix: &str) -> (Uuid, String) {
    let owner = Caller {
        app: a,
        token: &t.owner,
    };
    let created = owner
        .post(
            &format!("/api/v1/orgs/{}/projects", t.org),
            Guard::default(),
            json!({
                "slug": format!("p-{suffix}"),
                "name": "Project",
                "ch_project_id": format!("p-{suffix}"),
                "origins": ["https://example.test"]
            }),
        )
        .await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    assert_version(&created, 1, &created.body["project"]["version"]);
    let project = Uuid::parse_str(created.body["project"]["id"].as_str().unwrap()).unwrap();
    let read = owner.get(&format!("/api/v1/projects/{project}")).await;
    assert_eq!(read.etag, created.etag);
    assert_eq!(read.body, created.body);
    let kid = created.body["signing_key"]["kid"]
        .as_str()
        .unwrap()
        .to_owned();
    (project, kid)
}

#[tokio::test]
async fn org_iac_contract() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    // Only the platform creates an org, so the bootstrap org's platform token PUTs the new one.
    let bootstrap = c
        .create_org(&format!("boot-{suffix}"), "Bootstrap", &Actor::Platform)
        .await
        .unwrap();
    let platform_token = c
        .create_api_token(
            NewApiToken {
                org: bootstrap.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: None,
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap()
        .plaintext;
    let a = app(c.clone());
    let platform = Caller {
        app: &a,
        token: &platform_token,
    };
    let id = Uuid::new_v4();
    let path = format!("/api/v1/orgs/{id}");
    let slug = format!("org-{suffix}");
    let document = json!({"slug": slug, "name": "IaC"});

    // Import: a PUT under a client-chosen id creates the org; GET by id or by slug reads it.
    let created = platform
        .put(&path, Guard::default(), document.clone())
        .await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.location.as_deref(), Some(path.as_str()));
    assert_version(&created, 1, &created.body["version"]);

    // A taken natural key is 409 and writes nothing. The detail is generic: the database
    // message would name the index, the column and the stored value. The slug carries a
    // value that must not appear, and the body must carry no database diagnostics.
    let taken = platform
        .put(
            &format!("/api/v1/orgs/{}", Uuid::new_v4()),
            Guard::default(),
            document.clone(),
        )
        .await;
    assert_conflict(&taken);
    let text = taken.body.to_string();
    assert!(
        !text.contains(&suffix),
        "the stored key leaked into the problem: {text}"
    );
    let lower = text.to_lowercase();
    for diagnostic in ["duplicate key", "constraint", "unique", "orgs_slug"] {
        assert!(
            !lower.contains(diagnostic),
            "database diagnostic {diagnostic:?} leaked into the problem: {text}"
        );
    }
    assert!(
        taken.body["detail"]
            .as_str()
            .is_some_and(|detail| !detail.trim().is_empty()),
        "the conflict must explain itself: {text}"
    );

    // A slug may not be UUID-shaped: ids and natural keys are separate namespaces.
    let bad_slug = platform
        .put(
            &format!("/api/v1/orgs/{}", Uuid::new_v4()),
            Guard::default(),
            json!({"slug": Uuid::new_v4().to_string(), "name": "Nope"}),
        )
        .await;
    assert_eq!(
        bad_slug.status,
        StatusCode::BAD_REQUEST,
        "{}",
        bad_slug.body
    );
    let by_id = platform.get(&path).await;
    assert_eq!(by_id.etag, created.etag);
    assert_eq!(by_id.body, created.body);
    let by_slug = platform.get(&format!("/api/v1/orgs/{slug}")).await;
    assert_eq!(by_slug.body, created.body);

    // An identical replay is 200 with the same version and no audit row. It still needs If-Match.
    let rows = audit_rows(&c, id).await;
    let replay = platform.put(&path, Guard::at(1), document.clone()).await;
    assert_eq!(replay.status, StatusCode::OK);
    assert_version(&replay, 1, &replay.body["version"]);
    assert_eq!(replay.body, created.body);
    assert_eq!(audit_rows(&c, id).await, rows);
    let bare = platform
        .put(&path, Guard::default(), document.clone())
        .await;
    assert_precondition_required(&bare);

    // A missing precondition changes nothing; the current one bumps the version by exactly one.
    let before = platform.get(&path).await;
    let refused = platform
        .patch(&path, Guard::default(), json!({"name": "Renamed"}))
        .await;
    assert_precondition_required(&refused);
    platform.assert_unchanged(&path, &before).await;
    let renamed = platform
        .patch(&path, Guard::at(1), json!({"name": "Renamed"}))
        .await;
    assert_eq!(renamed.status, StatusCode::OK);
    assert_version(&renamed, 2, &renamed.body["version"]);
    assert_eq!(renamed.body["name"], "Renamed");
    let renamed_at = platform.get(&path).await;
    assert_eq!(renamed_at.etag, renamed.etag);
    assert_eq!(renamed_at.body, renamed.body);

    // A stale tag, a weak tag naming the current version, and a malformed tag all fail.
    for guard in [Guard::at(1), Guard::raw("W/\"2\""), Guard::raw("2")] {
        let stale = platform.patch(&path, guard, json!({"name": "Stale"})).await;
        assert_stale(&stale);
    }
    platform.assert_unchanged(&path, &renamed_at).await;

    // `*` matches any existing version.
    let any = platform
        .patch(&path, Guard::any(), json!({"name": "Any"}))
        .await;
    assert_eq!(any.status, StatusCode::OK);
    assert_version(&any, 3, &any.body["version"]);

    // Claiming needs the new owner's marker; the owner's marker then gates every write.
    let claimed = platform
        .patch(
            &path,
            Guard::at(3).marked("opentofu"),
            json!({"managed_by": "opentofu"}),
        )
        .await;
    assert_version(&claimed, 4, &claimed.body["version"]);
    assert_eq!(claimed.body["managed_by"], "opentofu");
    let owned = platform.get(&path).await;
    for guard in [Guard::at(4), Guard::at(4).marked("ui")] {
        let refused = platform
            .patch(&path, guard, json!({"name": "Unowned"}))
            .await;
        assert_managed_by(&refused);
    }
    let refused = platform.put(&path, Guard::at(4), document.clone()).await;
    assert_managed_by(&refused);
    platform.assert_unchanged(&path, &owned).await;
    let managed = platform
        .patch(
            &path,
            Guard::at(4).marked("opentofu"),
            json!({"name": "Managed"}),
        )
        .await;
    assert_version(&managed, 5, &managed.body["version"]);

    // Releasing needs the current owner's marker.
    let wrong_owner = platform
        .patch(
            &path,
            Guard::at(5).marked("ui"),
            json!({"managed_by": null}),
        )
        .await;
    assert_managed_by(&wrong_owner);
    let released = platform
        .patch(
            &path,
            Guard::at(5).marked("opentofu"),
            json!({"managed_by": null}),
        )
        .await;
    assert_version(&released, 6, &released.body["version"]);
    assert!(released.body["managed_by"].is_null());

    // A viewer is refused by role before any precondition is read.
    let viewer = c
        .add_member(
            id,
            &format!("viewer-{suffix}"),
            "viewer@example.test",
            Role::Viewer,
            &Actor::Platform,
        )
        .await
        .unwrap();
    let viewer_token = member_token(&c, id, viewer.id, Role::Viewer).await;
    let viewer_caller = Caller {
        app: &a,
        token: &viewer_token,
    };
    assert_forbidden(
        &viewer_caller
            .patch(&path, Guard::default(), json!({"name": "Viewer"}))
            .await,
    );
    assert_forbidden(
        &viewer_caller
            .put(&path, Guard::default(), document.clone())
            .await,
    );

    // Another org's owner, and an unknown org, are 404 whatever the precondition.
    let other = tenant(&c, "other", &suffix).await;
    let foreign = Caller {
        app: &a,
        token: &other.owner,
    };
    assert_not_found(
        &foreign
            .patch(&path, Guard::default(), json!({"name": "Foreign"}))
            .await,
    );
    let ghost = format!("/api/v1/orgs/{}", Uuid::new_v4());
    assert_not_found(
        &platform
            .patch(&ghost, Guard::default(), json!({"name": "Ghost"}))
            .await,
    );
}

#[tokio::test]
async fn a_reused_natural_key_rejects_the_previous_resources_etag() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let bootstrap = c
        .create_org(&format!("boot-{suffix}"), "Bootstrap", &Actor::Platform)
        .await
        .unwrap();
    let platform_token = c
        .create_api_token(
            NewApiToken {
                org: bootstrap.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: None,
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap()
        .plaintext;
    let a = app(c.clone());
    let platform = Caller {
        app: &a,
        token: &platform_token,
    };
    let slug = format!("reuse-{suffix}");
    let first = Uuid::new_v4();
    let first_path = format!("/api/v1/orgs/{first}");
    let created = platform
        .put(
            &first_path,
            Guard::default(),
            json!({"slug": slug, "name": "First"}),
        )
        .await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    assert_version(&created, 1, &created.body["version"]);
    let old_tag = created.etag.clone().expect("the create carries an ETag");

    // A rename frees the slug, and a new resource takes it at version one.
    let renamed = platform
        .patch(
            &first_path,
            Guard::at(1),
            json!({"slug": format!("{slug}-renamed")}),
        )
        .await;
    assert_eq!(renamed.status, StatusCode::OK, "{}", renamed.body);
    let second = Uuid::new_v4();
    let second_path = format!("/api/v1/orgs/{second}");
    let fresh = platform
        .put(
            &second_path,
            Guard::default(),
            json!({"slug": slug, "name": "Second"}),
        )
        .await;
    assert_eq!(fresh.status, StatusCode::CREATED, "{}", fresh.body);
    assert_version(&fresh, 1, &fresh.body["version"]);

    // The first resource's tag names its id, so it cannot authorize a write to
    // the newcomer that inherited the natural key.
    let hijack = platform
        .patch(
            &second_path,
            Guard::raw(&old_tag),
            json!({"name": "Hijacked"}),
        )
        .await;
    assert_stale(&hijack);
    let unchanged = platform.get(&second_path).await;
    assert_eq!(unchanged.body, fresh.body);
    assert_eq!(unchanged.etag, fresh.etag);
}

#[tokio::test]
async fn project_iac_contract() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let t = tenant(&c, "a", &suffix).await;
    let other = tenant(&c, "b", &suffix).await;
    let a = app(c.clone());
    let owner = Caller {
        app: &a,
        token: &t.owner,
    };
    let viewer = Caller {
        app: &a,
        token: &t.viewer,
    };
    let foreign = Caller {
        app: &a,
        token: &other.owner,
    };
    let project = Uuid::new_v4();
    let import = format!("/api/v1/orgs/{}/projects/{project}", t.org);
    let path = format!("/api/v1/projects/{project}");
    let document = |name: &str| {
        json!({
            "slug": format!("web-{suffix}"),
            "name": name,
            "ch_project_id": format!("web-{suffix}"),
            "origins": ["https://example.test"]
        })
    };

    // Import: the org-scoped PUT creates under the client's id; both reads return the document.
    let created = owner.put(&import, Guard::default(), document("Web")).await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.location.as_deref(), Some(path.as_str()));
    assert_version(&created, 1, &created.body["project"]["version"]);

    // A project slug may not be UUID-shaped either.
    let bad_slug = owner
        .post(
            &format!("/api/v1/orgs/{}/projects", t.org),
            Guard::default(),
            json!({
                "slug": Uuid::new_v4().to_string(),
                "name": "Nope",
                "ch_project_id": format!("bad-{suffix}"),
                "origins": ["https://example.test"]
            }),
        )
        .await;
    assert_eq!(
        bad_slug.status,
        StatusCode::BAD_REQUEST,
        "{}",
        bad_slug.body
    );
    let by_id = owner.get(&path).await;
    assert_eq!(by_id.etag, created.etag);
    assert_eq!(by_id.body, created.body);
    assert_eq!(owner.get(&import).await.body, created.body);

    // An identical replay is 200 with the same version and no audit row. It still needs If-Match.
    let rows = audit_rows(&c, project).await;
    let replay = owner.put(&import, Guard::at(1), document("Web")).await;
    assert_eq!(replay.status, StatusCode::OK);
    assert_version(&replay, 1, &replay.body["project"]["version"]);
    assert_eq!(replay.body, created.body);
    assert_eq!(audit_rows(&c, project).await, rows);
    assert_precondition_required(&owner.put(&import, Guard::default(), document("Web")).await);

    // PATCH: a missing precondition changes nothing; the current one bumps the version by one.
    let before = owner.get(&path).await;
    let refused = owner
        .patch(&path, Guard::default(), json!({"name": "Web 2"}))
        .await;
    assert_precondition_required(&refused);
    owner.assert_unchanged(&path, &before).await;
    let patched = owner
        .patch(&path, Guard::at(1), json!({"name": "Web 2"}))
        .await;
    assert_eq!(patched.status, StatusCode::OK);
    assert_version(&patched, 2, &patched.body["project"]["version"]);
    assert_eq!(patched.body["project"]["name"], "Web 2");
    let patched_at = owner.get(&path).await;
    assert_eq!(patched_at.etag, patched.etag);
    assert_eq!(patched_at.body, patched.body);

    // A stale precondition is 412 on PATCH and on the org-scoped PUT; nothing changes.
    assert_stale(
        &owner
            .patch(&path, Guard::at(1), json!({"name": "Stale"}))
            .await,
    );
    assert_stale(&owner.put(&import, Guard::at(1), document("Stale")).await);
    owner.assert_unchanged(&path, &patched_at).await;
    assert_precondition_required(
        &owner
            .put(&import, Guard::default(), document("Stale"))
            .await,
    );
    owner.assert_unchanged(&path, &patched_at).await;

    // The org-scoped PUT with the current version replaces the document.
    let replaced = owner.put(&import, Guard::at(2), document("Web 3")).await;
    assert_eq!(replaced.status, StatusCode::OK);
    assert_version(&replaced, 3, &replaced.body["project"]["version"]);
    assert_eq!(replaced.body["project"]["name"], "Web 3");

    // Claiming needs the new owner's marker; the owner's marker then gates every write.
    let claimed = owner
        .patch(
            &path,
            Guard::at(3).marked("opentofu"),
            json!({"managed_by": "opentofu"}),
        )
        .await;
    assert_version(&claimed, 4, &claimed.body["project"]["version"]);
    assert_eq!(claimed.body["project"]["managed_by"], "opentofu");
    let owned = owner.get(&path).await;
    assert_managed_by(
        &owner
            .patch(&path, Guard::at(4), json!({"name": "Unowned"}))
            .await,
    );
    assert_managed_by(
        &owner
            .patch(&path, Guard::at(4).marked("ui"), json!({"name": "Unowned"}))
            .await,
    );
    assert_managed_by(&owner.put(&import, Guard::at(4), document("Unowned")).await);
    owner.assert_unchanged(&path, &owned).await;
    let managed = owner
        .patch(
            &path,
            Guard::at(4).marked("opentofu"),
            json!({"name": "Managed"}),
        )
        .await;
    assert_version(&managed, 5, &managed.body["project"]["version"]);

    // Releasing needs the current owner's marker.
    assert_managed_by(
        &owner
            .patch(
                &path,
                Guard::at(5).marked("ui"),
                json!({"managed_by": null}),
            )
            .await,
    );
    let released = owner
        .patch(
            &path,
            Guard::at(5).marked("opentofu"),
            json!({"managed_by": null}),
        )
        .await;
    assert_version(&released, 6, &released.body["project"]["version"]);
    assert!(released.body["project"]["managed_by"].is_null());

    // A viewer is refused by role before any precondition; another org's owner and unknown
    // projects are 404 whatever the precondition.
    assert_forbidden(
        &viewer
            .patch(&path, Guard::default(), json!({"name": "Viewer"}))
            .await,
    );
    assert_forbidden(
        &viewer
            .put(&import, Guard::default(), document("Viewer"))
            .await,
    );
    assert_not_found(
        &foreign
            .patch(&path, Guard::default(), json!({"name": "Foreign"}))
            .await,
    );
    assert_not_found(
        &foreign
            .put(&import, Guard::default(), document("Foreign"))
            .await,
    );
    let ghost = format!("/api/v1/projects/{}", Uuid::new_v4());
    assert_not_found(
        &owner
            .patch(&ghost, Guard::default(), json!({"name": "Ghost"}))
            .await,
    );
}

#[tokio::test]
async fn member_iac_contract() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let t = tenant(&c, "m", &suffix).await;
    let other = tenant(&c, "n", &suffix).await;
    let a = app(c.clone());
    let owner = Caller {
        app: &a,
        token: &t.owner,
    };
    let viewer = Caller {
        app: &a,
        token: &t.viewer,
    };
    let foreign = Caller {
        app: &a,
        token: &other.owner,
    };
    let user = format!("user-{suffix}");
    let path = format!("/api/v1/orgs/{}/members/{user}", t.org);
    let by_user = format!("/api/v1/orgs/{}/members/{user}", t.org);
    let document =
        |role: &str| json!({"user_id": user, "email": "member@example.test", "role": role});

    // Import: a PUT under the subject creates the member; its subject and minted id both read it.
    let created = owner.put(&path, Guard::default(), document("member")).await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_version(&created, 1, &created.body["version"]);
    assert_eq!(created.body["user_id"].as_str(), Some(user.as_str()));
    let member = Uuid::parse_str(created.body["id"].as_str().unwrap()).unwrap();
    // Later mutations address the stable id; the subject path is the import and
    // replay surface, whose bare versions cannot name the row.
    let path = format!("/api/v1/orgs/{}/members/{member}", t.org);
    assert_eq!(
        created.location.as_deref(),
        Some(format!("/api/v1/orgs/{}/members/{member}", t.org).as_str())
    );
    let by_id = owner
        .get(&format!("/api/v1/orgs/{}/members/{member}", t.org))
        .await;
    assert_eq!(by_id.etag, created.etag);
    assert_eq!(by_id.body, created.body);
    assert_eq!(owner.get(&by_user).await.body, created.body);

    // An identical replay is 200 with the same version and no audit row.
    let rows = audit_rows(&c, member).await;
    let replay = owner
        .put(
            &path,
            Guard::raw(created.etag.as_deref().unwrap()),
            document("member"),
        )
        .await;
    assert_eq!(replay.status, StatusCode::OK);
    assert_version(&replay, 1, &replay.body["version"]);
    assert_eq!(replay.body, created.body);
    assert_eq!(audit_rows(&c, member).await, rows);

    // PATCH the role: a missing precondition is 428, a stale one 412; the current one bumps.
    let before = owner.get(&path).await;
    assert_precondition_required(
        &owner
            .patch(&path, Guard::default(), json!({"role": "viewer"}))
            .await,
    );
    owner.assert_unchanged(&path, &before).await;
    let demoted = owner
        .patch(&path, Guard::at(1), json!({"role": "viewer"}))
        .await;
    assert_version(&demoted, 2, &demoted.body["version"]);
    assert_eq!(demoted.body["role"], "viewer");
    let demoted_at = owner.get(&path).await;
    assert_stale(
        &owner
            .patch(&path, Guard::at(1), json!({"role": "admin"}))
            .await,
    );
    assert_stale(&owner.put(&path, Guard::at(1), document("member")).await);
    assert_precondition_required(&owner.put(&path, Guard::default(), document("member")).await);
    owner.assert_unchanged(&path, &demoted_at).await;
    let promoted = owner.put(&path, Guard::at(2), document("member")).await;
    assert_version(&promoted, 3, &promoted.body["version"]);
    assert_eq!(promoted.body["role"], "member");

    // Claiming with PUT needs the marker; every later write presents it.
    let mut claim = document("member");
    claim["managed_by"] = json!("opentofu");
    let claimed = owner
        .put(&path, Guard::at(3).marked("opentofu"), claim)
        .await;
    assert_version(&claimed, 4, &claimed.body["version"]);
    assert_eq!(claimed.body["managed_by"], "opentofu");
    let owned = owner.get(&path).await;
    assert_managed_by(
        &owner
            .patch(&path, Guard::at(4), json!({"role": "viewer"}))
            .await,
    );
    assert_managed_by(
        &owner
            .patch(&path, Guard::at(4).marked("ui"), json!({"role": "viewer"}))
            .await,
    );
    assert_managed_by(&owner.put(&path, Guard::at(4), document("viewer")).await);
    assert_managed_by(&owner.delete(&path, Guard::at(4)).await);
    owner.assert_unchanged(&path, &owned).await;
    let owned_patch = owner
        .patch(
            &path,
            Guard::at(4).marked("opentofu"),
            json!({"role": "viewer"}),
        )
        .await;
    assert_version(&owned_patch, 5, &owned_patch.body["version"]);

    // Releasing needs the current owner's marker.
    let mut release = document("viewer");
    release["managed_by"] = Value::Null;
    assert_managed_by(
        &owner
            .put(&path, Guard::at(5).marked("ui"), release.clone())
            .await,
    );
    let released = owner
        .put(&path, Guard::at(5).marked("opentofu"), release)
        .await;
    assert_version(&released, 6, &released.body["version"]);
    assert!(released.body["managed_by"].is_null());
    let released_at = owner.get(&path).await;

    // A viewer is refused by role before any precondition; another org's owner and unknown
    // members are 404.
    assert_forbidden(
        &viewer
            .patch(&path, Guard::default(), json!({"role": "viewer"}))
            .await,
    );
    assert_forbidden(&viewer.delete(&path, Guard::default()).await);
    assert_not_found(
        &foreign
            .patch(&path, Guard::default(), json!({"role": "viewer"}))
            .await,
    );
    let ghost = format!("/api/v1/orgs/{}/members/{}", t.org, Uuid::new_v4());
    assert_not_found(
        &owner
            .patch(&ghost, Guard::default(), json!({"role": "viewer"}))
            .await,
    );

    // Removal needs the current version: stale and missing are refused; the current removes.
    assert_stale(&owner.delete(&path, Guard::at(5)).await);
    assert_precondition_required(&owner.delete(&path, Guard::default()).await);
    owner.assert_unchanged(&path, &released_at).await;
    let removed = owner.delete(&path, Guard::at(6)).await;
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
    assert_not_found(&owner.get(&path).await);

    // The subject is free afterwards. Re-adding it creates a new member with a
    // new id at version 1; the tombstone keeps the old id, so a binding made to
    // the removed member never resolves through the newcomer.
    let recreated = owner
        .put(&by_user, Guard::default(), document("member"))
        .await;
    assert_eq!(recreated.status, StatusCode::CREATED, "{}", recreated.body);
    assert_version(&recreated, 1, &recreated.body["version"]);
    let recreated_id = recreated.body["id"].as_str().unwrap();
    assert_ne!(recreated_id, member.to_string());
    assert_stale(&owner.delete(&by_user, Guard::at(7)).await);
}

#[tokio::test]
async fn member_uuid_subject_creates_in_every_org() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let t = tenant(&c, "mu", &suffix).await;
    let other = tenant(&c, "nu", &suffix).await;
    let a = app(c.clone());
    let owner = Caller {
        app: &a,
        token: &t.owner,
    };
    let foreign = Caller {
        app: &a,
        token: &other.owner,
    };
    // A UUID-shaped IdP subject is the natural key; the row id is minted.
    let subject = Uuid::new_v4().to_string();
    let path = format!("/api/v1/orgs/{}/members/{subject}", t.org);
    let elsewhere = format!("/api/v1/orgs/{}/members/{subject}", other.org);
    let document = json!({"email": "subject@example.test", "role": "member"});

    // No body user_id is needed: the segment is the subject.
    let created = owner.put(&path, Guard::default(), document.clone()).await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    assert_eq!(created.body["user_id"].as_str(), Some(subject.as_str()));
    let id = created.body["id"].as_str().unwrap().to_owned();
    assert_ne!(id, subject, "the row id is minted, not the subject");
    assert_eq!(
        created.location.as_deref(),
        Some(format!("/api/v1/orgs/{}/members/{id}", t.org).as_str())
    );
    let rows = audit_rows(&c, Uuid::parse_str(&id).unwrap()).await;
    let replay = owner
        .put(
            &path,
            Guard::raw(created.etag.as_deref().unwrap()),
            document.clone(),
        )
        .await;
    assert_eq!(replay.status, StatusCode::OK, "{}", replay.body);
    assert_eq!(replay.body, created.body);
    assert_eq!(audit_rows(&c, Uuid::parse_str(&id).unwrap()).await, rows);

    // The same subject belongs to another org: ids are global and subjects are not.
    let theirs = foreign
        .put(&elsewhere, Guard::default(), document.clone())
        .await;
    assert_eq!(theirs.status, StatusCode::CREATED, "{}", theirs.body);
    assert_eq!(theirs.body["user_id"].as_str(), Some(subject.as_str()));
    assert_ne!(
        theirs.body["id"].as_str(),
        Some(id.as_str()),
        "each org gets its own row"
    );

    // A body user_id may restate the subject but may not move it.
    let mismatched = owner
        .put(
            &format!("/api/v1/orgs/{}/members/{}", t.org, Uuid::new_v4()),
            Guard::default(),
            json!({"user_id": subject, "email": "subject@example.test", "role": "member"}),
        )
        .await;
    assert_eq!(
        mismatched.status,
        StatusCode::BAD_REQUEST,
        "{}",
        mismatched.body
    );
}

#[tokio::test]
async fn service_account_iac_contract() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let t = tenant(&c, "s", &suffix).await;
    let other = tenant(&c, "u", &suffix).await;
    let a = app(c.clone());
    let owner = Caller {
        app: &a,
        token: &t.owner,
    };
    let viewer = Caller {
        app: &a,
        token: &t.viewer,
    };
    let foreign = Caller {
        app: &a,
        token: &other.owner,
    };
    let account = Uuid::new_v4();
    let name = format!("bot-{suffix}");
    let renamed = format!("{name}-2");
    let path = format!("/api/v1/orgs/{}/service-accounts/{account}", t.org);
    let by_name = format!("/api/v1/orgs/{}/service-accounts/{name}", t.org);

    // Import: a PUT under a client-chosen id creates the account; its UUID and name both read it.
    let created = owner
        .put(
            &path,
            Guard::default(),
            json!({"name": name, "disabled": false}),
        )
        .await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.location.as_deref(), Some(path.as_str()));
    assert_version(&created, 1, &created.body["version"]);
    let by_id = owner.get(&path).await;
    assert_eq!(by_id.etag, created.etag);
    assert_eq!(by_id.body, created.body);
    assert_eq!(owner.get(&by_name).await.body, created.body);

    // An identical replay is 200 with the same version and no audit row.
    let rows = audit_rows(&c, account).await;
    let replay = owner
        .put(
            &path,
            Guard::at(1),
            json!({"name": name, "disabled": false}),
        )
        .await;
    assert_eq!(replay.status, StatusCode::OK);
    assert_version(&replay, 1, &replay.body["version"]);
    assert_eq!(replay.body, created.body);
    assert_eq!(audit_rows(&c, account).await, rows);

    // A name may not be UUID-shaped: ids and natural keys are separate namespaces.
    let uuid_name = Uuid::new_v4().to_string();
    let refused = owner
        .post(
            &format!("/api/v1/orgs/{}/service-accounts", t.org),
            Guard::default(),
            json!({"name": uuid_name}),
        )
        .await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{}", refused.body);
    let refused_rename = owner
        .put(
            &path,
            Guard::at(1),
            json!({"name": uuid_name, "disabled": false}),
        )
        .await;
    assert_eq!(
        refused_rename.status,
        StatusCode::BAD_REQUEST,
        "{}",
        refused_rename.body
    );
    assert_eq!(audit_rows(&c, account).await, rows);

    // Renaming through the UUID the account was reached by is an update.
    let rename = owner
        .put(
            &path,
            Guard::at(1),
            json!({"name": renamed, "disabled": false}),
        )
        .await;
    assert_eq!(rename.status, StatusCode::OK);
    assert_version(&rename, 2, &rename.body["version"]);
    assert_eq!(rename.body["name"], renamed.as_str());

    // Disable with PATCH: a missing or stale precondition changes nothing.
    let before = owner.get(&path).await;
    assert_precondition_required(
        &owner
            .patch(&path, Guard::default(), json!({"disabled": true}))
            .await,
    );
    owner.assert_unchanged(&path, &before).await;
    assert_stale(
        &owner
            .patch(&path, Guard::at(1), json!({"disabled": true}))
            .await,
    );
    assert_stale(
        &owner
            .put(
                &path,
                Guard::at(1),
                json!({"name": renamed, "disabled": true}),
            )
            .await,
    );
    assert_precondition_required(
        &owner
            .put(
                &path,
                Guard::default(),
                json!({"name": renamed, "disabled": true}),
            )
            .await,
    );
    owner.assert_unchanged(&path, &before).await;
    let disabled = owner
        .patch(&path, Guard::at(2), json!({"disabled": true}))
        .await;
    assert_eq!(disabled.status, StatusCode::OK);
    assert_version(&disabled, 3, &disabled.body["version"]);
    assert_eq!(disabled.body["disabled"], true);

    // Claiming needs the marker; the owner's marker gates every later write.
    let claimed = owner
        .put(
            &path,
            Guard::at(3).marked("opentofu"),
            json!({"name": renamed, "disabled": true, "managed_by": "opentofu"}),
        )
        .await;
    assert_version(&claimed, 4, &claimed.body["version"]);
    assert_eq!(claimed.body["managed_by"], "opentofu");
    let owned = owner.get(&path).await;
    assert_managed_by(
        &owner
            .patch(&path, Guard::at(4), json!({"disabled": false}))
            .await,
    );
    assert_managed_by(
        &owner
            .patch(&path, Guard::at(4).marked("ui"), json!({"disabled": false}))
            .await,
    );
    assert_managed_by(
        &owner
            .put(
                &path,
                Guard::at(4),
                json!({"name": renamed, "disabled": true}),
            )
            .await,
    );
    owner.assert_unchanged(&path, &owned).await;
    let owned_patch = owner
        .patch(
            &path,
            Guard::at(4).marked("opentofu"),
            json!({"disabled": false}),
        )
        .await;
    assert_version(&owned_patch, 5, &owned_patch.body["version"]);

    // Releasing needs the current owner's marker.
    assert_managed_by(
        &owner
            .put(
                &path,
                Guard::at(5).marked("ui"),
                json!({"name": renamed, "disabled": false, "managed_by": null}),
            )
            .await,
    );
    let released = owner
        .put(
            &path,
            Guard::at(5).marked("opentofu"),
            json!({"name": renamed, "disabled": false, "managed_by": null}),
        )
        .await;
    assert_version(&released, 6, &released.body["version"]);
    assert!(released.body["managed_by"].is_null());

    // A viewer is refused by role before any precondition; another org's owner and unknown
    // accounts are 404.
    assert_forbidden(
        &viewer
            .patch(&path, Guard::default(), json!({"disabled": true}))
            .await,
    );
    assert_forbidden(
        &viewer
            .put(
                &path,
                Guard::default(),
                json!({"name": renamed, "disabled": true}),
            )
            .await,
    );
    assert_not_found(
        &foreign
            .patch(&path, Guard::default(), json!({"disabled": true}))
            .await,
    );
    let ghost = format!("/api/v1/orgs/{}/service-accounts/{}", t.org, Uuid::new_v4());
    assert_not_found(
        &owner
            .patch(&ghost, Guard::default(), json!({"disabled": true}))
            .await,
    );
}

#[tokio::test]
async fn api_token_iac_contract() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let t = tenant(&c, "k", &suffix).await;
    let other = tenant(&c, "x", &suffix).await;
    let a = app(c.clone());
    let owner = Caller {
        app: &a,
        token: &t.owner,
    };
    let viewer = Caller {
        app: &a,
        token: &t.viewer,
    };
    let foreign = Caller {
        app: &a,
        token: &other.owner,
    };
    let account = c
        .create_service_account(t.org, &format!("svc-{suffix}"), &Actor::Platform)
        .await
        .unwrap();
    let token = Uuid::new_v4();
    let list = format!("/api/v1/orgs/{}/api-tokens", t.org);
    let path = format!("{list}/{token}");
    let document = json!({
        "actor": {"type": "service_account", "id": account.id.to_string()},
        "scopes": ["projects:read"],
        "min_role": "viewer",
        "project": null,
        "expires_at": null
    });

    // Issue under a client-chosen id: 201 with the plaintext, which no later read returns.
    let created = owner.put(&path, Guard::default(), document.clone()).await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.location.as_deref(), Some(path.as_str()));
    assert_version(&created, 1, &created.body["version"]);
    let plaintext = created.body["plaintext"]
        .as_str()
        .expect("the create response carries the plaintext")
        .to_owned();
    let stored = without(&created.body, "plaintext");
    let by_id = owner.get(&path).await;
    assert_eq!(by_id.etag, created.etag);
    assert_eq!(by_id.body, stored);
    assert!(!by_id.body.to_string().contains(&plaintext));
    let listing = owner.get(&list).await;
    let listed = listing
        .body
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"].as_str() == Some(token.to_string().as_str()))
        .expect("the token is listed");
    assert_eq!(listed, &stored);
    assert!(!listing.body.to_string().contains(&plaintext));

    // The POST issuance path returns its plaintext once too, and its later reads omit it.
    let issued = owner.post(&list, Guard::default(), document.clone()).await;
    assert_eq!(issued.status, StatusCode::CREATED);
    let issued_id = issued.body["id"].as_str().unwrap().to_owned();
    let issued_path = format!("{list}/{issued_id}");
    assert_eq!(issued.location.as_deref(), Some(issued_path.as_str()));
    let issued_plaintext = issued.body["plaintext"]
        .as_str()
        .expect("the issue response carries the plaintext")
        .to_owned();
    let issued_stored = without(&issued.body, "plaintext");
    let issued_read = owner.get(&issued_path).await;
    assert_eq!(issued_read.body, issued_stored);
    assert!(!issued_read.body.to_string().contains(&issued_plaintext));
    assert!(
        !owner
            .get(&list)
            .await
            .body
            .to_string()
            .contains(&issued_plaintext)
    );

    // Authenticating with the issued token records its last use. That write changes no
    // representation, so the ETag still names the body the read returned before it.
    let bearer = Caller {
        app: &a,
        token: issued_plaintext.as_str(),
    };
    let used = bearer.get(&format!("/api/v1/orgs/{}", t.org)).await;
    assert_eq!(used.status, StatusCode::OK);
    let after_use = owner.get(&issued_path).await;
    assert_eq!(after_use.etag, issued_read.etag);
    assert_eq!(after_use.body, issued_read.body);

    // A precise expiry is stored at microsecond precision. The create response and a read
    // must still name one body under one ETag.
    let precise = Uuid::new_v4();
    let precise_path = format!("{list}/{precise}");
    let precise_document = json!({
        "actor": {"type": "service_account", "id": account.id.to_string()},
        "scopes": ["projects:read"],
        "min_role": "viewer",
        "project": null,
        "expires_at": "2099-01-01T00:00:00.123456789Z"
    });
    let made = owner
        .put(&precise_path, Guard::default(), precise_document.clone())
        .await;
    assert_eq!(made.status, StatusCode::CREATED, "{}", made.body);
    let read = owner.get(&precise_path).await;
    assert_eq!(read.etag, made.etag);
    assert_eq!(read.body, without(&made.body, "plaintext"));

    // The same document, with digits below a microsecond, is a 200 no-op: the request and the
    // stored expiry name one instant, so the replay compares equal and writes no audit row.
    let precise_rows = audit_rows(&c, precise).await;
    let precise_replay = owner
        .put(&precise_path, Guard::at(1), precise_document.clone())
        .await;
    assert_eq!(
        precise_replay.status,
        StatusCode::OK,
        "{}",
        precise_replay.body
    );
    assert_version(&precise_replay, 1, &precise_replay.body["version"]);
    assert_eq!(precise_replay.body, read.body);
    assert_eq!(audit_rows(&c, precise).await, precise_rows);

    // The same precise document can claim managed_by, as the microsecond document can.
    let mut precise_claim = precise_document.clone();
    precise_claim["managed_by"] = json!("opentofu");
    let precise_claimed = owner
        .put(
            &precise_path,
            Guard::at(1).marked("opentofu"),
            precise_claim,
        )
        .await;
    assert_eq!(
        precise_claimed.status,
        StatusCode::OK,
        "{}",
        precise_claimed.body
    );
    assert_version(&precise_claimed, 2, &precise_claimed.body["version"]);
    assert_eq!(precise_claimed.body["managed_by"], "opentofu");

    // A replay of the same document is 200 with the same version, no plaintext, no audit row.
    let rows = audit_rows(&c, token).await;
    let replay = owner.put(&path, Guard::at(1), document.clone()).await;
    assert_eq!(replay.status, StatusCode::OK);
    assert_version(&replay, 1, &replay.body["version"]);
    assert_eq!(replay.body, stored);
    assert_eq!(audit_rows(&c, token).await, rows);
    let bare = owner.put(&path, Guard::default(), document.clone()).await;
    assert_precondition_required(&bare);

    // Claiming needs the marker; from then on every write presents the owner's marker.
    let mut claim = document.clone();
    claim["managed_by"] = json!("opentofu");
    let claimed = owner
        .put(&path, Guard::at(1).marked("opentofu"), claim)
        .await;
    assert_eq!(claimed.status, StatusCode::OK);
    assert_version(&claimed, 2, &claimed.body["version"]);
    assert_eq!(claimed.body["managed_by"], "opentofu");
    assert!(claimed.body.get("plaintext").is_none());
    let owned = owner.get(&path).await;
    assert_stale(&owner.delete(&path, Guard::at(1).marked("opentofu")).await);
    assert_precondition_required(
        &owner
            .delete(&path, Guard::default().marked("opentofu"))
            .await,
    );
    assert_managed_by(&owner.delete(&path, Guard::at(2)).await);
    assert_managed_by(&owner.delete(&path, Guard::at(2).marked("ui")).await);
    assert_managed_by(&owner.put(&path, Guard::at(2), document.clone()).await);
    owner.assert_unchanged(&path, &owned).await;

    // Releasing needs the current owner's marker.
    let mut release = document.clone();
    release["managed_by"] = Value::Null;
    let released = owner
        .put(&path, Guard::at(2).marked("opentofu"), release)
        .await;
    assert_version(&released, 3, &released.body["version"]);
    assert!(released.body["managed_by"].is_null());
    let released_at = owner.get(&path).await;

    // A viewer is refused by role before any precondition; another org's owner and unknown
    // tokens are 404.
    assert_forbidden(&viewer.delete(&path, Guard::default()).await);
    assert_not_found(&foreign.delete(&path, Guard::default()).await);
    let ghost = format!("{list}/{}", Uuid::new_v4());
    assert_not_found(&owner.delete(&ghost, Guard::default()).await);

    // Revocation needs the current version: a missing precondition is 428, a stale one 412.
    assert_precondition_required(&owner.delete(&path, Guard::default()).await);
    owner.assert_unchanged(&path, &released_at).await;
    let revoked = owner.delete(&path, Guard::at(3)).await;
    assert_eq!(revoked.status, StatusCode::NO_CONTENT);
    let after = owner.get(&path).await;
    assert_version(&after, 4, &after.body["version"]);
    assert!(!after.body["revoked_at"].is_null());
    // Revoking a revoked token is a no-op: 204 with no version bump.
    let again = owner.delete(&path, Guard::at(4)).await;
    assert_eq!(again.status, StatusCode::NO_CONTENT);
    // A client-chosen token id is a global primary key. The lookup is scoped to
    // the caller's org, so the insert must map the collision to the documented
    // conflict rather than leak a 500.
    let foreign_list = format!("/api/v1/orgs/{}/api-tokens", other.org);
    let foreign_account = c
        .create_service_account(other.org, &format!("svc-x-{suffix}"), &Actor::Platform)
        .await
        .unwrap();
    let mut foreign_document = document.clone();
    foreign_document["actor"]["id"] = json!(foreign_account.id.to_string());
    let collision = foreign
        .put(
            &format!("{foreign_list}/{token}"),
            Guard::default(),
            foreign_document,
        )
        .await;
    assert_eq!(
        collision.status,
        StatusCode::CONFLICT,
        "body: {}",
        collision.body
    );
    assert_eq!(
        collision.body["detail"],
        "a resource with that key already exists"
    );
    owner.assert_unchanged(&path, &after).await;
}

#[tokio::test]
async fn signing_key_iac_contract() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let t = tenant(&c, "g", &suffix).await;
    let other = tenant(&c, "h", &suffix).await;
    let a = app(c.clone());
    let owner = Caller {
        app: &a,
        token: &t.owner,
    };
    let viewer = Caller {
        app: &a,
        token: &t.viewer,
    };
    let foreign = Caller {
        app: &a,
        token: &other.owner,
    };
    let (project, first_kid) = create_project(&a, &t, &suffix).await;
    let base = format!("/api/v1/projects/{project}/signing-keys");
    let first = format!("{base}/{first_kid}");
    let rotate = format!("{base}:rotate");

    // A key reads with its version as the ETag; the listing carries no ETag.
    let initial = owner.get(&first).await;
    assert_eq!(initial.status, StatusCode::OK);
    assert_version(&initial, 1, &initial.body["version"]);
    assert_eq!(initial.body["kid"], first_kid.as_str());
    let listing = owner.get(&base).await;
    assert!(listing.etag.is_none());
    assert_eq!(listing.body.as_array().map(Vec::len), Some(1));

    // Rotation creates a key, so it needs no precondition; claiming the new key needs the marker.
    let unmarked = owner
        .post(&rotate, Guard::default(), json!({"managed_by": "opentofu"}))
        .await;
    assert_managed_by(&unmarked);
    assert_eq!(
        owner.get(&base).await.body.as_array().map(Vec::len),
        Some(1)
    );
    let rotated = owner
        .post(
            &rotate,
            Guard::default().marked("opentofu"),
            json!({"managed_by": "opentofu"}),
        )
        .await;
    assert_eq!(rotated.status, StatusCode::CREATED);
    let second_kid = rotated.body["kid"].as_str().unwrap().to_owned();
    let second = format!("{base}/{second_kid}");
    assert_eq!(rotated.location.as_deref(), Some(second.as_str()));
    assert_version(&rotated, 1, &rotated.body["version"]);
    assert_eq!(rotated.body["managed_by"], "opentofu");

    // Rotation retires the old key with exactly one version bump.
    let retired = owner.get(&first).await;
    assert_eq!(retired.body["active"], false);
    assert_version(&retired, 2, &retired.body["version"]);

    // The claimed key: unmarked and wrong-owner writes are refused; the owner's marker works.
    let claimed = owner.get(&second).await;
    assert_version(&claimed, 1, &claimed.body["version"]);
    assert_managed_by(
        &owner
            .patch(&second, Guard::at(1), json!({"managed_by": null}))
            .await,
    );
    assert_managed_by(
        &owner
            .patch(
                &second,
                Guard::at(1).marked("ui"),
                json!({"managed_by": null}),
            )
            .await,
    );
    assert_precondition_required(
        &owner
            .patch(
                &second,
                Guard::default().marked("opentofu"),
                json!({"managed_by": null}),
            )
            .await,
    );
    owner.assert_unchanged(&second, &claimed).await;

    // Release, then claim again: a stale claim is 412, a missing one 428, the current one works.
    let released = owner
        .patch(
            &second,
            Guard::at(1).marked("opentofu"),
            json!({"managed_by": null}),
        )
        .await;
    assert_version(&released, 2, &released.body["version"]);
    assert!(released.body["managed_by"].is_null());
    let unowned = owner.get(&second).await;
    assert_stale(
        &owner
            .patch(
                &second,
                Guard::at(1).marked("opentofu"),
                json!({"managed_by": "opentofu"}),
            )
            .await,
    );
    assert_precondition_required(
        &owner
            .patch(
                &second,
                Guard::default().marked("opentofu"),
                json!({"managed_by": "opentofu"}),
            )
            .await,
    );
    owner.assert_unchanged(&second, &unowned).await;
    let reclaimed = owner
        .patch(
            &second,
            Guard::at(2).marked("opentofu"),
            json!({"managed_by": "opentofu"}),
        )
        .await;
    assert_version(&reclaimed, 3, &reclaimed.body["version"]);
    assert_eq!(reclaimed.body["managed_by"], "opentofu");

    // The retired key: stale is 412, missing is 428, and the current version removes it.
    let revoke = format!("{first}/revoke");
    assert_stale(&owner.post(&revoke, Guard::at(1), Value::Null).await);
    assert_precondition_required(&owner.post(&revoke, Guard::default(), Value::Null).await);
    owner.assert_unchanged(&first, &retired).await;
    let revoked = owner.post(&revoke, Guard::at(2), Value::Null).await;
    assert_eq!(revoked.status, StatusCode::NO_CONTENT);
    assert_not_found(&owner.get(&first).await);
    assert_eq!(
        owner.get(&base).await.body.as_array().map(Vec::len),
        Some(1)
    );
    // A revoked kid is never reused: its tombstone keeps the version sequence, so a
    // PUT naming it is a conflict and no stale tag can match a replacement.
    assert_conflict(&owner.put(&first, Guard::default(), json!({})).await);

    // A viewer is refused by role before any precondition; another org's owner and unknown keys
    // are 404.
    assert_forbidden(
        &viewer
            .patch(&second, Guard::default(), json!({"managed_by": null}))
            .await,
    );
    assert_forbidden(&viewer.post(&rotate, Guard::default(), Value::Null).await);
    assert_not_found(
        &foreign
            .patch(&second, Guard::default(), json!({"managed_by": null}))
            .await,
    );
    assert_not_found(
        &owner
            .patch(
                &format!("{base}/missing"),
                Guard::default(),
                json!({"managed_by": null}),
            )
            .await,
    );

    // PUT creates a key by kid as the active key and retires the one it replaces. Claiming
    // the new key needs the owner's marker; creating needs no precondition.
    let put_kid = format!("put-{suffix}");
    let put = format!("{base}/{put_kid}");
    let before_put = audit_rows(&c, project).await;
    assert_managed_by(
        &owner
            .put(&put, Guard::default(), json!({"managed_by": "opentofu"}))
            .await,
    );
    assert_eq!(
        owner.get(&base).await.body.as_array().map(Vec::len),
        Some(1)
    );
    assert_eq!(audit_rows(&c, project).await, before_put);
    let created = owner
        .put(
            &put,
            Guard::default().marked("opentofu"),
            json!({"managed_by": "opentofu"}),
        )
        .await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.location.as_deref(), Some(put.as_str()));
    assert_version(&created, 1, &created.body["version"]);
    assert_eq!(created.body["active"], true);
    assert_eq!(created.body["managed_by"], "opentofu");
    assert_eq!(audit_rows(&c, project).await, before_put + 1);

    // The key it replaces is retired with one version bump. An identical replay is a no-op:
    // 200, the same version, and no audit row.
    let superseded = owner.get(&second).await;
    assert_eq!(superseded.body["active"], false);
    assert_version(&superseded, 4, &superseded.body["version"]);
    let replay = owner
        .put(
            &put,
            Guard::at(1).marked("opentofu"),
            json!({"managed_by": "opentofu"}),
        )
        .await;
    assert_eq!(replay.status, StatusCode::OK);
    assert_version(&replay, 1, &replay.body["version"]);
    assert_eq!(audit_rows(&c, project).await, before_put + 1);
    owner.assert_unchanged(&put, &created).await;

    // An existing key needs If-Match: missing is 428, stale is 412, and neither changes it.
    assert_precondition_required(
        &owner
            .put(
                &put,
                Guard::default().marked("opentofu"),
                json!({"managed_by": "opentofu"}),
            )
            .await,
    );
    assert_stale(
        &owner
            .put(
                &put,
                Guard::at(7).marked("opentofu"),
                json!({"managed_by": "opentofu"}),
            )
            .await,
    );
    owner.assert_unchanged(&put, &created).await;

    // A retired key is never reactivated, so a PUT naming it is a conflict.
    assert_conflict(
        &owner
            .put(
                &second,
                Guard::at(4).marked("opentofu"),
                json!({"managed_by": "opentofu"}),
            )
            .await,
    );
    owner.assert_unchanged(&second, &superseded).await;
}

#[tokio::test]
async fn edge_credential_iac_contract() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let t = tenant(&c, "e", &suffix).await;
    let other = tenant(&c, "f", &suffix).await;
    let a = app(c.clone());
    let owner = Caller {
        app: &a,
        token: &t.owner,
    };
    let viewer = Caller {
        app: &a,
        token: &t.viewer,
    };
    let foreign = Caller {
        app: &a,
        token: &other.owner,
    };
    let (project, _) = create_project(&a, &t, &suffix).await;
    let base = format!("/api/v1/projects/{project}/edge-credentials");

    // POST returns the secret once; the credential reads and lists without it.
    let posted = owner
        .post(&base, Guard::default(), json!({"name": "poster"}))
        .await;
    assert_eq!(posted.status, StatusCode::CREATED);
    let posted_id = posted.body["id"].as_str().unwrap().to_owned();
    let posted_path = format!("{base}/{posted_id}");
    assert_eq!(posted.location.as_deref(), Some(posted_path.as_str()));
    let posted_secret = posted.body["secret"].as_str().unwrap().to_owned();
    assert_eq!(
        owner.get(&posted_path).await.body,
        without(&posted.body, "secret")
    );
    assert!(
        !owner
            .get(&base)
            .await
            .body
            .to_string()
            .contains(&posted_secret)
    );

    // Import: a PUT under a client-chosen id creates the credential and returns its secret once.
    let id = Uuid::new_v4();
    let path = format!("{base}/{id}");
    let created = owner
        .put(&path, Guard::default(), json!({"name": "edge"}))
        .await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.location.as_deref(), Some(path.as_str()));
    assert_version(&created, 1, &created.body["version"]);
    let secret = created.body["secret"]
        .as_str()
        .expect("the create response carries the secret")
        .to_owned();
    let stored = without(&created.body, "secret");
    let by_id = owner.get(&path).await;
    assert_eq!(by_id.etag, created.etag);
    assert_eq!(by_id.body, stored);
    let listing = owner.get(&base).await;
    assert!(
        listing
            .body
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row == &stored)
    );
    assert!(!listing.body.to_string().contains(&secret));

    // An identical replay is 200 with no secret, the same version and no audit row.
    let rows = audit_rows(&c, id).await;
    let replay = owner
        .put(&path, Guard::at(1), json!({"name": "edge"}))
        .await;
    assert_eq!(replay.status, StatusCode::OK);
    assert_version(&replay, 1, &replay.body["version"]);
    assert_eq!(replay.body, stored);
    assert_eq!(audit_rows(&c, id).await, rows);
    assert_precondition_required(
        &owner
            .put(&path, Guard::default(), json!({"name": "edge"}))
            .await,
    );

    // Rename: a missing precondition changes nothing, a stale one is 412, the current one bumps.
    let before = owner.get(&path).await;
    assert_precondition_required(
        &owner
            .put(&path, Guard::default(), json!({"name": "edge-2"}))
            .await,
    );
    owner.assert_unchanged(&path, &before).await;
    let renamed = owner
        .put(&path, Guard::at(1), json!({"name": "edge-2"}))
        .await;
    assert_version(&renamed, 2, &renamed.body["version"]);
    assert!(renamed.body.get("secret").is_none());
    let renamed_at = owner.get(&path).await;
    assert_stale(
        &owner
            .put(&path, Guard::at(1), json!({"name": "edge-3"}))
            .await,
    );
    owner.assert_unchanged(&path, &renamed_at).await;

    // Claim, then the owner's marker gates every write, revocation included.
    let claimed = owner
        .put(
            &path,
            Guard::at(2).marked("opentofu"),
            json!({"name": "edge-2", "managed_by": "opentofu"}),
        )
        .await;
    assert_version(&claimed, 3, &claimed.body["version"]);
    assert_eq!(claimed.body["managed_by"], "opentofu");
    assert!(claimed.body.get("secret").is_none());
    let owned = owner.get(&path).await;
    assert_managed_by(
        &owner
            .put(&path, Guard::at(3), json!({"name": "edge-4"}))
            .await,
    );
    assert_managed_by(
        &owner
            .put(&path, Guard::at(3).marked("ui"), json!({"name": "edge-4"}))
            .await,
    );
    assert_managed_by(&owner.delete(&path, Guard::at(3)).await);
    owner.assert_unchanged(&path, &owned).await;
    let owned_put = owner
        .put(
            &path,
            Guard::at(3).marked("opentofu"),
            json!({"name": "edge-4"}),
        )
        .await;
    assert_version(&owned_put, 4, &owned_put.body["version"]);
    assert_eq!(owned_put.body["managed_by"], "opentofu");

    // Releasing needs the current owner's marker.
    assert_managed_by(
        &owner
            .put(
                &path,
                Guard::at(4).marked("ui"),
                json!({"name": "edge-4", "managed_by": null}),
            )
            .await,
    );
    let released = owner
        .put(
            &path,
            Guard::at(4).marked("opentofu"),
            json!({"name": "edge-4", "managed_by": null}),
        )
        .await;
    assert_version(&released, 5, &released.body["version"]);
    assert!(released.body["managed_by"].is_null());
    let released_at = owner.get(&path).await;

    // A viewer is refused by role before any precondition; another org's owner and unknown
    // credentials are 404.
    assert_forbidden(
        &viewer
            .put(&path, Guard::default(), json!({"name": "viewer"}))
            .await,
    );
    assert_forbidden(&viewer.delete(&path, Guard::default()).await);
    assert_not_found(&foreign.delete(&path, Guard::default()).await);
    let ghost = format!("{base}/{}", Uuid::new_v4());
    assert_not_found(&owner.delete(&ghost, Guard::default()).await);

    // Revocation needs the current version: a stale one is 412, a missing one 428.
    assert_stale(&owner.delete(&path, Guard::at(4)).await);
    assert_precondition_required(&owner.delete(&path, Guard::default()).await);
    owner.assert_unchanged(&path, &released_at).await;
    let revoked = owner.delete(&path, Guard::at(5)).await;
    assert_eq!(revoked.status, StatusCode::NO_CONTENT);
    let after = owner.get(&path).await;
    assert_version(&after, 6, &after.body["version"]);
    assert!(!after.body["revoked_at"].is_null());
    assert!(after.body.get("secret").is_none());
}

#[tokio::test]
async fn definition_iac_contract() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let t = tenant(&c, "d", &suffix).await;
    let other = tenant(&c, "i", &suffix).await;
    let a = app(c.clone());
    let owner = Caller {
        app: &a,
        token: &t.owner,
    };
    let viewer = Caller {
        app: &a,
        token: &t.viewer,
    };
    let foreign = Caller {
        app: &a,
        token: &other.owner,
    };
    let (project, _) = create_project(&a, &t, &suffix).await;
    let base = format!("/api/v1/projects/{project}/definitions/virtual-events");
    let checkout = format!("{base}/checkout");
    let body = |event: &str| json!({"definition": virtual_event(event), "rows": {}});

    // Create by name: 201 with a Location under the definition's UUID; name and UUID both read it.
    let created = owner
        .put(&checkout, Guard::default(), body("checkout"))
        .await;
    assert_eq!(created.status, StatusCode::CREATED);
    let id = created.body["id"].as_str().unwrap().to_owned();
    let definition = Uuid::parse_str(&id).unwrap();
    let by_id = format!("{base}/{id}");
    assert_eq!(created.location.as_deref(), Some(by_id.as_str()));
    assert_version(&created, 1, &created.body["version"]);
    let by_name = owner.get(&checkout).await;
    assert_eq!(by_name.etag, created.etag);
    assert_eq!(by_name.body, created.body);
    assert_eq!(owner.get(&by_id).await.body, created.body);

    // An identical replay is 200 with the same version and no audit row; it still needs If-Match.
    let rows = audit_rows(&c, definition).await;
    let replay = owner
        .put(
            &checkout,
            Guard::raw(created.etag.as_deref().unwrap()),
            body("checkout"),
        )
        .await;
    assert_eq!(replay.status, StatusCode::OK);
    assert_version(&replay, 1, &replay.body["version"]);
    assert_eq!(replay.body, created.body);
    assert_eq!(audit_rows(&c, definition).await, rows);

    // The create's Location is the UUID URL; it resolves for writes too, so a replay there
    // is the same 200 no-op.
    let at_id = owner.put(&by_id, Guard::at(1), body("checkout")).await;
    assert_eq!(at_id.status, StatusCode::OK, "{}", at_id.body);
    assert_version(&at_id, 1, &at_id.body["version"]);
    assert_eq!(at_id.body, created.body);
    assert_eq!(audit_rows(&c, definition).await, rows);
    assert_precondition_required(&owner.put(&by_id, Guard::default(), body("checkout")).await);
    assert_precondition_required(
        &owner
            .put(&checkout, Guard::default(), body("checkout"))
            .await,
    );

    // Changing the document: a missing precondition is 428, a stale one 412, the current bumps.
    let before = owner.get(&checkout).await;
    assert_precondition_required(
        &owner
            .put(&checkout, Guard::default(), body("checkout-2"))
            .await,
    );
    owner.assert_unchanged(&checkout, &before).await;
    let updated = owner
        .put(
            &by_id,
            Guard::raw(before.etag.as_deref().unwrap()),
            body("checkout-2"),
        )
        .await;
    assert_eq!(updated.status, StatusCode::OK);
    assert_version(&updated, 2, &updated.body["version"]);
    assert_eq!(updated.body["id"].as_str(), Some(id.as_str()));
    let current = owner.get(&checkout).await;
    assert_eq!(owner.get(&by_id).await.body, updated.body);
    assert_stale(&owner.put(&checkout, Guard::at(1), body("checkout-3")).await);
    owner.assert_unchanged(&checkout, &current).await;

    // Deleting at the URL the create returned (the UUID) needs the current version; the
    // current one tombstones the definition.
    assert_stale(&owner.delete(&by_id, Guard::at(1)).await);
    assert_precondition_required(&owner.delete(&by_id, Guard::default()).await);
    owner.assert_unchanged(&by_id, &current).await;
    let removed = owner.delete(&by_id, Guard::at(2)).await;
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
    assert_not_found(&owner.get(&checkout).await);
    assert_not_found(&owner.get(&by_id).await);

    // A claim on create needs the marker, and a refused claim creates nothing.
    let managed = format!("{base}/managed");
    let mut claim = body("managed");
    claim["managed_by"] = json!("opentofu");
    assert_managed_by(&owner.put(&managed, Guard::default(), claim.clone()).await);
    assert_not_found(&owner.get(&managed).await);
    let claimed = owner
        .put(&managed, Guard::default().marked("opentofu"), claim)
        .await;
    assert_eq!(claimed.status, StatusCode::CREATED);
    assert_version(&claimed, 1, &claimed.body["version"]);
    assert_eq!(claimed.body["managed_by"], "opentofu");
    let owned = owner.get(&managed).await;

    // Unmarked, mismatched and unmarked-delete calls are refused; the owner's marker updates it,
    // and an absent managed_by keeps the owner.
    assert_managed_by(&owner.put(&managed, Guard::at(1), body("managed")).await);
    assert_managed_by(
        &owner
            .put(&managed, Guard::at(1).marked("ui"), body("managed-2"))
            .await,
    );
    assert_managed_by(&owner.delete(&managed, Guard::at(1)).await);
    owner.assert_unchanged(&managed, &owned).await;
    let managed_id = format!("{base}/{}", owned.body["id"].as_str().unwrap());
    let owned_put = owner
        .put(
            &managed_id,
            Guard::at(1).marked("opentofu"),
            body("managed-2"),
        )
        .await;
    assert_version(&owned_put, 2, &owned_put.body["version"]);
    assert_eq!(owned_put.body["managed_by"], "opentofu");
    let owned_at = owner.get(&managed).await;
    assert_stale(
        &owner
            .delete(&managed, Guard::at(1).marked("opentofu"))
            .await,
    );
    assert_precondition_required(
        &owner
            .delete(&managed, Guard::default().marked("opentofu"))
            .await,
    );
    owner.assert_unchanged(&managed, &owned_at).await;

    // Releasing needs the current owner's marker.
    let mut release = body("managed-2");
    release["managed_by"] = Value::Null;
    let released = owner
        .put(&managed_id, Guard::at(2).marked("opentofu"), release)
        .await;
    assert_version(&released, 3, &released.body["version"]);
    assert!(released.body["managed_by"].is_null());
    let released_at = owner.get(&managed).await;

    // A viewer is refused by role (definition writes need member); another org's owner and
    // unknown names are 404.
    assert_forbidden(&viewer.put(&managed, Guard::default(), body("viewer")).await);
    assert_forbidden(&viewer.delete(&managed, Guard::default()).await);
    assert_not_found(
        &foreign
            .put(&managed, Guard::default(), body("foreign"))
            .await,
    );
    assert_not_found(&foreign.delete(&managed, Guard::default()).await);
    assert_not_found(
        &owner
            .delete(&format!("{base}/missing"), Guard::default())
            .await,
    );

    // Deleting needs the current version; a stale one is 412, a missing one 428.
    assert_stale(&owner.delete(&managed, Guard::at(2)).await);
    assert_precondition_required(&owner.delete(&managed, Guard::default()).await);
    owner.assert_unchanged(&managed, &released_at).await;
    let removed = owner.delete(&managed_id, Guard::at(3)).await;
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
}

/// A create never replaces a live row. Each create route is a plain INSERT on a UNIQUE
/// natural key, so a POST under a taken key is a 409 that writes nothing, with or
/// without the owner's marker. PUT is the only replace path: a managed member,
/// project, service account and org each keep their owner and version through every
/// create the API accepts.
#[tokio::test]
async fn creates_never_replace_a_managed_row() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let t = tenant(&c, "r", &suffix).await;
    let a = app(c.clone());
    let owner = Caller {
        app: &a,
        token: &t.owner,
    };

    // Member: an owner-role POST under the owned subject collides on (org, user_id).
    let user = format!("user-{suffix}");
    let member = format!("/api/v1/orgs/{}/members/{user}", t.org);
    let claimed = owner
        .put(
            &member,
            Guard::default().marked("opentofu"),
            json!({
                "user_id": user,
                "email": "owned@example.test",
                "role": "member",
                "managed_by": "opentofu"
            }),
        )
        .await;
    assert_eq!(claimed.status, StatusCode::CREATED, "{}", claimed.body);
    let member_before = owner.get(&member).await;
    assert_eq!(member_before.body["managed_by"], "opentofu");
    let members = format!("/api/v1/orgs/{}/members", t.org);
    let intruder = json!({"user_id": user, "email": "intruder@example.test", "role": "owner"});
    assert_conflict(
        &owner
            .post(&members, Guard::default(), intruder.clone())
            .await,
    );
    assert_conflict(
        &owner
            .post(&members, Guard::default().marked("opentofu"), intruder)
            .await,
    );
    owner.assert_unchanged(&member, &member_before).await;

    // Project: the org-scoped POST under the owned slug collides on (org, slug).
    let project = Uuid::new_v4();
    let slug = format!("owned-{suffix}");
    let claimed = owner
        .put(
            &format!("/api/v1/orgs/{}/projects/{project}", t.org),
            Guard::default().marked("opentofu"),
            json!({
                "slug": slug,
                "name": "Owned",
                "ch_project_id": slug,
                "origins": ["https://owned.example.test"],
                "managed_by": "opentofu"
            }),
        )
        .await;
    assert_eq!(claimed.status, StatusCode::CREATED, "{}", claimed.body);
    let project_path = format!("/api/v1/projects/{project}");
    let project_before = owner.get(&project_path).await;
    assert_eq!(project_before.body["project"]["managed_by"], "opentofu");
    let projects = format!("/api/v1/orgs/{}/projects", t.org);
    let intruder = json!({
        "slug": slug,
        "name": "Intruder",
        "ch_project_id": format!("intruder-{suffix}"),
        "origins": ["https://intruder.example.test"]
    });
    assert_conflict(
        &owner
            .post(&projects, Guard::default(), intruder.clone())
            .await,
    );
    assert_conflict(
        &owner
            .post(&projects, Guard::default().marked("opentofu"), intruder)
            .await,
    );
    owner.assert_unchanged(&project_path, &project_before).await;

    // Service account: the POST under the owned name collides on (org, name).
    let account = Uuid::new_v4();
    let name = format!("bot-{suffix}");
    let account_path = format!("/api/v1/orgs/{}/service-accounts/{account}", t.org);
    let claimed = owner
        .put(
            &account_path,
            Guard::default().marked("opentofu"),
            json!({"name": name, "disabled": false, "managed_by": "opentofu"}),
        )
        .await;
    assert_eq!(claimed.status, StatusCode::CREATED, "{}", claimed.body);
    let account_before = owner.get(&account_path).await;
    let accounts = format!("/api/v1/orgs/{}/service-accounts", t.org);
    assert_conflict(
        &owner
            .post(&accounts, Guard::default(), json!({"name": name}))
            .await,
    );
    assert_conflict(
        &owner
            .post(
                &accounts,
                Guard::default().marked("opentofu"),
                json!({"name": name}),
            )
            .await,
    );
    owner.assert_unchanged(&account_path, &account_before).await;

    // Org: only the platform creates an org, so its POST under the owned slug collides.
    let bootstrap = c
        .create_org(&format!("boot-{suffix}"), "Bootstrap", &Actor::Platform)
        .await
        .unwrap();
    let platform_token = c
        .create_api_token(
            NewApiToken {
                org: bootstrap.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: None,
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap()
        .plaintext;
    let platform = Caller {
        app: &a,
        token: &platform_token,
    };
    let org = Uuid::new_v4();
    let org_path = format!("/api/v1/orgs/{org}");
    let org_slug = format!("owned-org-{suffix}");
    let claimed = platform
        .put(
            &org_path,
            Guard::default().marked("opentofu"),
            json!({"slug": org_slug, "name": "Owned", "managed_by": "opentofu"}),
        )
        .await;
    assert_eq!(claimed.status, StatusCode::CREATED, "{}", claimed.body);
    let org_before = platform.get(&org_path).await;
    let intruder = json!({"slug": org_slug, "name": "Intruder"});
    assert_conflict(
        &platform
            .post("/api/v1/orgs", Guard::default(), intruder.clone())
            .await,
    );
    assert_conflict(
        &platform
            .post(
                "/api/v1/orgs",
                Guard::default().marked("opentofu"),
                intruder,
            )
            .await,
    );
    platform.assert_unchanged(&org_path, &org_before).await;
}

#[tokio::test]
async fn org_rename_is_refused_through_its_slug_and_taken_through_its_uuid() {
    let Some(c) = harness().await else { return };
    let suffix = suffix();
    let t = tenant(&c, "rn", &suffix).await;
    let a = app(c.clone());
    let owner = Caller {
        app: &a,
        token: &t.owner,
    };
    let by_id = format!("/api/v1/orgs/{}", t.org);
    let slug = format!("rn-{suffix}");
    let by_slug = format!("/api/v1/orgs/{slug}");
    let moved_slug = format!("moved-{suffix}");
    let before = owner.get(&by_id).await;
    assert_eq!(before.status, StatusCode::OK);
    let name = before.body["name"].clone();

    // Through its slug the key may not move, even for the owner, and the refusal changes nothing.
    let refused = owner
        .put(
            &by_slug,
            Guard::raw(before.etag.as_deref().unwrap()),
            json!({"slug": moved_slug, "name": name.clone()}),
        )
        .await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{}", refused.body);
    owner.assert_unchanged(&by_id, &before).await;

    // A replay under the slug it names is a no-op: 200, the same version, no audit row.
    let rows = audit_rows(&c, t.org).await;
    let replay = owner
        .put(
            &by_slug,
            Guard::raw(before.etag.as_deref().unwrap()),
            json!({"slug": slug, "name": name.clone()}),
        )
        .await;
    assert_eq!(replay.status, StatusCode::OK);
    assert_version(&replay, 1, &replay.body["version"]);
    assert_eq!(audit_rows(&c, t.org).await, rows);

    // Through the UUID the org was reached by, the same body renames it; the old slug stops
    // resolving and the new one takes its place.
    let renamed = owner
        .put(
            &by_id,
            Guard::at(1),
            json!({"slug": moved_slug, "name": name.clone()}),
        )
        .await;
    assert_eq!(renamed.status, StatusCode::OK, "{}", renamed.body);
    assert_version(&renamed, 2, &renamed.body["version"]);
    assert_eq!(
        owner
            .get(&format!("/api/v1/orgs/{moved_slug}"))
            .await
            .status,
        StatusCode::OK
    );
    assert_not_found(&owner.get(&by_slug).await);
}
