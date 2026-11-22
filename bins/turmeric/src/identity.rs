//! Operator commands for members, API tokens and the audit log. Secrets go to
//! stdout because the token is printed exactly once and must bypass logs.

use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use clap::Subcommand;
use turmeric_control::{Actor, AuditFilter, Control, NewApiToken, Role, Scope, export_ocsf_jsonl};
use uuid::Uuid;

#[derive(Subcommand)]
pub enum MemberCommand {
    /// Add an IdP subject to an organisation.
    Add {
        /// Organisation slug.
        #[arg(long)]
        org: String,
        /// IdP subject claim.
        #[arg(long)]
        user: String,
        #[arg(long)]
        email: String,
        #[arg(long)]
        role: Role,
    },
}

#[derive(Subcommand)]
pub enum ApiTokenCommand {
    /// Print a new scoped API token exactly once.
    Create {
        /// Organisation slug.
        #[arg(long)]
        org: String,
        /// `platform`, `member:UUID` or `service-account:UUID`.
        #[arg(long)]
        actor: String,
        /// Comma-separated scopes, e.g. `projects:read,events:read`.
        #[arg(long, value_delimiter = ',', required = true)]
        scopes: Vec<Scope>,
        /// Pin the token to one project; omitted means org-wide.
        #[arg(long)]
        project: Option<Uuid>,
        /// Privilege ceiling, distinct from the granted scopes.
        #[arg(long, default_value = "member")]
        role: Role,
        /// RFC 3339 expiry; omitted means no expiry.
        #[arg(long)]
        expiry: Option<DateTime<Utc>>,
    },
    /// Revoke an API token by UUID.
    Revoke {
        /// Organisation slug.
        #[arg(long)]
        org: String,
        #[arg(long)]
        id: Uuid,
        /// Owner marker when the token is managed by an IaC tool.
        #[arg(long)]
        managed_by: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum AuditCommand {
    /// Export secret-free audit records as OCSF JSONL.
    List {
        /// Organisation slug.
        #[arg(long)]
        org: Option<String>,
        #[arg(long)]
        project: Option<Uuid>,
        /// `platform`, `member:UUID` or `service-account:UUID`.
        #[arg(long)]
        actor: Option<String>,
        /// Inclusive lower bound (RFC 3339).
        #[arg(long)]
        since: Option<DateTime<Utc>>,
        /// Exclusive upper bound (RFC 3339).
        #[arg(long)]
        until: Option<DateTime<Utc>>,
        /// Only `ocsf-jsonl` exists today.
        #[arg(long, default_value = "ocsf-jsonl", value_parser = ["ocsf-jsonl"])]
        format: String,
    },
}

fn parse_actor(value: &str) -> Result<Actor> {
    if value == "platform" {
        return Ok(Actor::Platform);
    }
    if let Some(id) = value.strip_prefix("member:") {
        return Ok(Actor::Member(id.parse()?));
    }
    if let Some(id) = value.strip_prefix("service-account:") {
        return Ok(Actor::ServiceAccount(id.parse()?));
    }
    bail!("actor must be platform, member:UUID or service-account:UUID")
}

pub async fn member(control: &Control, command: MemberCommand) -> Result<()> {
    let MemberCommand::Add {
        org,
        user,
        email,
        role,
    } = command;
    let org = control.org_by_slug(&org).await?;
    let member = control
        .add_member(org.id, &user, &email, role, &Actor::Platform)
        .await?;
    tracing::info!(
        event = "bootstrap.member.added",
        member_id = %member.id,
        org_id = %org.id,
        "added member"
    );
    println!("member_id={}", member.id);
    println!("org_id={}", org.id);
    println!("role={}", member.role.as_str());
    Ok(())
}

pub async fn token(control: &Control, command: ApiTokenCommand) -> Result<()> {
    match command {
        ApiTokenCommand::Create {
            org,
            actor,
            scopes,
            project,
            role,
            expiry,
        } => {
            let org = control.org_by_slug(&org).await?;
            let created = control
                .create_api_token(
                    NewApiToken {
                        org: org.id,
                        actor: parse_actor(&actor)?,
                        scopes,
                        project,
                        min_role: role,
                        expires_at: expiry,
                    },
                    &Actor::Platform,
                )
                .await?;
            tracing::info!(
                event = "bootstrap.api_token.created",
                token_id = %created.id,
                org_id = %org.id,
                "created api token"
            );
            println!("token_id={}", created.id);
            println!("prefix={}", created.prefix);
            println!("token={}", created.plaintext);
        }
        ApiTokenCommand::Revoke {
            org,
            id,
            managed_by,
        } => {
            let org = control.org_by_slug(&org).await?;
            let pre = match managed_by {
                Some(owner) => turmeric_control::Precondition::unconditional().with_marker(&owner),
                None => turmeric_control::Precondition::unconditional(),
            };
            control
                .revoke_api_token(org.id, id, &pre, &Actor::Platform)
                .await?;
            tracing::info!(
                event = "bootstrap.api_token.revoked",
                token_id = %id,
                org_id = %org.id,
                "revoked api token"
            );
            println!("token_id={id}");
        }
    }
    Ok(())
}

pub async fn audit(control: &Control, command: AuditCommand) -> Result<()> {
    match command {
        AuditCommand::List {
            org,
            project,
            actor,
            since,
            until,
            format,
        } => {
            if format != "ocsf-jsonl" {
                bail!("unknown audit format {format:?}");
            }
            let org = match org {
                Some(org) => Some(control.org_by_slug(&org).await?.id),
                None => None,
            };
            let actor = actor.as_deref().map(parse_actor).transpose()?;
            let rows = control
                .list_audit(&AuditFilter {
                    org,
                    project,
                    actor,
                    since,
                    until,
                })
                .await?;
            export_ocsf_jsonl(&rows, &mut std::io::stdout().lock())?;
        }
    }
    Ok(())
}
