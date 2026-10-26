use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use clap::Subcommand;
use turmeric_control::{Actor, AuditFilter, Control, NewApiToken, Role, Scope, export_ocsf_jsonl};
use uuid::Uuid;

#[derive(Subcommand)]
pub enum MemberCommand {
    /// Add an IdP subject to an organisation.
    Add {
        #[arg(long)] org: String,
        #[arg(long)] user: String,
        #[arg(long)] email: String,
        #[arg(long)] role: Role,
    },
}
#[derive(Subcommand)]
pub enum ApiTokenCommand {
    /// Print a new API token exactly once. Actor is platform, member:UUID or service-account:UUID.
    Create {
        #[arg(long)] org: String,
        #[arg(long)] actor: String,
        #[arg(long, value_delimiter = ',', required = true)] scopes: Vec<Scope>,
        #[arg(long)] project: Option<Uuid>,
        #[arg(long, default_value = "member")] role: Role,
        #[arg(long)] expiry: Option<DateTime<Utc>>,
    },
    /// Revoke an API token by UUID.
    Revoke {
        #[arg(long)] org: String,
        #[arg(long)] id: Uuid,
    },
}
#[derive(Subcommand)]
pub enum AuditCommand {
    /// Export secret-free audit records as OCSF JSONL.
    List {
        #[arg(long)] org: Option<String>,
        #[arg(long)] project: Option<Uuid>,
        #[arg(long)] actor: Option<String>,
        #[arg(long)] since: Option<DateTime<Utc>>,
        #[arg(long)] until: Option<DateTime<Utc>>,
        #[arg(long, default_value = "ocsf-jsonl", value_parser = ["ocsf-jsonl"])] format: String,
    },
}
fn parse_actor(value: &str) -> Result<Actor> {
    if value == "platform" { return Ok(Actor::Platform); }
    if let Some(id) = value.strip_prefix("member:") { return Ok(Actor::Member(id.parse()?)); }
    if let Some(id) = value.strip_prefix("service-account:") { return Ok(Actor::ServiceAccount(id.parse()?)); }
    bail!("actor must be platform, member:UUID or service-account:UUID")
}
pub async fn member(control: &Control, command: MemberCommand) -> Result<()> {
    let MemberCommand::Add { org, user, email, role } = command;
    let org = control.org_by_slug(&org).await?;
    let member = control.add_member(org.id, &user, &email, role, &Actor::Platform).await?;
    println!("member_id={}", member.id);
    Ok(())
}
pub async fn token(control: &Control, command: ApiTokenCommand) -> Result<()> {
    match command {
        ApiTokenCommand::Create { org, actor, scopes, project, role, expiry } => {
            let org = control.org_by_slug(&org).await?;
            let created = control.create_api_token(NewApiToken { org: org.id, actor: parse_actor(&actor)?, scopes, project, min_role: role, expires_at: expiry }, &Actor::Platform).await?;
            println!("token_id={}", created.id);
            println!("prefix={}", created.prefix);
            println!("token={}", created.plaintext);
        }
        ApiTokenCommand::Revoke { org, id } => {
            let org = control.org_by_slug(&org).await?;
            control.revoke_api_token(org.id, id, &Actor::Platform).await?;
        }
    }
    Ok(())
}
pub async fn audit(control: &Control, command: AuditCommand) -> Result<()> {
    let AuditCommand::List { org, project, actor, since, until, format: _ } = command;
    let org = match org { Some(org) => Some(control.org_by_slug(&org).await?.id), None => None };
    let actor = actor.as_deref().map(parse_actor).transpose()?;
    let rows = control.list_audit(&AuditFilter { org, project, actor, since, until }).await?;
    export_ocsf_jsonl(&rows, &mut std::io::stdout().lock())?;
    Ok(())
}
