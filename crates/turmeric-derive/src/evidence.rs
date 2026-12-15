use crate::{SessionBundleInput, analyze_root_cause};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct EvidenceRef {
    pub project: Uuid,
    pub session_id: String,
    pub channel: String,
    pub uuid: Uuid,
}
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct EvidenceBundle {
    #[schemars(range(min = 1, max = 1))]
    pub schema_version: u8,
    pub finding_id: Option<Uuid>,
    pub project: Uuid,
    pub category: String,
    pub impact: Value,
    pub release: String,
    pub observations: Vec<Observation>,
    pub evidence_refs: Vec<EvidenceRef>,
    pub relationships: Vec<Value>,
    pub alternative_explanations: Vec<String>,
    pub coverage: Value,
    pub reproduction_spec: Value,
    pub verification_criteria: Value,
}
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct Observation {
    pub reference: EvidenceRef,
    pub provenance: crate::root_cause::Provenance,
    pub ts_ms: i64,
    pub detail: Value,
}

fn locations(stack: &str) -> Vec<Value> {
    let Ok(frames) = serde_json::from_str::<Vec<Value>>(stack) else {
        return vec![];
    };
    frames.iter().filter(|r|r["in_app"]==true).filter_map(|r|{
        let location=&r["original"];
        let source=location["source"].as_str()?.split(['?','#']).next()?.rsplit('/').next()?;
        if source.len()>128||!source.bytes().all(|c|c.is_ascii_alphanumeric()||b"-._".contains(&c)){return None}
        Some(json!({"file":source,"line":location["line"].as_u64(),"column":location["column"].as_u64()}))
    }).take(3).collect()
}
impl EvidenceBundle {
    pub fn session(s: &SessionBundleInput) -> Self {
        let reference = |channel: &str, uuid| EvidenceRef {
            project: s.project_id,
            session_id: s.summary.session_id.clone(),
            channel: channel.into(),
            uuid,
        };
        let observe = |channel: &str, uuid, ts_ms, detail| Observation {
            reference: reference(channel, uuid),
            provenance: crate::root_cause::Provenance::Observed,
            ts_ms,
            detail,
        };
        // Keep body, URL, stack and free-form message fields out of runtime egress.
        let errors=s.errors.iter().take(25).map(|e|observe("error",e.uuid,e.ts.timestamp_millis(),json!({"kind":e.kind,"level":e.level,"locations":locations(&e.symbolicated_stack),"interaction_id":e.interaction_id,"trace_id":e.trace_id})));
        let requests=s.network.iter().filter(|n|n.status.is_some_and(|v|v>=400)||!n.error.is_empty()||n.duration_ms>=1500.).take(25).map(|n|observe("network",n.uuid,n.ts.timestamp_millis(),json!({"status":n.status,"duration_ms":n.duration_ms,"failed":!n.error.is_empty(),"interaction_id":n.interaction_id,"trace_id":n.trace_id,"spans":s.traces.iter().filter(|t|!n.trace_id.is_empty()&&t.trace_id==n.trace_id).take(5).map(|t|json!({"service":t.service_name,"span_id":t.span_id,"parent":t.parent_span_id,"status":t.status_code,"ms":t.duration_ms})).collect::<Vec<_>>()})));
        let events=s.events.iter().filter(|e|e.event.starts_with('$')).take(50).map(|e|observe("event",e.uuid,e.ts.timestamp_millis(),json!({"event":e.event.chars().take(64).collect::<String>(),"ok":e.properties["ok"].as_bool(),"interaction_id":e.properties["$interaction_id"].as_str(),"request":e.properties["$network_uuid"].as_str(),"error":e.properties["$error_uuid"].as_str(),"trace_id":e.trace_id})));
        let observations: Vec<_> = errors.chain(requests).chain(events).collect();
        let refs = observations.iter().map(|o| o.reference.clone()).collect();
        let findings = analyze_root_cause(s);
        Self {
            schema_version: 1,
            finding_id: None,
            project: s.project_id,
            category: "session".into(),
            impact: json!({"errors":s.summary.error_count,"failed_requests":s.summary.network_error_count}),
            release: s
                .events
                .iter()
                .find(|e| !e.release.is_empty())
                .map(|e| e.release.chars().take(48).collect())
                .unwrap_or_default(),
            observations,
            evidence_refs: refs,
            relationships: findings
                .findings
                .iter()
                .take(30)
                .map(|f| json!({"category":f.category,"provenance":f.provenance,"links":f.chain.iter().map(|l|json!({"layer":l.layer,"ts_ms":l.ts.timestamp_millis(),"provenance":l.provenance})).collect::<Vec<_>>()}))
                .collect(),
            alternative_explanations: if findings.findings.iter().any(|f| f.provenance==crate::root_cause::Provenance::Correlated){vec!["Concurrent background activity may explain a time-only match".into()]}else{vec![]},
            coverage: json!({"replay_chunks":s.summary.replay_chunks,"trace_spans":s.traces.len(),"events_loaded":s.events.len(),"missing_replay":s.summary.replay_chunks==0,"requests_without_spans":s.network.iter().filter(|n|n.trace_id.is_empty()||!s.traces.iter().any(|t|t.trace_id==n.trace_id)).count()}),
            reproduction_spec: json!({"actions":s.events.iter().filter(|e|e.event=="$autocapture").take(40).map(|e|e.uuid).collect::<Vec<_>>()}),
            verification_criteria: json!({"compare":"failure_rate","minimum_sessions":5,"minimum_baseline_sessions":30,"requires_new_release":true}),
        }
    }
}
#[test]
fn evidence_contract() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/evidence-bundle.schema.json");
    let schema =
        serde_json::to_string_pretty(&schemars::schema_for!(EvidenceBundle)).unwrap() + "\n";
    if std::env::var_os("UPDATE_SPEC").is_some() {
        std::fs::write(&path, &schema).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), schema);
}
