use chrono::Utc;
use serde_json::json;
use turmeric_query::{CompileContext, Insight, compile};

fn main() {
    for (name, flags) in [
        ("compare", json!({"compare_previous": true})),
        ("cumulative", json!({"cumulative": true})),
    ] {
        let mut value = json!({
            "version": 1,
            "date_range": {"type":"absolute", "since":"2026-03-29T00:00:00Z", "until":"2026-03-31T00:00:00Z"},
            "interval":"day",
            "insight":{"kind":"trends", "series":[{"source":"event","name":"visit","math":{"type":"total"}}], "display":"line"}
        });
        value["insight"].as_object_mut().unwrap().extend(flags.as_object().cloned().unwrap());
        let input: Insight = serde_json::from_value(value).unwrap();
        let compiled = compile(
            &input,
            CompileContext {
                project_id: "project-a",
                timezone: "Europe/Berlin",
                now: Utc::now(),
            },
        )
        .unwrap();
        std::fs::write(format!("tests/golden/{name}.sql"), format!("{}\n", compiled.sql())).unwrap();
    }
}
