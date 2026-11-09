fn main() {
    let insight: turmeric_query::Insight = serde_json::from_value(serde_json::json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-05-01T00:00:00Z", "until": "2026-06-01T00:00:00Z"},
        "interval": "day",
        "insight": {"kind": "paths", "direction": "forward", "start": {"source": "url", "path": "/"}, "max_steps": 2}
    }))
    .unwrap();
    let compiled = turmeric_query::compile(
        &insight,
        turmeric_query::CompileContext {
            project_id: "project-a",
            timezone: "UTC",
            now: "2026-06-01T00:00:00Z".parse().unwrap(),
        },
    )
    .unwrap();
    let sql = compiled.sql();
    let mut depth = 0i32;
    let mut min = 0i32;
    for byte in sql.bytes() {
        if byte == b'(' {
            depth += 1;
        } else if byte == b')' {
            depth -= 1;
            min = min.min(depth);
        }
    }
    eprintln!("depth {depth} min {min} len {}", sql.len());
    println!("{sql}");
}
