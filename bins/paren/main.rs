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
    let mut at = 0usize;
    for (index, byte) in sql.bytes().enumerate() {
        if byte == b'(' {
            depth += 1;
        } else if byte == b')' {
            depth -= 1;
            if depth < min {
                min = depth;
                at = index;
            }
        }
    }
    eprintln!("depth {depth} min {min} at {at} len {}", sql.len());
    let from = at.saturating_sub(120);
    eprintln!("around: {}", &sql[from..at.saturating_add(40).min(sql.len())]);
    println!("{sql}");
}
