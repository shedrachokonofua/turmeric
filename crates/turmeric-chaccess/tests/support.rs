use turmeric_control::Control;

/// The control plane supplies the advisory lock the ClickHouse migrator takes,
/// so every ClickHouse migration runs through it. A missing database skips the
/// test unless `TURMERIC_REQUIRE_SERVICES=1` turns that into a failure.
pub async fn migration_control() -> Option<Control> {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_DATABASE_URL not set");
            return None;
        }
    };
    Some(Control::connect(&url).await.expect("connects control"))
}
