use turmeric_protocol::ingested::IngestedStackFrame;
use turmeric_symbolicate::{
    Artifacts, DEFAULT_CACHE_BYTES, ErrorInput, Reason, SymbolicationBudget, Symbolicator,
};
use turmeric_telemetry::Metrics;
struct Fixture;
impl Artifacts for Fixture {
    fn map(&self, _: &str, _: usize) -> Result<&[u8], Reason> {
        Ok(include_bytes!("../tests/fixtures/a/app.js.map"))
    }
}
fn main() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let js = include_str!("../tests/fixtures/a/app.js");
            let frames = [IngestedStackFrame {
                url: "https://app.test/assets/app.js".into(),
                function: "minified".into(),
                line: Some(1),
                column: Some((js.find("checkout").unwrap() + 1) as u32),
            }];
            let mut artifacts = Fixture;
            let mut budget = SymbolicationBudget::new(usize::MAX);
            let result = Symbolicator::new(DEFAULT_CACHE_BYTES, Metrics::in_memory())
                .symbolicate(
                    &mut artifacts,
                    ErrorInput {
                        project: "p",
                        release: "a",
                        page: "https://app.test/",
                        exception_type: "TypeError",
                        message: "cannot read total",
                        stack: &frames,
                    },
                    &mut budget,
                )
                .await;
            let o = result.frames[0]
                .original
                .as_ref()
                .expect("fixture symbolicates");
            assert_eq!(o.function.as_deref(), Some("checkout"));
            assert_eq!(o.line, 1);
            println!(
                "{}:{}:{} {} {}",
                o.source,
                o.line,
                o.column,
                o.function.as_deref().unwrap(),
                result.fingerprint
            );
        });
}
