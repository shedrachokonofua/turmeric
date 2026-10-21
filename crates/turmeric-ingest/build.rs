use std::path::Path;

fn main() {
    // When dist is present, rerun whenever any asset in dist changes. When dist
    // is absent, avoid tracking all of sdk/browser (which includes node_modules
    // and tests) and track only its parent marker so bun install or test runs do
    // not invalidate Rust build artifacts unnecessarily.
    let dist = Path::new("../../sdk/browser/dist");
    if dist.exists() {
        println!("cargo:rerun-if-changed=../../sdk/browser/dist");
    } else {
        println!("cargo:rerun-if-changed=../../sdk/browser/package.json");
    }
}
