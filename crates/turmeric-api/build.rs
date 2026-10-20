use std::path::Path;

fn main() {
    // Cargo treats a missing rerun path as always stale, so the UI build is
    // only tracked once it exists. A ui/build created later is not noticed by
    // Cargo until turmeric-api is rebuilt for another reason; touch a file in
    // this crate to force it.
    let ui_build = Path::new("../../ui/build");
    if ui_build.exists() {
        println!("cargo:rerun-if-changed=../../ui/build");
    }
}
