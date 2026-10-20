use std::path::Path;

fn main() {
    // Cargo treats a missing rerun path as always stale, so this only tracks
    // the UI build once it exists. Until then, embedding is a no-op and a
    // later `bun run build` is picked up by the next rebuild after it appears.
    let ui_build = Path::new("../../ui/build");
    if ui_build.exists() {
        println!("cargo:rerun-if-changed=../../ui/build");
    }
}
