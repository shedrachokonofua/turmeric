fn main() {
    // A missing path counts as changed, so until ui/build exists this script
    // reruns on every build. That keeps a UI built after the first compile from
    // being missed; the embedded assets would otherwise stay stale.
    println!("cargo:rerun-if-changed=../../ui/build");
}
