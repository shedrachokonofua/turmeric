fn main() {
    // Track the UI build even while it is absent: cargo reruns a build script
    // whose tracked path is missing, so a build made before ui/build exists is
    // never reused once it appears.
    println!("cargo:rerun-if-changed=../../ui/build");
}
