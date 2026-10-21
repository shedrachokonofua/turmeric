fn main() {
    // Track dist even while it is absent: cargo reruns a build script whose
    // tracked path is missing, so a build made before the SDK exists is never
    // reused once it appears.
    println!("cargo:rerun-if-changed=../../sdk/browser/dist");
}
