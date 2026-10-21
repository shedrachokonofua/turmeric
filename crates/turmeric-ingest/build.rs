fn main() {
    // Always track dist, even while it is absent. Cargo reruns a build script
    // whose tracked path is missing, so a build made before the SDK exists is
    // never reused once it does. Tracking package.json instead kept that build
    // cached with no SDK embedded, so the edge reported sdk: null and never
    // injected.
    println!("cargo:rerun-if-changed=../../sdk/browser/dist");
}
