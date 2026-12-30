//! Watches `migrations/`, which `sqlx::migrate!` compiles in: a new file
//! there changes nothing the compiler knows it read.

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=migrations");
}
