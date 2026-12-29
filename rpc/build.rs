//! Compiles the `.proto` files into tonic/prost code, using a vendored `protoc` so the build needs
//! no system install.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // `set_var` is safe to call in edition 2021.
    std::env::set_var("PROTOC", &protoc);

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &["proto/kv.proto", "proto/raft.proto", "proto/pd.proto"],
            &["proto"],
        )?;
    Ok(())
}
