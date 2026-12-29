fn main() {
    println!("cargo:rerun-if-changed=proto");
    prost_build::Config::new()
        // Map protobuf `bytes` to `bytes::Bytes` so that values are sliced
        // out of the receive buffer without copying (R-WIRE-1).
        .bytes(["."])
        // Written by hand, so that scans encode records from where they are stored.
        .extern_path(".zeta.v1.ScanResponse", "crate::scan::ScanResponse")
        .compile_protos(
            &[
                "proto/zeta/v1/zeta.proto",
                "proto/zeta/internal/v1/replication.proto",
            ],
            &["proto"],
        )
        .expect("compile protobuf definitions (needs protoc on PATH)");
}
