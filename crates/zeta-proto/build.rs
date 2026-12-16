fn main() {
    println!("cargo:rerun-if-changed=proto/zeta/v1/zeta.proto");
    prost_build::Config::new()
        // Map protobuf `bytes` to `bytes::Bytes` so that values are sliced
        // out of the receive buffer without copying (R-WIRE-1).
        .bytes(["."])
        .compile_protos(&["proto/zeta/v1/zeta.proto"], &["proto"])
        .expect("compile protobuf definitions (needs protoc on PATH)");
}
