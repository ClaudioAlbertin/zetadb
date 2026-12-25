// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

fn main() {
    println!("cargo:rerun-if-changed=proto");
    prost_build::Config::new()
        // `Bytes`, so that cloning an entry does not copy its data.
        .bytes(["."])
        .compile_protos(&["proto/eraftpb.proto"], &["proto"])
        .expect("compile protobuf definitions (needs protoc on PATH)");
}
