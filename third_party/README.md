# Third-party code

Source of others that Zeta builds from its own copy. Each directory keeps its
licence. Everything here was written elsewhere, so change as little as
possible, and list every change below.

## raft-rs

The Raft library (SPEC R-IMPL-5, E-0286). Apache-2.0.

- **From:** https://github.com/tikv/raft-rs, master at
  `b7a2521ac2fb5a68fab382eb62145f29ae1f4163` (2026-12-08; the last release,
  0.7.0, is of 2023). The first commit that touches this directory holds the
  files as they were there, so `git log -p third_party/raft-rs` shows our
  changes and nothing else.
- **Left out:** benchmarks, examples, images, its CI configuration, and a test
  crate for gRPC (`proto/tests/grpcio-prost-downstream`).
- **Changed in the manifests:** the crates are members of Zeta's workspace, are
  never published, and lost the sections for what is left out. `raft-proto` uses
  `protobuf-build` 0.14 instead of 0.16, which compiles protoc from C++ source.
  So the `prost-codec` feature does not build here.
- **Taking changes from upstream:** apply them one by one, with their tests,
  each in a commit that names the upstream commit or pull request.
- **Changed in the code:**
  - `src/raw_node.rs`: a leader's messages wait until its term and vote are
    persisted (upstream issue 613, open; E-0287). Tests:
    `test_lone_voter_leads_same_term_twice` in the harness, from that issue.
