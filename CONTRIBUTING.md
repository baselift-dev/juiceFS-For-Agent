# Contributing

This repository is a performance-oriented fork of
[JuiceFS](https://github.com/juicedata/juicefs). Contributions are welcome,
especially around correctness, crash recovery, metadata-engine parity,
observability, and reproducible small-file performance.

The Go module path intentionally remains `github.com/juicedata/juicefs` for
upstream source compatibility. Do not rewrite imports as part of unrelated
changes.

## Before Starting

- Search this repository's issues and pull requests before starting work.
- Open an issue for behavior changes or large refactors.
- Put architecture-level proposals in `rfcs/`.
- Send fixes for behavior that is unchanged by this fork to upstream JuiceFS
  when possible.

## Correctness Requirements

JuiceFS is a distributed file system. A performance improvement is not
acceptable if it weakens data integrity or silently changes POSIX behavior.

- Add a regression test for every bug fix.
- Keep Redis, SQL, and transactional-KV metadata behavior equivalent.
- Preserve metadata dump/load backward compatibility.
- Make crash and retry behavior explicit for asynchronous acknowledgement
  paths.
- Treat remote remount and `fsck --repair` as required gates for changes to
  packing, inline data, WAL, or local replication.
- Do not hand-edit generated files. Change their source and regenerate with the
  pinned toolchain.

## Build and Test

Use Go 1.25 or newer:

```bash
make juicefs
```

Run the smallest test target that covers the change:

```bash
make test.meta.core
make test.meta.non-core
make test.pkg
make test.cmd
```

For local-exec, metadata WAL, and journal scheduling changes, include the race
detector:

```bash
go test -race ./pkg/localexec
go test -race ./pkg/vfs
```

Before submitting:

```bash
gofmt -w <changed-go-files>
go vet ./<changed-packages>
git diff --check
```

Tests that require Redis, MinIO, FUSE, root privileges, or EKS must document
their prerequisites and preserve raw evidence outside the Git tree. Never
commit binaries, credentials, coverage output, local journals, or benchmark
work directories.

## Documentation and Benchmarks

- User-visible flags and behavior need matching English and Chinese docs.
- Performance claims must identify the hardware, storage, workload, sample
  count, statistic, and comparison window.
- Compare each remote filesystem result with a same-node, same-window control.
- Keep short smoke tests distinct from long-running release evidence.
- Include correctness checks and failure counts alongside latency numbers.

## Pull Requests

Keep commits reviewable and grouped by ownership boundary. A pull request
should include:

- the problem and safety invariants;
- implementation and compatibility notes;
- exact test commands and results;
- performance evidence when latency or throughput changes;
- rollback or recovery behavior for persistent-format changes.

The upstream Juicedata CLA applies only to contributions submitted to the
upstream project. Contributions to this fork are provided under the repository's
Apache-2.0 license unless this fork publishes an additional policy.

## Code Style

Follow [Effective Go](https://go.dev/doc/effective_go) and
[Go Code Review Comments](https://github.com/golang/go/wiki/Go-Review-Comments).
Every new source file must include the Apache-2.0 header used by neighboring
files. Keep comments focused on invariants and non-obvious behavior.
