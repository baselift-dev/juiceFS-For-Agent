# JuiceFS for Agent Workloads

A sanitized public snapshot of a customized JuiceFS build for agent-oriented workloads.

This repository contains the JuiceFS client, metadata engines, object storage integrations,
FUSE support, gateway, SDKs, and the custom filesystem and local execution paths maintained
for this build.

## Scope

- POSIX filesystem client with Redis, MySQL, PostgreSQL, TiKV, FoundationDB, and other metadata engines.
- Object storage backends and the S3-compatible gateway.
- FUSE mount, cache, metadata write-ahead logging, packing, and local execution support.
- Go, Java, Python, and WebDAV integrations supplied by the project.

## Configuration

Credentials, metadata URLs, object storage endpoints, and benchmark locations must be supplied
through environment variables or deployment configuration. This repository contains no production
credentials, private endpoints, cloud account identifiers, or organization-specific hostnames.

Use the upstream JuiceFS documentation for the standard build and deployment workflow. Review
LICENSE and the upstream attribution in the source tree before redistribution.

## Build

    go build ./cmd/juicefs
    go test ./pkg/... ./cmd/...

The customized paths are kept in the same Go module so they can be tested alongside the core
filesystem implementation.
