# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with
code in this repository.

## Commands

The repo uses [Task](https://taskfile.dev); prefer it over raw `go` commands so
lint and test flags stay consistent.

```bash
task build
task test     # go clean -testcache && go test -v -race -timeout 5m ./...
task lint     # go vet, go fmt, goimports, golangci-lint run --fix
task update   # go mod tidy with GOPRIVATE set for github.com/barnowlsnest/*
```

`task test` requires a running Docker daemon because database tests use a
`postgres:16-alpine` testcontainer.

## Architecture

This is a library with no `main` package:

- `pkg/database` embeds migrations and exposes `RollOut`, `RollDown`, and
  `AddQueuePartition` (both tables are list-partitioned by queue name with
  default partitions).
- `pkg/pgtaskqueue` implements durable taskqueue backend and dead-letter
  storage.

`RollOut` and `RollDown` take the target schema from the database URL's
`search_path` (quote mixed-case names); without one they migrate into the
server default. They do not create the schema: the caller must create it first.

`AddQueuePartition` and the storage constructors take the target schema as an
argument. Empty schemas are errors there, and runtime queries must qualify table
names instead of depending on an ambient `search_path`.

## Conventions

- Use `samber/cc-skills-golang@golang-how-to` to route Go work to the relevant
  project skills.
- Comments explain non-obvious constraints rather than restating code.
- `goimports` local prefix is `github.com/barnowlsnest/pgqs-taskqueue`.
- Lint budget: 150-character lines, functions at most 100 lines / 50
  statements, and cyclomatic complexity at most 18.
