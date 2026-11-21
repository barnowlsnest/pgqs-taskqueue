# pgqs-taskqueue

PostgreSQL-backed durable task storage for
[`go-asynctasklib`](https://github.com/barnowlsnest/go-asynctasklib).

Requires Go 1.27+ and PostgreSQL.

## Database migrations

Migrations require an explicit target schema. `RollOut` creates the schema
when it does not exist and installs the taskqueue tables there.

```go
if err := database.RollOut(ctx, dbURL, "tenant_tasks"); err != nil {
	return err
}
```

Use `database.RollDown(ctx, dbURL, "tenant_tasks")` to roll the migrations
back. An empty schema is rejected by both functions.

## Development

```bash
task build
task test
task lint
task update
```

Tests require a running Docker daemon.

## License

MIT — see [LICENSE](LICENSE).
