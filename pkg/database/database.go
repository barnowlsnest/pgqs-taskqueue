package database

import (
	"context"
	"embed"
	"errors"
	"fmt"

	"github.com/barnowlsnest/pgqs-harness/v2/mgr"
	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/source"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"
)

//go:embed migrations/*.sql
var embeddedMigrations embed.FS

const dirMigrations = "migrations"

// RollOut creates targetSchema when needed and applies the taskqueue migrations.
func RollOut(ctx context.Context, dbURL, targetSchema string) error {
	if targetSchema == "" {
		return errors.New("target schema is required")
	}

	if err := createSchema(ctx, dbURL, targetSchema); err != nil {
		return err
	}

	return migrateSchema(ctx, dbURL, targetSchema, mgr.Up)
}

// RollDown rolls back the taskqueue migrations in targetSchema.
func RollDown(ctx context.Context, dbURL, targetSchema string) error {
	if targetSchema == "" {
		return errors.New("target schema is required")
	}

	return migrateSchema(ctx, dbURL, targetSchema, mgr.Down)
}

func createSchema(ctx context.Context, dbURL, targetSchema string) error {
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		return fmt.Errorf("connecting to create target schema: %w", err)
	}

	_, execErr := conn.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{targetSchema}.Sanitize())
	closeErr := conn.Close(context.WithoutCancel(ctx))
	if err := errors.Join(execErr, closeErr); err != nil {
		return fmt.Errorf("creating target schema: %w", err)
	}

	return nil
}

func migrateSchema(
	ctx context.Context,
	dbURL string,
	targetSchema string,
	run func(context.Context, *mgr.Config) error,
) error {
	src, err := newMigrationSource()
	if err != nil {
		return err
	}

	err = run(ctx, &mgr.Config{
		DBURL: dbURL,
		// mgr puts this into search_path verbatim, where an unquoted name is
		// case-folded; quoting matches the schema createSchema made.
		TargetSchema: pgx.Identifier{targetSchema}.Sanitize(),
		EmbeddedSRC:  src,
	})
	if errors.Is(err, migrate.ErrNoChange) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("running taskqueue migrations: %w", err)
	}

	return nil
}

func newMigrationSource() (source.Driver, error) {
	src, err := iofs.New(embeddedMigrations, dirMigrations)
	if err != nil {
		return nil, fmt.Errorf("opening embedded migrations: %w", err)
	}

	return src, nil
}
