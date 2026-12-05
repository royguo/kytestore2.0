package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	_ "github.com/lib/pq"
)

// The console owns one last-complete catalog and never reads the RS/MS business tables.
type Store struct {
	db *sql.DB // Small connection pool to the operator-configured admin database.
}

func (s Store) load(ctx context.Context) (Catalog, error) {
	var c Catalog
	tx, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return c, e
	}
	defer tx.Rollback()
	if _, e = tx.ExecContext(ctx, `CREATE SCHEMA IF NOT EXISTS kyte_admin;
 CREATE TABLE IF NOT EXISTS kyte_admin.catalog_v1(
 singleton boolean PRIMARY KEY CHECK(singleton), cluster_id text NOT NULL, snapshot jsonb NOT NULL)`); e != nil {
		return c, e
	}
	var b []byte
	var scope string
	e = tx.QueryRowContext(ctx, "SELECT cluster_id,snapshot FROM kyte_admin.catalog_v1 WHERE singleton").Scan(&scope, &b)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return c, e
	}
	if e == nil {
		if e = json.Unmarshal(b, &c); e != nil {
			return c, e
		}
		if c.Cluster != scope || scope == "" {
			return c, errors.New("invalid saved cluster identity")
		}
	}
	return c, tx.Commit()
}
func (s Store) save(ctx context.Context, c Catalog) error {
	b, e := json.Marshal(c)
	if e != nil {
		return e
	}
	r, e := s.db.ExecContext(ctx, `INSERT INTO kyte_admin.catalog_v1(singleton,cluster_id,snapshot) VALUES(true,$1,$2::jsonb)
 ON CONFLICT(singleton) DO UPDATE SET snapshot=excluded.snapshot WHERE catalog_v1.cluster_id=excluded.cluster_id`, c.Cluster, string(b))
	if e != nil {
		return e
	}
	n, e := r.RowsAffected()
	if e == nil && n != 1 {
		return errors.New("admin database is bound to another cluster")
	}
	return e
}
