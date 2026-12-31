package policy

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PGStore struct {
	pool *pgxpool.Pool
}

func InitConnectionDB(ctx context.Context, dbUrl string) (*PGStore, error) {
	if dbUrl == "" {
		return nil, fmt.Errorf("Invalid db url")
	}

	dbpool, err := pgxpool.New(ctx, dbUrl)

	if err != nil {
		return nil, fmt.Errorf("initialize PostgreSQL pool: %w", err)
	}

	if err := dbpool.Ping(ctx); err != nil {
		dbpool.Close()
		return nil, err
	}

	fmt.Println("Database connected successfully")

	return &PGStore{
		pool: dbpool,
	}, nil
}

func (s *PGStore) CloseDB() {

	if s == nil || s.pool == nil {
		return
	}
	s.pool.Close()
}

func (s *PGStore) Pool() *pgxpool.Pool {
	return s.pool
}
