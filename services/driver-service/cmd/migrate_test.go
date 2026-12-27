package main

import (
	"strings"
	"testing"
)

func TestMigrateOnceHidesPassword(t *testing.T) {
	err := migrateOnce(t.TempDir(), "pgx5://drova:placeholder/rest@localhost:5432/drova")
	if err == nil || strings.Contains(err.Error(), "placeholder") {
		t.Fatalf("password must not appear in the error: %v", err)
	}
}
