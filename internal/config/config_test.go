package config

import "testing"

func TestMySQLDSNFromCanonicalFields(t *testing.T) {
	t.Setenv("MYSQL_DSN", "")
	t.Setenv("MYSQL_HOST", "shared-mysql")
	t.Setenv("MYSQL_PORT", "3306")
	t.Setenv("MYSQL_DATABASE", "eventrelay")
	t.Setenv("MYSQL_USER", "eventrelay")
	t.Setenv("MYSQL_PASSWORD", "secret")

	dsn, err := mysqlDSNFromEnv()
	if err != nil {
		t.Fatalf("mysqlDSNFromEnv() error = %v", err)
	}
	want := "eventrelay:secret@tcp(shared-mysql:3306)/eventrelay?parseTime=true&loc=UTC&charset=utf8mb4&collation=utf8mb4_bin"
	if dsn != want {
		t.Fatalf("mysqlDSNFromEnv() = %q, want %q", dsn, want)
	}
}

func TestExplicitMySQLDSNTakesPrecedence(t *testing.T) {
	t.Setenv("MYSQL_DSN", "user:password@tcp(mysql:3306)/legacy?parseTime=true")
	t.Setenv("MYSQL_HOST", "ignored")
	t.Setenv("MYSQL_DATABASE", "ignored")

	dsn, err := mysqlDSNFromEnv()
	if err != nil {
		t.Fatalf("mysqlDSNFromEnv() error = %v", err)
	}
	if dsn != "user:password@tcp(mysql:3306)/legacy?parseTime=true" {
		t.Fatalf("explicit MYSQL_DSN was not preserved: %q", dsn)
	}
}
