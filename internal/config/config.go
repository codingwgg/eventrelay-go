package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	MySQLDSN               string
	RedisAddr              string
	RedisPassword          string
	RedisDB                int
	DemoWebhookSecret      string
	StripeWebhookSecret    string
	AdminToken             string
	AuditFingerprintSecret string
	DownstreamURL          string
	HTTPAddr               string
	HealthAddr             string
	MetricsAddr            string
	MaxBodyBytes           int64
	MaxAttempts            int
	WorkerConcurrency      int
	OutboxBatchSize        int
	OutboxClaimTimeout     time.Duration
	// These two pauses are fault-injection controls used only by the isolated
	// integration suite. They default to zero and are absent from normal env templates.
	PublisherTestPauseAfterClaim time.Duration
	PublisherTestPauseAfterXAdd  time.Duration
	RedisCommandTimeout          time.Duration
	TransportRedelivery          time.Duration
	ProcessingLease              time.Duration
	ShutdownGracePeriod          time.Duration
	SignatureTolerance           time.Duration
	RetryAfterMaximum            time.Duration
	OutboxRetention              time.Duration
}

func Load() (Config, error) {
	if err := validateEnv(); err != nil {
		return Config{}, err
	}
	mysqlDSN, err := mysqlDSNFromEnv()
	if err != nil {
		return Config{}, err
	}
	c := Config{
		MySQLDSN:                     mysqlDSN,
		RedisAddr:                    env("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:                os.Getenv("REDIS_PASSWORD"),
		RedisDB:                      envInt("REDIS_DB", 0),
		DemoWebhookSecret:            os.Getenv("DEMO_WEBHOOK_SECRET"),
		StripeWebhookSecret:          os.Getenv("STRIPE_WEBHOOK_SECRET"),
		AdminToken:                   os.Getenv("ADMIN_TOKEN"),
		AuditFingerprintSecret:       os.Getenv("AUDIT_FINGERPRINT_SECRET"),
		DownstreamURL:                os.Getenv("DOWNSTREAM_URL"),
		HTTPAddr:                     env("HTTP_ADDR", ":8080"),
		HealthAddr:                   env("HEALTH_ADDR", ":8081"),
		MetricsAddr:                  env("METRICS_ADDR", ":9090"),
		MaxBodyBytes:                 int64(envInt("MAX_BODY_BYTES", 1<<20)),
		MaxAttempts:                  envInt("MAX_ATTEMPTS", 5),
		WorkerConcurrency:            envInt("WORKER_CONCURRENCY", 8),
		OutboxBatchSize:              envInt("OUTBOX_BATCH_SIZE", 100),
		OutboxClaimTimeout:           envDuration("OUTBOX_CLAIM_TIMEOUT", 30*time.Second),
		PublisherTestPauseAfterClaim: envNonNegativeDuration("PUBLISHER_TEST_PAUSE_AFTER_CLAIM", 0),
		PublisherTestPauseAfterXAdd:  envNonNegativeDuration("PUBLISHER_TEST_PAUSE_AFTER_XADD", 0),
		RedisCommandTimeout:          envDuration("REDIS_COMMAND_TIMEOUT", 2*time.Second),
		TransportRedelivery:          envDuration("TRANSPORT_REDELIVERY_INTERVAL", 60*time.Second),
		ProcessingLease:              envDuration("PROCESSING_LEASE", 90*time.Second),
		ShutdownGracePeriod:          envDuration("SHUTDOWN_GRACE_PERIOD", 15*time.Second),
		SignatureTolerance:           envDuration("SIGNATURE_TOLERANCE", 5*time.Minute),
		RetryAfterMaximum:            envDuration("MAX_RETRY_AFTER", 15*time.Minute),
		OutboxRetention:              envDuration("OUTBOX_RETENTION", 7*24*time.Hour),
	}
	for name, value := range map[string]int{"MAX_ATTEMPTS": c.MaxAttempts, "WORKER_CONCURRENCY": c.WorkerConcurrency, "OUTBOX_BATCH_SIZE": c.OutboxBatchSize} {
		if value <= 0 {
			return Config{}, fmt.Errorf("%s must be positive", name)
		}
	}
	if c.DemoWebhookSecret == "" || c.StripeWebhookSecret == "" || c.AdminToken == "" || c.AuditFingerprintSecret == "" || c.DownstreamURL == "" {
		return Config{}, fmt.Errorf("DEMO_WEBHOOK_SECRET, STRIPE_WEBHOOK_SECRET, ADMIN_TOKEN, AUDIT_FINGERPRINT_SECRET and DOWNSTREAM_URL are required")
	}
	return c, nil
}

func mysqlDSNFromEnv() (string, error) {
	if dsn := strings.TrimSpace(os.Getenv("MYSQL_DSN")); dsn != "" {
		return dsn, nil
	}
	user := os.Getenv("MYSQL_USER")
	database := os.Getenv("MYSQL_DATABASE")
	if user == "" || database == "" {
		return "", fmt.Errorf("MYSQL_DSN or MYSQL_USER and MYSQL_DATABASE are required")
	}
	host := env("MYSQL_HOST", "127.0.0.1")
	port := env("MYSQL_PORT", "3306")
	password := os.Getenv("MYSQL_PASSWORD")
	return fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?parseTime=true&loc=UTC&charset=utf8mb4&collation=utf8mb4_bin", user, password, host, port, database), nil
}

func validateEnv() error {
	for _, key := range []string{"REDIS_DB", "MAX_BODY_BYTES", "MAX_ATTEMPTS", "WORKER_CONCURRENCY", "OUTBOX_BATCH_SIZE"} {
		if value := os.Getenv(key); value != "" {
			if _, err := strconv.Atoi(value); err != nil {
				return fmt.Errorf("%s must be an integer", key)
			}
		}
	}
	for _, key := range []string{"OUTBOX_CLAIM_TIMEOUT", "REDIS_COMMAND_TIMEOUT", "TRANSPORT_REDELIVERY_INTERVAL", "PROCESSING_LEASE", "SHUTDOWN_GRACE_PERIOD", "SIGNATURE_TOLERANCE", "MAX_RETRY_AFTER", "OUTBOX_RETENTION"} {
		if value := os.Getenv(key); value != "" {
			d, err := time.ParseDuration(value)
			if err != nil || d <= 0 {
				return fmt.Errorf("%s must be a positive duration", key)
			}
		}
	}
	for _, key := range []string{"PUBLISHER_TEST_PAUSE_AFTER_CLAIM", "PUBLISHER_TEST_PAUSE_AFTER_XADD"} {
		if value := os.Getenv(key); value != "" {
			d, err := time.ParseDuration(value)
			if err != nil || d < 0 {
				return fmt.Errorf("%s must be a non-negative duration", key)
			}
		}
	}
	return nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return n
}

func envDuration(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return d
}

func envNonNegativeDuration(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	d, err := time.ParseDuration(value)
	if err != nil || d < 0 {
		return fallback
	}
	return d
}
