#!/bin/sh
set -eu

if [ -z "${MYSQL_HOST:-}" ]; then
  : "${MYSQL_DSN:?MYSQL_HOST or MYSQL_DSN is required}"
  dsn_auth="${MYSQL_DSN%%@tcp(*}"
  dsn_target="${MYSQL_DSN#*@tcp(}"
  dsn_host_port="${dsn_target%%)/*}"
  dsn_database_query="${dsn_target#*)/}"
  MYSQL_USER="${dsn_auth%%:*}"
  MYSQL_PASSWORD="${dsn_auth#*:}"
  MYSQL_HOST="${dsn_host_port%%:*}"
  MYSQL_PORT="${dsn_host_port#*:}"
  MYSQL_DATABASE="${dsn_database_query%%\?*}"
fi

: "${MYSQL_HOST:?MYSQL_HOST is required}"
: "${MYSQL_PORT:?MYSQL_PORT is required}"
: "${MYSQL_DATABASE:?MYSQL_DATABASE is required}"
: "${MYSQL_USER:?MYSQL_USER is required}"
: "${MYSQL_PASSWORD:?MYSQL_PASSWORD is required}"

# Only this process can read the temporary credentials file. Clean it up on
# both success and failure, including normal termination signals.
umask 077
client_options="$(mktemp "${TMPDIR:-/tmp}/eventrelay-mysql.XXXXXX")"
trap 'rm -f "$client_options"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

write_option() {
  # Quote option values and escape MySQL option-file metacharacters. Reject
  # line breaks so a value cannot introduce additional client options.
  case "$2" in
    *'
'*|*"$(printf '\r')"*) echo "MySQL option $1 must not contain line breaks" >&2; exit 1 ;;
  esac
  escaped="$(printf '%s' "$2" | sed 's/\\/\\\\/g; s/"/\\"/g')"
  printf '%s="%s"\n' "$1" "$escaped"
}

{
  printf '[client]\n'
  write_option host "$MYSQL_HOST"
  write_option port "$MYSQL_PORT"
  write_option user "$MYSQL_USER"
  write_option password "$MYSQL_PASSWORD"
  printf 'protocol=TCP\n'
} > "$client_options"

mysql --defaults-extra-file="$client_options" \
  "$MYSQL_DATABASE" < /migrations/001_init.sql

echo "EventRelay migration applied: $MYSQL_DATABASE"
