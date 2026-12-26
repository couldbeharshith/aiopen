#!/bin/sh
# Run as postgres inside the PG 18 container. Keep raw WAL on the database host.
set -eu
export LC_ALL=C
case "${1:-}" in
  sample)
    samples=${2:-500}
    case "$samples" in *[!0-9]*|0*) exit 2 ;; esac
    # Let psql finish normally. Killing an orphan in the DB container can trigger recovery.
    exec psql -v samples="$samples" -XqAt -v ON_ERROR_STOP=1 -U postgres -d postgres <<'SQL'
SELECT extract(epoch FROM clock_timestamp()),pg_current_wal_insert_lsn(),
       sum(writes),sum(write_bytes),sum(write_time),sum(fsyncs),
       (SELECT wal_bytes FROM pg_stat_wal),
       (SELECT count(*) FROM pg_stat_activity WHERE wait_event IN ('WalWrite','WALWrite'))
FROM pg_stat_io WHERE object='wal' AND context='normal';
\watch i=0.4 c=:samples
SQL
    ;;
  commits)
    # Count transaction records rather than xact_commit, which includes read-only work.
    exec pg_waldump -p "$PGDATA/pg_wal" -s "${2:?start LSN}" -e "${3:?end LSN}" \
      --rmgr=Transaction --stats=record
    ;;
  *) echo 'Usage: wal.sh sample [COUNT] | commits START_LSN END_LSN' >&2; exit 2 ;;
esac
