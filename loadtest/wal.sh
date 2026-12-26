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
  relations)
    # Attribute each record once, to its first block in the default tablespace.
    set -o pipefail
    {
      for db in inventory checkout payments catalog notifier; do
        psql -XAtq -v ON_ERROR_STOP=1 -U "$db" -c "
          SELECT '1663/' || d.oid || '/' || c.relfilenode || ' ' || d.datname || '.' || c.relname
          FROM pg_class c JOIN pg_database d ON d.datname=current_database()
          WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('i','r')" || exit 1
      done
      pg_waldump -p "$PGDATA/pg_wal" -s "${2:?start LSN}" -e "${3:?end LSN}"
    } | awk '
      /^1663\// { names[$1]=$2; next }
      /blkref #0: rel 1663/ {
        split($0, block, "blkref #0: rel ")
        split(block[2], ref, " ")
        if (!(ref[1] in names)) next
        name=names[ref[1]]
        split($0, lengths, "rec/tot[)]:")
        split(lengths[2], bytes, "/")
        records[name]++
        size[name]+=bytes[1]
        images[name]+=bytes[2]-bytes[1]
      }
      END {
        print "relation records record_bytes image_bytes"
        for (name in records) print name, records[name], size[name], images[name]
      }'
    ;;
  *) echo 'Usage: wal.sh sample [COUNT] | commits|relations START_LSN END_LSN' >&2; exit 2 ;;
esac
