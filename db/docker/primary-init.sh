#!/bin/bash
# Runs once, when the primary's data directory is created.
# Allows the replica container to connect with the REPLICATION protocol (pg_basebackup + WAL streaming).
set -e
echo "host replication app all scram-sha-256" >> "$PGDATA/pg_hba.conf"
