#!/bin/sh
# Permit the Docker test client to connect to the walsender with a password.
printf "%s\n" "host replication postgres samenet scram-sha-256" >> "$PGDATA/pg_hba.conf"
