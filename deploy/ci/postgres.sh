#!/bin/sh
# Run a Postgres binary in the throwaway test cluster.
#
# The GitLab runner's container is root, and initdb/postgres refuse to run as
# root; the image carries this unprivileged user for them. The Cicada sandbox
# runs as uid 10001 and starts the server directly. Readiness checks and
# `createdb` talk over TCP and need neither branch.
set -eu
PATH=/usr/lib/postgresql/17/bin:$PATH
export PATH

if [ "$(id -u)" = 0 ]; then
    exec /usr/sbin/runuser -u postgres -- "$@"
fi
exec "$@"
