#!/bin/sh
set -eu
umask 077

digest() {
  printf %s "$1" | sha256sum | cut -d ' ' -f 1
}

cat > /tmp/users.acl <<EOF
user default on #$(digest "$REDIS_ADMIN_PASSWORD") ~* &* +@all
user tandemetry_serve on #$(digest "$REDIS_SERVE_PASSWORD") resetchannels ~tandemetry:ratelimit:* -@all +evalsha +script|load +get +set +time
EOF

exec redis-server --aclfile /tmp/users.acl --save '' --appendonly no \
  --maxmemory 64mb --maxmemory-policy volatile-ttl "$@"
