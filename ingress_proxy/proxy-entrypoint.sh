#!/bin/sh
# Render a private token-bearing configuration and fail closed without diagnostics.
set -eu
# Report a fixed failure without printing token-bearing configuration or diagnostics.
fail() {
    echo 'proxy authentication configuration failed' >&2
    exit 1
}
case "${SANDBOX_PROXY_AUTH_VERSION:-}" in
    1)
        SANDBOX_ACCESS_TOKEN=${SANDBOX_ACCESS_TOKEN:-}
        [ "${#SANDBOX_ACCESS_TOKEN}" = 43 ] || fail
        case "$SANDBOX_ACCESS_TOKEN" in *[!A-Za-z0-9_-]*|'') fail ;; esac
        PROXY_AUTH_RULES="default 0; \"~^(?i:Bearer) ${SANDBOX_ACCESS_TOKEN}$\" 1;"
        ;;
    disabled-v1)
        [ -z "${SANDBOX_ACCESS_TOKEN+x}" ] || fail
        PROXY_AUTH_RULES='default 1;'
        ;;
    *) fail ;;
esac
unset SANDBOX_ACCESS_TOKEN
export PROXY_AUTH_RULES
umask 077
config_dir=$(mktemp -d /tmp/proxy-auth.XXXXXX) || fail
chmod 700 "$config_dir" || fail
config="$config_dir/nginx.conf"
envsubst '${PROXY_AUTH_RULES}' < /etc/nginx/proxy.conf.template > "$config" 2>/dev/null || fail
chmod 600 "$config" || fail
unset PROXY_AUTH_RULES
nginx -t -q -c "$config" >/dev/null 2>&1 || fail
exec nginx -c "$config" -g 'daemon off;'
