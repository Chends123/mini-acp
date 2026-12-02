#!/bin/sh
set -eu

ns="$(awk '/^nameserver[[:space:]]+/ { print $2; exit }' /etc/resolv.conf 2>/dev/null || true)"
if [ -z "${ns}" ]; then
  ns="127.0.0.11"
fi
case "${ns}" in
  *:*) ns="[${ns}]" ;;
esac

sed -i "s|__NGINX_RESOLVER__|${ns}|g" /etc/nginx/conf.d/default.conf
