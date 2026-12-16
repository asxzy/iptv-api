#!/bin/sh
set -e

for file in /iptv-api-config/*; do
  filename=$(basename "$file")
  target_file="$APP_WORKDIR/config/$filename"
  if [ ! -e "$target_file" ]; then
    cp -r "$file" "$target_file"
  fi
done

. $APP_WORKDIR/.venv/bin/activate

: "${APP_PORT:=$APP_PORT}"
: "${NGINX_HTTP_PORT:=$NGINX_HTTP_PORT}"
: "${NGINX_RTMP_PORT:=$NGINX_RTMP_PORT}"

if [ -f /proc/net/if_inet6 ]; then
  IPV6_HTTP_LISTEN="listen [::]:${NGINX_HTTP_PORT};"
else
  IPV6_HTTP_LISTEN=""
fi

sed -e "s/\${APP_PORT}/${APP_PORT}/g" \
    -e "s/\${NGINX_HTTP_PORT}/${NGINX_HTTP_PORT}/g" \
    -e "s/\${NGINX_RTMP_PORT}/${NGINX_RTMP_PORT}/g" \
    -e "s|\${IPV6_HTTP_LISTEN}|${IPV6_HTTP_LISTEN}|g" \
    /etc/nginx/nginx.conf.template > /etc/nginx/nginx.conf

nginx -g 'daemon off;' &

python -u $APP_WORKDIR/main.py &

# gthread with one worker and several threads: /proxy and /hls_proxy block on
# upstream I/O (a dead playlist source holds its thread for the full
# proxy_timeout -- 30s -- and a waiting RTMP stream polls for up to
# HLS_WAIT_TIMEOUT). The default sync worker has no concurrency, so a single
# blocked request stalls every other route for the whole wait. Threads let those
# waits overlap while keeping one process, so the in-process singletons (config,
# ad-filter cache) stay shared and consistent. Thread-level work is I/O-bound;
# 16 threads leave room for several dead sources to hang at once. CPU-heavy
# routes are guarded by the existing locks (STREAMS_LOCK, file_watch._lock).
exec python -u -m gunicorn service.app:app -b 127.0.0.1:$APP_PORT \
    --workers=1 --worker-class=gthread --threads=16 --timeout=1000
