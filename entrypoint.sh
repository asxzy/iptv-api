#!/bin/sh
set -e

# Lifecycle contract:
#   * nginx, the update pipeline (main.py) and the web service (gunicorn) all
#     run as children of this script, which stays PID 1 so it can trap
#     container stop signals for the whole lifetime of the container.
#   * main.py is a long-running scheduler by default (update_interval), so the
#     service must come up alongside it, not after it -- otherwise the result
#     pages would never be served.
#   * On TERM/INT/QUIT the signal is forwarded to all children; the pipeline
#     gets a bounded grace period to checkpoint its durable state before it is
#     killed, then gunicorn and nginx are shut down.  A second signal
#     escalates to an immediate KILL of every child.
#   * When gunicorn exits on its own the container exits with its status
#     (other children are stopped first) -- matching the old `exec gunicorn`
#     behaviour of the container ending with the service.
#
# The template/conf paths are overridable so tests can drive a copy of this
# script without touching /etc/nginx.
APP_WORKDIR="${APP_WORKDIR:-/iptv-api}"
CONFIG_TEMPLATE_DIR="${CONFIG_TEMPLATE_DIR:-/iptv-api-config}"
NGINX_CONF_TEMPLATE="${NGINX_CONF_TEMPLATE:-/etc/nginx/nginx.conf.template}"
NGINX_CONF_PATH="${NGINX_CONF_PATH:-/etc/nginx/nginx.conf}"

for file in "$CONFIG_TEMPLATE_DIR"/*; do
  [ -e "$file" ] || continue
  filename=$(basename "$file")
  target_file="$APP_WORKDIR/config/$filename"
  if [ ! -e "$target_file" ]; then
    cp -r "$file" "$target_file"
  fi
done

. "$APP_WORKDIR/.venv/bin/activate"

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
    "$NGINX_CONF_TEMPLATE" > "$NGINX_CONF_PATH"

MAIN_PID=""
NGINX_PID=""
GUNICORN_PID=""
SHUTDOWN_REQUESTED=0
SHUTDOWN_STATUS=143
# main.py's lifecycle drain_timeout defaults to 10s; give the pipeline a
# larger shell grace window (20s) so the application's own bounded graceful
# shutdown/checkpoint completes before this supervisor escalates to KILL.
SHUTDOWN_GRACE_SECONDS="${SHUTDOWN_GRACE_SECONDS:-20}"
case "$SHUTDOWN_GRACE_SECONDS" in
  ''|*[!0-9]*) SHUTDOWN_GRACE_SECONDS=20 ;;
esac

# Busybox sleep may reject fractional values; pick a tick size that works so
# the grace period stays bounded in seconds either way.
if sleep 0.1 2>/dev/null; then
  SLEEP_TICK=0.1
  GRACE_TICKS=$((SHUTDOWN_GRACE_SECONDS * 10))
else
  SLEEP_TICK=1
  GRACE_TICKS=$SHUTDOWN_GRACE_SECONDS
fi

# Wait for one child to exit after a stop signal, bounded by the grace
# period, then KILL it if it is still alive and reap it.  When `signaled` is
# 0 (e.g. the service exited by itself) a TERM is sent first.  `wait`/`kill`
# failures must never abort the script (`set -e`), hence the guards.
reap_child() {
  pid="$1"
  label="$2"
  signaled="$3"
  [ -n "$pid" ] || return 0
  if [ "$signaled" -eq 0 ] && kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
  fi
  ticks=0
  while kill -0 "$pid" 2>/dev/null && [ "$ticks" -lt "$GRACE_TICKS" ]; do
    sleep "$SLEEP_TICK" 2>/dev/null || true
    ticks=$((ticks + 1))
  done
  if kill -0 "$pid" 2>/dev/null; then
    echo "$label did not exit within ${SHUTDOWN_GRACE_SECONDS}s: killing it" >&2
    kill -KILL "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
}

# Stop all children in order: pipeline first (it may still checkpoint), then
# the web service, then nginx.  When a shutdown signal was trapped the
# children were already sent TERM once, so do not send a second TERM (that
# would look like the force escalation to the application's own handler).
stop_children() {
  signaled=0
  if [ "$SHUTDOWN_REQUESTED" -ne 0 ]; then
    signaled=1
  fi
  reap_child "$MAIN_PID" "Update pipeline" "$signaled"
  MAIN_PID=""
  reap_child "$GUNICORN_PID" "Service" "$signaled"
  GUNICORN_PID=""
  reap_child "$NGINX_PID" "Nginx" "$signaled"
  NGINX_PID=""
}

force_children() {
  for pid in "$MAIN_PID" "$GUNICORN_PID" "$NGINX_PID"; do
    [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null || true
  done
}

on_signal() {
  if [ "$SHUTDOWN_REQUESTED" -eq 0 ]; then
    SHUTDOWN_REQUESTED=1
    echo "Received stop signal: forwarding TERM to pipeline and service" >&2
    for pid in "$MAIN_PID" "$GUNICORN_PID" "$NGINX_PID"; do
      [ -n "$pid" ] && kill -TERM "$pid" 2>/dev/null || true
    done
  else
    echo "Received stop signal again: killing all children" >&2
    force_children
  fi
}

trap on_signal TERM INT QUIT

# A stop signal can arrive before a child's PID has been assigned (so the
# trap could not forward TERM to it) or even before it was spawned.  Each
# start site re-checks and sends TERM once to the just-spawned child before
# reaping, so it still shuts down gracefully instead of waiting for KILL.
nginx -g 'daemon off;' &
NGINX_PID=$!

if [ "$SHUTDOWN_REQUESTED" -ne 0 ]; then
  kill -TERM "$NGINX_PID" 2>/dev/null || true
  stop_children
  exit "$SHUTDOWN_STATUS"
fi

python -u "$APP_WORKDIR/main.py" &
MAIN_PID=$!

if [ "$SHUTDOWN_REQUESTED" -ne 0 ]; then
  kill -TERM "$MAIN_PID" 2>/dev/null || true
  stop_children
  exit "$SHUTDOWN_STATUS"
fi

# gthread with one worker and several threads: /proxy and /hls_proxy block on
# upstream I/O (a dead playlist source holds its thread for the full
# proxy_timeout -- 30s -- and a waiting RTMP stream polls for up to
# HLS_WAIT_TIMEOUT). The default sync worker has no concurrency, so a single
# blocked request stalls every other route for the whole wait. Threads let those
# waits overlap while keeping one process, so the in-process singletons (config,
# ad-filter cache) stay shared and consistent. Thread-level work is I/O-bound;
# 16 threads leave room for several dead sources to hang at once. CPU-heavy
# routes are guarded by the existing locks (STREAMS_LOCK, file_watch._lock).
python -u -m gunicorn service.app:app -b 127.0.0.1:$APP_PORT \
    --workers=1 --worker-class=gthread --threads=16 --timeout=1000 &
GUNICORN_PID=$!

if [ "$SHUTDOWN_REQUESTED" -ne 0 ]; then
  kill -TERM "$GUNICORN_PID" 2>/dev/null || true
  stop_children
  exit "$SHUTDOWN_STATUS"
fi

# Supervise the service.  Polling keeps signals responsive between ticks; a
# trapped signal sets SHUTDOWN_REQUESTED and forwards TERM to the children.
while kill -0 "$GUNICORN_PID" 2>/dev/null; do
  if [ "$SHUTDOWN_REQUESTED" -ne 0 ]; then
    break
  fi
  sleep "$SLEEP_TICK" 2>/dev/null || true
done

if [ "$SHUTDOWN_REQUESTED" -ne 0 ]; then
  stop_children
  exit "$SHUTDOWN_STATUS"
fi

# gunicorn exited by itself: propagate its status after stopping the rest.
GUNICORN_STATUS=0
wait "$GUNICORN_PID" || GUNICORN_STATUS=$?
GUNICORN_PID=""
stop_children
exit "$GUNICORN_STATUS"
