#!/usr/bin/env bash
set -euo pipefail

COUNT_PER_PROTOCOL="${COUNT_PER_PROTOCOL:-100000}"
MINIKUBE_IP="${MINIKUBE_IP:-$(minikube ip)}"
NODE_PORT="${NODE_PORT:-30900}"
RUN_ID="stress-$(date +%Y%m%d%H%M%S)"
EXPECTED_TOTAL=$((COUNT_PER_PROTOCOL * 3))

kubectl_cmd() {
  if command -v kubectl >/dev/null 2>&1; then
    kubectl "$@"
  else
    minikube kubectl -- "$@"
  fi
}

echo "Run ID: ${RUN_ID}"
echo "Target: ${MINIKUBE_IP}:${NODE_PORT}"
echo "Sending ${COUNT_PER_PROTOCOL} messages per protocol (HTTP/MQTT/RAW)"

python3 - <<'PY' "$MINIKUBE_IP" "$NODE_PORT" "$COUNT_PER_PROTOCOL" "$RUN_ID"
import concurrent.futures
import errno
import socket
import struct
import sys
import time

host = sys.argv[1]
port = int(sys.argv[2])
count = int(sys.argv[3])
run_id = sys.argv[4]
max_retries = 8


def _is_retryable(exc: OSError) -> bool:
    return exc.errno in {errno.EADDRNOTAVAIL, errno.EADDRINUSE, errno.ECONNREFUSED, errno.ECONNRESET, errno.ETIMEDOUT}


def _create_connection_with_retry() -> socket.socket:
    last_error = None
    for attempt in range(max_retries):
        try:
            return socket.create_connection((host, port), timeout=5)
        except OSError as exc:
            last_error = exc
            if not _is_retryable(exc):
                raise
            time.sleep(min(0.05 * (2 ** attempt), 1.0))
    if last_error is not None:
        raise last_error
    raise RuntimeError("failed to create connection")


def send_raw_bulk() -> None:
    with _create_connection_with_retry() as s:
        for i in range(count):
            payload = f"{run_id}-raw-{i:05d}\n".encode("utf-8")
            s.sendall(payload)
            if i % 1000 == 0 and i > 0:
                print(f"RAW sent: {i}")


def _http_worker(start: int, end: int) -> None:
    conn = _create_connection_with_retry()
    with conn:
        i = start
        while i < end:
            body = f"{run_id}-http-{i:05d}".encode("utf-8")
            request = (
                b"POST /ingress HTTP/1.1\r\n"
                + f"Host: {host}:{port}\r\n".encode("ascii")
                + b"Content-Type: text/plain\r\n"
                + f"Content-Length: {len(body)}\r\n".encode("ascii")
                + b"Connection: keep-alive\r\n\r\n"
                + body
            )
            try:
                conn.sendall(request)
                conn.recv(128)
                i += 1
                if i % 1000 == 0:
                    print(f"HTTP sent: {i}")
            except OSError:
                conn.close()
                conn = _create_connection_with_retry()


def send_http_bulk() -> None:
    conn_count = 8
    batch_size = (count + conn_count - 1) // conn_count
    with concurrent.futures.ThreadPoolExecutor(max_workers=conn_count) as executor:
        futures = []
        for c in range(conn_count):
            batch_start = c * batch_size
            batch_end = min(batch_start + batch_size, count)
            if batch_start >= count:
                break
            futures.append(executor.submit(_http_worker, batch_start, batch_end))
        for future in concurrent.futures.as_completed(futures):
            future.result()


def _mqtt_encode_remaining_length(value: int) -> bytes:
    out = bytearray()
    while True:
        encoded = value % 128
        value //= 128
        if value > 0:
            encoded |= 0x80
        out.append(encoded)
        if value == 0:
            break
    return bytes(out)


def send_mqtt_bulk() -> None:
    client_id = f"c-{run_id}".encode("utf-8")
    variable_header = b"\x00\x04MQTT" + b"\x04" + b"\x02" + b"\x00\x3C"
    payload_connect = struct.pack("!H", len(client_id)) + client_id
    connect_packet = b"\x10" + _mqtt_encode_remaining_length(len(variable_header) + len(payload_connect)) + variable_header + payload_connect

    topic = b"ingress/raw"
    with _create_connection_with_retry() as s:
        s.sendall(connect_packet)
        s.recv(8)
        for i in range(count):
            msg = f"{run_id}-mqtt-{i:05d}".encode("utf-8")
            variable_header_publish = struct.pack("!H", len(topic)) + topic
            publish_packet = b"\x30" + _mqtt_encode_remaining_length(len(variable_header_publish) + len(msg)) + variable_header_publish + msg
            s.sendall(publish_packet)
            if i % 1000 == 0 and i > 0:
                print(f"MQTT sent: {i}")


send_raw_bulk()
send_mqtt_bulk()
send_http_bulk()

print("All payloads sent")
PY

echo "Waiting stream-processing consume and persist"
sleep 30

echo "Querying OceanBase for inserted payload counts"
QUERY_RESULT="$(kubectl_cmd run mysql-client-check \
  --namespace data-pipeline \
  --image=mysql:8.4 \
  --restart=Never \
  --rm -i --command -- \
  mysql -h oceanbase -P 2881 -uroot -Nse \
  \"SELECT \
      SUM(payload LIKE '${RUN_ID}-raw-%') AS raw_count, \
      SUM(payload LIKE '${RUN_ID}-http-%') AS http_count, \
      SUM(payload LIKE '${RUN_ID}-mqtt-%') AS mqtt_count, \
      SUM(payload LIKE '${RUN_ID}-%') AS total_count \
    FROM test.processed_data\" 2>/dev/null | tr -d '\r')"

IFS=$'\t ' read -r RAW_COUNT HTTP_COUNT MQTT_COUNT TOTAL_COUNT <<< "$QUERY_RESULT"

RAW_COUNT="${RAW_COUNT:-0}"
HTTP_COUNT="${HTTP_COUNT:-0}"
MQTT_COUNT="${MQTT_COUNT:-0}"
TOTAL_COUNT="${TOTAL_COUNT:-0}"

echo "RAW count:  ${RAW_COUNT}/${COUNT_PER_PROTOCOL}"
echo "HTTP count: ${HTTP_COUNT}/${COUNT_PER_PROTOCOL}"
echo "MQTT count: ${MQTT_COUNT}/${COUNT_PER_PROTOCOL}"
echo "TOTAL:      ${TOTAL_COUNT}/${EXPECTED_TOTAL}"

if [[ "$RAW_COUNT" -eq "$COUNT_PER_PROTOCOL" && "$HTTP_COUNT" -eq "$COUNT_PER_PROTOCOL" && "$MQTT_COUNT" -eq "$COUNT_PER_PROTOCOL" && "$TOTAL_COUNT" -eq "$EXPECTED_TOTAL" ]]; then
  echo "SUCCESS: all protocol payloads persisted"
else
  echo "FAILED: persisted counts do not match expectation"
  exit 1
fi
