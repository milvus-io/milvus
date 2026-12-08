# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
"""Trace only a dedicated test bucket; never persist headers or response bodies."""
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import re
import threading
import time
from urllib.parse import urlsplit


def summarize_phase(phase, requests, components, bucket):
    """Attribute successful range GETs to one clock interval and physical component."""
    selected = []
    for event in requests:
        if event['method'] != 'GET' or event['path'] != f"/{bucket}/{phase['object_key']}":
            continue
        start, end = event['start_ns'], event['end_ns']
        if start >= phase['end_ns'] or end <= phase['start_ns']:
            continue
        if not (phase['start_ns'] <= start < end <= phase['end_ns'] and
                start <= event['upstream_start_ns'] < event['upstream_end_ns'] <= end):
            raise ValueError('request interval is incomplete or crosses a phase boundary')
        match = re.fullmatch(r'bytes=(\d+)-(\d+)', event['range'])
        if event['status'] != 206 or not match:
            raise ValueError('expected a successful range GET')
        first, last = map(int, match.groups())
        if last < first or event['bytes'] != last - first + 1:
            raise ValueError('range and response length disagree')
        owners = [name for name, (offset, size) in components.items()
                  if offset <= first <= last < offset + size]
        if len(owners) != 1:
            raise ValueError('range must belong to exactly one component')
        selected.append(dict(event, component=owners[0]))
    selected.sort(key=lambda event: event['start_ns'])

    def peak(start_key, end_key):
        points = [(event[key], delta) for event in selected
                  for key, delta in ((start_key, 1), (end_key, -1))]
        active = maximum = 0
        for _, delta in sorted(points):  # Ends precede starts at the same instant.
            active += delta
            maximum = max(maximum, active)
        return maximum

    return dict(reads=len(selected), bytes=sum(event['bytes'] for event in selected),
                max_inflight=peak('start_ns', 'end_ns'),
                max_upstream_inflight=peak('upstream_start_ns', 'upstream_end_ns'),
                requests=selected)


@contextmanager
def trace_proxy(bucket, upstream_port, delay_ms=0):
    """Forward reads to loopback only; drain handlers before returning their trace."""
    if not re.fullmatch(r'avocet-[a-z0-9-]+', bucket) or not 0 <= delay_ms <= 1000:
        raise ValueError('expected a dedicated avocet bucket and 0..1000 ms delay')
    events = []
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            start = time.monotonic_ns()
            path = urlsplit(self.path)
            authority = f'127.0.0.1:{self.server.server_port}'
            local_target = (not path.scheme and not path.netloc) or (
                path.scheme == 'http' and path.netloc == authority)
            if (self.command not in ('GET', 'HEAD') or not local_target or path.fragment or
                    not (path.path == '/' + bucket or path.path.startswith('/' + bucket + '/'))):
                self.send_response(403)
                self.send_header('Content-Length', '0')
                self.end_headers()
                return
            event = dict(method=self.command, path=path.path,
                         range=self.headers.get('Range', ''), start_ns=start,
                         status=502, bytes=0)
            connection = http.client.HTTPConnection('127.0.0.1', upstream_port, timeout=30)
            headers_sent = False
            recorded = False

            def record():
                nonlocal recorded
                # End before forwarding the last chunk, so the client cannot leave its phase first.
                event['end_ns'] = event['upstream_end_ns'] = time.monotonic_ns()
                with lock:
                    events.append(dict(event))
                recorded = True

            try:
                if self.command == 'GET':
                    time.sleep(delay_ms / 1000)
                event['upstream_start_ns'] = time.monotonic_ns()
                # Preserve Host and signed headers; never persist them.
                target = path.path + ('?' + path.query if path.query else '')
                connection.request(self.command, target, headers=dict(self.headers))
                response = connection.getresponse()
                event['status'] = response.status
                length = int(response.getheader('Content-Length'))
                remaining = length if self.command == 'GET' else 0
                if not remaining:
                    record()
                self.send_response(response.status)
                for name, value in response.getheaders():
                    if name.lower() not in ('connection', 'transfer-encoding', 'server', 'date'):
                        self.send_header(name, value)
                self.end_headers()
                headers_sent = True
                while remaining:
                    chunk = response.read(min(65536, remaining))
                    if not chunk:
                        break
                    event['bytes'] += len(chunk)
                    remaining -= len(chunk)
                    if not remaining:
                        record()
                    self.wfile.write(chunk)
            except (OSError, http.client.HTTPException, ValueError, TypeError):
                if not headers_sent:
                    self.send_response(502)
                    self.send_header('Content-Length', '0')
                    self.end_headers()
            finally:
                if not recorded:
                    record()
                connection.close()

        do_HEAD = do_PUT = do_POST = do_DELETE = do_PATCH = do_GET

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.daemon_threads = False  # server_close joins every owned request handler.
    worker = threading.Thread(target=server.serve_forever)
    worker.start()
    try:
        yield f'127.0.0.1:{server.server_port}', events
    finally:
        server.shutdown()
        server.server_close()
        worker.join()
