# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
import unittest
import http.client
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from s3_http_trace import summarize_phase, trace_proxy


class PhaseTraceTest(unittest.TestCase):
    def setUp(self):
        self.phase = dict(object_key='files/test/index.v3', start_ns=10, end_ns=100)
        self.components = {'dictionary': [0, 100], 'postings': [100, 100],
                           'positions': [200, 100]}
        self.bucket = 'avocet-test'

    def event(self, offset, start, end):
        return dict(method='GET', path='/avocet-test/files/test/index.v3',
                    range=f'bytes={offset}-{offset + 9}', status=206, bytes=10,
                    start_ns=start, end_ns=end, upstream_start_ns=start + 1,
                    upstream_end_ns=end)

    def summarize(self, events):
        return summarize_phase(self.phase, events, self.components, self.bucket)

    def test_overlapping_payloads_after_dictionary(self):
        events = [self.event(0, 11, 20), self.event(100, 21, 50),
                  self.event(200, 22, 49)]
        result = self.summarize(events)
        self.assertEqual((result['reads'], result['bytes'], result['max_inflight']), (3, 30, 2))
        self.assertEqual(result['max_upstream_inflight'], 2)
        self.assertEqual([x['component'] for x in result['requests']],
                         ['dictionary', 'postings', 'positions'])

    def test_proxy_overlap_does_not_imply_upstream_overlap(self):
        first, second = self.event(100, 11, 50), self.event(200, 12, 60)
        first['upstream_start_ns'] = 40
        second['upstream_start_ns'] = 51
        result = self.summarize([first, second])
        self.assertEqual((result['max_inflight'], result['max_upstream_inflight']), (2, 1))

    def test_adjacent_requests_are_not_concurrent(self):
        result = self.summarize([self.event(0, 11, 20), self.event(100, 20, 30)])
        self.assertEqual(result['max_inflight'], 1)

    def test_load_and_other_objects_do_not_count(self):
        old = self.event(0, 1, 9)
        other = self.event(0, 11, 19)
        other['path'] = '/avocet-other/files/test/index.v3'
        result = self.summarize([old, other])
        self.assertEqual((result['reads'], result['bytes'], result['max_inflight']), (0, 0, 0))

    def test_reject_incomplete_or_unattributable_measurements(self):
        for patch in ({'end_ns': 101}, {'status': 200}, {'bytes': 9},
                      {'range': 'bytes=99-108'}, {'range': 'bytes=0-'},
                      {'upstream_start_ns': 9}, {'end_ns': 11}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                event = self.event(0, 11, 20)
                event.update(patch)
                self.summarize([event])


class ProxyTest(unittest.TestCase):
    def setUp(self):
        self.headers = []
        headers = self.headers
        self.payload = [b'0123456789']
        payload = self.payload

        class Origin(BaseHTTPRequestHandler):
            def do_GET(self):
                headers.append(dict(self.headers))
                self.send_response(206)
                self.send_header('Content-Length', '10')
                self.end_headers()
                self.wfile.write(payload[0])

            def do_HEAD(self):
                self.send_response(200)
                self.send_header('Content-Length', '300')
                self.end_headers()

            def log_message(self, *args):
                pass

        self.origin = ThreadingHTTPServer(('127.0.0.1', 0), Origin)
        self.worker = threading.Thread(target=self.origin.serve_forever)
        self.worker.start()
        self.port = self.origin.server_port

    def tearDown(self):
        self.origin.shutdown()
        self.origin.server_close()
        self.worker.join()

    def request(self, endpoint, method, path):
        connection = http.client.HTTPConnection(endpoint, timeout=5)
        try:
            connection.request(method, path, headers={
                'Host': endpoint, 'Range': 'bytes=0-9',
                'Authorization': 'private-test-value'})
            response = connection.getresponse()
            return response.status, response.getheader('Content-Length'), response.read()
        finally:
            connection.close()

    def test_range_and_head_preserve_signed_host_and_lengths(self):
        with trace_proxy('avocet-test', self.port, delay_ms=20) as (endpoint, events):
            self.assertEqual(self.request(endpoint, 'GET', '/avocet-test/index.v3'),
                             (206, '10', b'0123456789'))
            self.assertEqual(self.request(endpoint, 'HEAD', '/avocet-test/index.v3'),
                             (200, '300', b''))
        self.assertEqual(self.headers[0]['Host'], endpoint)
        self.assertEqual(len(events), 2)
        self.assertEqual(events[0]['bytes'], 10)
        self.assertGreaterEqual(events[0]['upstream_start_ns'] - events[0]['start_ns'],
                                20_000_000)
        self.assertNotIn('private-test-value', str(events))
        self.assertNotIn('0123456789', str(events))

    def test_accepts_crt_absolute_target_only_for_this_endpoint(self):
        with trace_proxy('avocet-test', self.port) as (endpoint, events):
            self.assertEqual(self.request(endpoint, 'GET',
                                          f'http://{endpoint}/avocet-test/index.v3')[0], 206)
        self.assertEqual(events[0]['path'], '/avocet-test/index.v3')

    def test_refuses_other_buckets_and_mutation(self):
        with trace_proxy('avocet-test', self.port) as (endpoint, events):
            for method, path in [('GET', '/avocet-test-other/index.v3'),
                                 ('GET', 'http://elsewhere/avocet-test/index.v3'),
                                 ('PUT', '/avocet-test/index.v3'),
                                 ('DELETE', '/avocet-test/index.v3')]:
                self.assertEqual(self.request(endpoint, method, path)[0], 403)
        self.assertEqual(events, [])
        self.assertEqual(self.headers, [])

    def test_truncated_body_cannot_count_as_a_successful_read(self):
        self.payload[0] = b'01234'
        with trace_proxy('avocet-test', self.port) as (endpoint, events):
            with self.assertRaises(http.client.IncompleteRead):
                self.request(endpoint, 'GET', '/avocet-test/index.v3')
        self.assertEqual(events[0]['bytes'], 5)
        with self.assertRaises(ValueError):
            summarize_phase(dict(object_key='index.v3', start_ns=0, end_ns=10**30),
                            events, {'data': [0, 300]}, 'avocet-test')

    def test_observed_range_can_be_attributed(self):
        with trace_proxy('avocet-test', self.port) as (endpoint, events):
            self.request(endpoint, 'GET', '/avocet-test/index.v3')
        phase = dict(object_key='index.v3', start_ns=0, end_ns=10**30)
        self.assertEqual(summarize_phase(phase, events, {'data': [0, 300]},
                                         'avocet-test')['bytes'], 10)


if __name__ == '__main__':
    unittest.main()
