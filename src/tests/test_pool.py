import asyncio
import unittest

import httpx

from http_workers import HttpWorkerPool


class TestHttpWorkerPool(unittest.IsolatedAsyncioTestCase):
    async def test_workers_process_requests_with_shared_async_client(self):
        requests: list[str] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request.url.path)
            return httpx.Response(200, json={"path": request.url.path})

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        async with HttpWorkerPool(worker_count=2, client=client) as workers:
            responses = await asyncio.gather(
                workers.submit("GET", "https://service.test/one"),
                workers.submit("POST", "https://service.test/two", json={"value": 2}),
            )

        self.assertCountEqual(requests, ["/one", "/two"])
        self.assertEqual([response.status_code for response in responses], [200, 200])
        self.assertEqual(responses[1].json(), {"path": "/two"})
        await client.aclose()

    async def test_request_errors_are_returned_to_submitter(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("offline", request=request)

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        async with HttpWorkerPool(client=client) as workers:
            with self.assertRaisesRegex(httpx.ConnectError, "offline"):
                await workers.submit("GET", "https://service.test/")
        await client.aclose()

    async def test_pool_rejects_requests_outside_lifecycle(self):
        workers = HttpWorkerPool()
        with self.assertRaises(RuntimeError):
            await workers.submit("GET", "https://service.test/")

        await workers.start()
        await workers.stop()
        with self.assertRaises(RuntimeError):
            await workers.submit("GET", "https://service.test/")

    def test_pool_requires_positive_limits(self):
        with self.assertRaises(ValueError):
            HttpWorkerPool(worker_count=0)
        with self.assertRaises(ValueError):
            HttpWorkerPool(max_queue_size=0)
