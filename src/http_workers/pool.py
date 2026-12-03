from __future__ import annotations

import asyncio
from copy import copy
from typing import Any

import httpx


class HttpWorkerPool:
    """Run HTTP requests concurrently through a bounded asyncio queue."""

    def __init__(
        self,
        worker_count: int = 4,
        max_queue_size: int = 100,
        *,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        if worker_count < 1:
            raise ValueError("worker_count must be positive")
        if max_queue_size < 1:
            raise ValueError("max_queue_size must be positive")

        self._worker_count = worker_count
        self._queue: asyncio.Queue[
            tuple[str, str, dict[str, Any], asyncio.Future[httpx.Response]] | None
        ] = asyncio.Queue(maxsize=max_queue_size)
        self._client = client
        self._owns_client = client is None
        self._workers: list[asyncio.Task[None]] = []
        self._lifecycle_lock = asyncio.Lock()
        self._started = False
        self._stopping = False

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._started:
                raise RuntimeError("worker pool is already started")

            if self._client is None:
                self._client = httpx.AsyncClient()

            self._stopping = False
            self._started = True
            self._workers = [
                asyncio.create_task(self._worker(), name=f"http-worker-{index}")
                for index in range(self._worker_count)
            ]

    async def submit(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        future: asyncio.Future[httpx.Response] = asyncio.get_running_loop().create_future()
        async with self._lifecycle_lock:
            if not self._started or self._stopping:
                raise RuntimeError("worker pool is not accepting requests")
            await self._queue.put((method, url, kwargs, future))
        return await future

    async def stop(self) -> None:
        async with self._lifecycle_lock:
            if not self._started:
                return

            self._stopping = True
            await self._queue.join()
            for _ in self._workers:
                await self._queue.put(None)
            await asyncio.gather(*self._workers)
            self._workers.clear()

            if self._owns_client and self._client is not None:
                await self._client.aclose()
                self._client = None

            self._started = False

    async def __aenter__(self) -> HttpWorkerPool:
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.stop()

    async def _worker(self) -> None:
        while True:
            job = await self._queue.get()
            try:
                if job is None:
                    return

                method, url, kwargs, future = job
                if future.cancelled():
                    continue

                try:
                    if self._client is None:
                        raise RuntimeError("HTTP client is not available")
                    response = await self._client.request(method, url, **kwargs)
                except Exception as error:
                    if not future.done():
                        # Keep traceback mutation in the caller away from the worker exception.
                        future.set_exception(copy(error))
                else:
                    if not future.done():
                        future.set_result(response)
            finally:
                self._queue.task_done()
