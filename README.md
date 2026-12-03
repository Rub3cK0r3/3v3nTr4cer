# 3v3nTr4cer

Small asynchronous HTTP worker pool. Submit a request; one of the workers sends
it through a shared `httpx.AsyncClient`. The queue is bounded, so producers
naturally wait when it is full.

## Install

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e .
```

## Use

```python
import asyncio

from http_workers import HttpWorkerPool


async def main():
    async with HttpWorkerPool(worker_count=4, max_queue_size=100) as workers:
        response = await workers.submit(
            "GET",
            "https://httpbin.org/get",
            params={"source": "worker"},
        )
        print(response.status_code, response.json())


asyncio.run(main())
```

`submit` returns the `httpx.Response`; request errors are raised to its caller.
The pool owns and closes its client unless an `httpx.AsyncClient` is passed to
the constructor. Call `stop()` or use the pool as an async context manager to
drain queued work and stop the workers.

## Tests

```bash
PYTHONPATH=src python -m unittest discover -s src/tests -v
```

## License

MIT. See [LICENSE](LICENSE).
