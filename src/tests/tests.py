import os
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from contracts.events import Event, EventCreate, EventOutbox
from core.async_lib.async_manager import AsyncManager
from core.async_lib.outbox.publisher import OutboxPublisher
from core.async_lib.processor.main import EventProcessor, RecoverableError
from core.backend import event_service, main as backend


def make_event(event_id="event-1"):
    return EventCreate(
        id=event_id,
        severity="error",
        type="client.error",
        timestamp=1700000000000,
        app_name="demo",
        endpoint_id="client-1",
    )


class TestWorkerQueue(unittest.IsolatedAsyncioTestCase):
    async def test_native_workers_process_and_drain_items(self):
        manager = AsyncManager(worker_count=2, max_queue_size=8)
        processed = []

        async def handler(item):
            processed.append(item)

        await manager.start(handler)
        for item in range(5):
            await manager.enqueue(item)
        await manager.stop()

        self.assertCountEqual(processed, range(5))
        self.assertTrue(manager.queue.empty())

    async def test_queue_rejects_work_outside_lifecycle(self):
        manager = AsyncManager()
        with self.assertRaises(RuntimeError):
            await manager.enqueue("early")

        await manager.start(AsyncMock())
        await manager.stop()
        with self.assertRaises(RuntimeError):
            await manager.enqueue("late")


class TestEventProcessor(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_event_is_not_sent(self):
        processor = EventProcessor()
        processor._insert_event = AsyncMock()

        await processor.handle({"id": "missing-fields"})

        processor._insert_event.assert_not_awaited()

    async def test_retries_then_returns_success(self):
        processor = EventProcessor(max_retries=3, retry_backoff_seconds=0.25)
        processor._insert_event = AsyncMock(side_effect=[RecoverableError("temporary"), None])
        event = {"id": "event-1", "app_name": "demo", "type": "error", "payload": {}}

        with patch("core.async_lib.processor.main.asyncio.sleep", new_callable=AsyncMock) as sleep:
            await processor.handle(event)

        self.assertEqual(processor._insert_event.await_count, 2)
        sleep.assert_awaited_once_with(0.25)

    async def test_exhausted_retries_return_failure_to_outbox(self):
        processor = EventProcessor(max_retries=2, retry_backoff_seconds=0)
        processor._insert_event = AsyncMock(side_effect=RecoverableError("backend offline"))
        event = {"id": "event-1", "app_name": "demo", "type": "error", "payload": {}}

        with self.assertRaisesRegex(RecoverableError, "backend offline"):
            await processor.handle(event)

        self.assertEqual(processor._insert_event.await_count, 2)

    async def test_http_request_uses_internal_token_and_payload(self):
        with patch.dict(os.environ, {"INTERNAL_TOKEN": "worker-secret"}):
            with patch("core.async_lib.processor.main.httpx.AsyncClient") as client_class:
                client = AsyncMock()
                client.__aenter__.return_value = client
                client.post.return_value = MagicMock()
                client_class.return_value = client
                processor = EventProcessor(backend_base_url="http://backend")
                event = {"id": "event-1", "app_name": "demo", "type": "error", "payload": {}}

                await processor._insert_event(event)

        args, kwargs = client.post.call_args
        self.assertEqual(args[0], "/internal/pipeline/events")
        self.assertEqual(kwargs["json"]["payload"], event)
        self.assertEqual(kwargs["headers"], {"X-Internal-Token": "worker-secret"})


class TestOutbox(unittest.IsolatedAsyncioTestCase):
    def test_public_create_enqueues_without_persisting_event(self):
        db = MagicMock()
        db.get.return_value = None
        db.execute.return_value.scalars.return_value.first.return_value = None

        event = event_service.create_event(db, make_event("queued-event"))

        self.assertIsInstance(event, Event)
        added = [call.args[0] for call in db.add.call_args_list]
        self.assertEqual(len(added), 1)
        self.assertIsInstance(added[0], EventOutbox)
        self.assertEqual(added[0].event_id, "queued-event")
        self.assertEqual(added[0].status, "pending")
        self.assertEqual(added[0].payload["payload"]["id"], "queued-event")
        db.commit.assert_called_once()

    async def test_publisher_runs_claimed_work_on_native_worker(self):
        row = SimpleNamespace(
            id="outbox-1",
            event_id="event-1",
            payload={"id": "event-1"},
            attempts=1,
            status="processing",
            published_at=None,
            last_error="old",
        )
        session = MagicMock()
        session.get.return_value = row
        context = MagicMock()
        context.__enter__.return_value = session
        context.__exit__.return_value = None
        publisher = OutboxPublisher(AsyncMock())
        publisher.claim_pending = MagicMock(return_value=["outbox-1"])

        try:
            with patch("core.async_lib.outbox.publisher.Session", return_value=context):
                published = await publisher.publish_batch()
        finally:
            await publisher._manager.stop()

        self.assertEqual(published, 1)
        publisher.handler.assert_awaited_once_with({"id": "event-1"})
        self.assertEqual(row.status, "published")
        self.assertIsNotNone(row.published_at)
        self.assertIsNone(row.last_error)

    async def test_failed_delivery_is_recorded_on_outbox_row(self):
        row = SimpleNamespace(
            id="outbox-2",
            event_id="event-2",
            payload={"id": "event-2"},
            attempts=2,
            status="processing",
            published_at=None,
            last_error=None,
        )
        session = MagicMock()
        session.get.return_value = row
        context = MagicMock()
        context.__enter__.return_value = session
        context.__exit__.return_value = None
        publisher = OutboxPublisher(AsyncMock(side_effect=RuntimeError("offline")))
        publisher.claim_pending = MagicMock(return_value=["outbox-2"])

        try:
            with patch("core.async_lib.outbox.publisher.Session", return_value=context):
                published = await publisher.publish_batch()
        finally:
            await publisher._manager.stop()

        self.assertEqual(published, 0)
        self.assertEqual(row.status, "failed")
        self.assertEqual(row.last_error, "offline")


class TestBackend(unittest.TestCase):
    def test_health_and_internal_auth(self):
        self.assertEqual(backend.health(), {"status": "ok"})
        with patch.object(backend, "INTERNAL_TOKEN", "expected"):
            backend.require_internal_token("expected")
            with self.assertRaises(Exception):
                backend.require_internal_token("wrong")
