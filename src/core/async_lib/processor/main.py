from __future__ import annotations

import os
import asyncio
import httpx
from typing import Any
from loguru import logger

# Sanity checks in this frontier too...
from contracts.events import REQUIRED_EVENT_FIELDS


class EventProcessor:
    """
    Processor responsible for delivering events to the backend.

    This component follows a pattern similar to a real message queue:

    1. It tries to deliver the event immediately.
    2. If it fails, it retries a limited number of times.
     3. If the retry budget is exhausted, the failure is returned to the
         durable outbox publisher.

    The goal is to avoid losing messages that cannot be processed successfully
    while preserving enough context for troubleshooting.
    """

    def __init__(
        self,
        backend_base_url: str | None = None,
        max_retries: int = 3,
        retry_backoff_seconds: float | None = None,
    ):
        """
        Initialize the processor.

        Args:
            backend_base_url: Base URL of the HTTP backend.
            max_retries: Total delivery attempts before the outbox records failure.
        """
        self.backend_base_url = backend_base_url or os.getenv("BACKEND_BASE_URL", "http://backend:8000")
        self.max_retries = max(1, max_retries)
        self.retry_backoff_seconds = retry_backoff_seconds if retry_backoff_seconds is not None else float(
            os.getenv("RETRY_BACKOFF_SECONDS", "0.5")
        )
        self.internal_token = os.getenv("INTERNAL_TOKEN", "")

    async def handle(self, event: dict[str, Any]):
        """
        Main entry point for the processor.

        The business flow remains simple: if the event is invalid, it is skipped;
        if it is valid, it is attempted with retries. The outbox records a
        failure if delivery still fails.
        """
        if not self._validate_event(event):
            logger.bind(event_id=event.get("id"), app_name=event.get("app_name"), pipeline_stage="validation").warning(
                "Invalid event skipped"
            )
            return

        await self._process_with_retries(event)

    async def _process_with_retries(self, event: dict[str, Any]):
        """
        Attempt delivery before returning exhausted failures to the outbox.
        """
        for attempt in range(1, self.max_retries + 1):
            try:
                await self._insert_event(event)
                return
            except NonRecoverableError as exc:
                logger.bind(event_id=event.get("id"), app_name=event.get("app_name"), retry_count=attempt, pipeline_stage="processing").error(
                    "Non-recoverable event failure: {}", exc
                )
                raise
            except RecoverableError as exc:
                if attempt >= self.max_retries:
                    raise

                delay = min(self.retry_backoff_seconds * (2 ** (attempt - 1)), 60.0)
                logger.bind(event_id=event.get("id"), app_name=event.get("app_name"), retry_count=attempt, pipeline_stage="processing").warning(
                    "Recoverable event failure; retrying in {} seconds: {}", delay, exc
                )
                await asyncio.sleep(delay)

    async def _insert_event(self, event: dict[str, Any]):
        """
        Deliver an event through the internal backend endpoint.

        This method does not swallow the error locally so the calling layer can
        decide whether to retry or record the failed outbox item.
        """
        try:
            async with httpx.AsyncClient(base_url=self.backend_base_url, timeout=5.0) as client:
                payload = {
                    "id": event.get("id"),
                    "app_name": event.get("app_name", "unknown-app"),
                    "type": event.get("type", "unknown"),
                    "payload": event,
                    "severity": event.get("severity", "info"),
                    "timestamp": event.get("timestamp"),
                    "resource": event.get("resource"),
                    "referrer": event.get("referrer"),
                }
                response = await client.post(
                    "/internal/pipeline/events", json=payload, headers=self._internal_headers()
                )
                try:
                    response.raise_for_status()
                except httpx.HTTPStatusError as exc:
                    if 400 <= response.status_code < 500 and response.status_code not in {408, 429}:
                        raise NonRecoverableError(str(exc)) from exc
                    raise RecoverableError(str(exc)) from exc

        except Exception as exc:
            if isinstance(exc, (NonRecoverableError, RecoverableError)):
                raise
            raise RecoverableError(str(exc)) from exc

    def _internal_headers(self) -> dict[str, str]:
        return {"X-Internal-Token": self.internal_token} if self.internal_token else {}

    def _validate_event(self, event: dict[str, Any]) -> bool:
        """
        Validate that an event contains the minimum required fields.

        Args:
            event: Event data as a dictionary.

        Returns:
            True if the event is valid, False otherwise.
        """
        return all(field in event for field in REQUIRED_EVENT_FIELDS)


class RecoverableError(Exception):
    """A processing failure that may succeed on a later attempt."""


class NonRecoverableError(Exception):
    """A processing failure that should be persisted directly in the DLQ."""
