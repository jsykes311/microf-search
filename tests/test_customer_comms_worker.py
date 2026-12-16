import asyncio
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch
from fastapi import FastAPI
from fastapi.testclient import TestClient

from customer_comms_ui import install_customer_comms
from customer_comms_worker import run_worker


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_disabled_does_not_access_queue(self):
        queue = Mock()
        with self.assertRaises(ValueError):
            await run_worker(queue, 'test-key')
        self.assertEqual(queue.mock_calls, [])

    async def test_unknown_result_passed_to_queue_without_retry(self):
        with tempfile.TemporaryDirectory() as folder:
            queue = Mock(path=Path(folder) / 'test.sqlite')
            queue.claim.return_value = ('attempt', {'synthetic': True})
            with patch('customer_comms_worker.submit', AsyncMock(return_value=(None, 0))) as submit:
                with patch('customer_comms_worker.asyncio.sleep', side_effect=asyncio.CancelledError):
                    with self.assertRaises(asyncio.CancelledError):
                        await run_worker(queue, 'test-key', live_enabled=True)
            queue.recover_on_startup.assert_called_once()
            queue.finish.assert_called_once_with('attempt', None, 0)
            submit.assert_awaited_once()


class WorkerLifecycleTests(unittest.TestCase):
    def test_worker_requires_correct_render_service_and_explicit_switch(self):
        with tempfile.TemporaryDirectory() as directory:
            config = {"CUSTOMER_COMMS_ENABLED": "1", "RENDER_SERVICE_ID": "test",
                      "CUSTOMER_COMMS_SERVICE_ID": "test", "CUSTOMER_COMMS_DATA_DIR": directory,
                      "CUSTOMER_COMMS_ALLOWLIST": "test@example.com",
                      "CUSTOMER_COMMS_WEBHOOK_PUBLIC_KEY": "synthetic", "SENDGRID_API_KEY": "synthetic"}
            for overrides, expected in (({}, False), ({"CUSTOMER_COMMS_LIVE_WORKER_ENABLED": "1"}, True),
                                        ({"CUSTOMER_COMMS_LIVE_WORKER_ENABLED": "1",
                                          "CUSTOMER_COMMS_REVIEW_ONLY": "1"}, False),
                                        ({"CUSTOMER_COMMS_LIVE_WORKER_ENABLED": "1",
                                          "RENDER_SERVICE_ID": "wrong"}, False)):
                app = FastAPI()
                install_customer_comms(app, lambda _: None, True)
                started = threading.Event()
                with patch.dict(os.environ, config | overrides, clear=True), patch(
                        "customer_comms_ui.run_worker", AsyncMock(side_effect=lambda *a, **k: started.set())
                ) as worker, TestClient(app):
                    self.assertEqual(hasattr(app.state, "customer_comms_worker"), expected)
                    if expected:
                        self.assertTrue(started.wait(2))
                self.assertEqual(worker.await_count, int(expected))
