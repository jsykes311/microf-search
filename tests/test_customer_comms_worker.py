import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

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
