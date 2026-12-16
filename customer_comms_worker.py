"""Single-disk worker loop; the application must opt in explicitly."""

import asyncio
import fcntl
import os

from customer_comms_sendgrid import submit


async def run_worker(queue, key, *, live_enabled=False, transport=None):
    if live_enabled is not True or not key:
        raise ValueError("Customer Communications worker is disabled")
    fd = os.open(str(queue.path) + '.worker.lock',
                 os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        queue.recover_on_startup()
        while True:
            batch = queue.claim()
            if batch is not None:
                attempt, payload = batch
                status, delay = await submit(payload, key, live_enabled=True, transport=transport)
                queue.finish(attempt, status, delay)
                # The queue persists the provider cooldown across campaigns and restarts.
            await asyncio.sleep(2)
    finally:
        os.close(fd)
