import unittest

import httpx

from customer_comms import sendgrid_payload
from customer_comms_sendgrid import submit


class SendGridTests(unittest.IsolatedAsyncioTestCase):
    def payload(self):
        return sendgrid_payload("sender@example.com",
            {"subject": "Sample", "text": "Sample", "html": "<p>Sample</p>"},
            [{"email": "sandbox@example.com", "message_id": "synthetic"}])

    async def test_sandbox_uses_fixed_endpoint(self):
        async def handle(request):
            self.assertEqual(str(request.url), "https://api.sendgrid.com/v3/mail/send")
            import json
            body = json.loads(request.content)
            self.assertIs(body["mail_settings"]["sandbox_mode"]["enable"], True)
            return httpx.Response(200)
        self.assertEqual(await submit(self.payload(), "test-key",
            transport=httpx.MockTransport(handle)), (200, 0))

    async def test_live_requires_explicit_enable_before_network(self):
        p = self.payload()
        p["mail_settings"]["sandbox_mode"]["enable"] = False
        async def fail(_):
            self.fail("Unexpected network request")
        with self.assertRaises(ValueError):
            await submit(p, "test-key", transport=httpx.MockTransport(fail))

    async def test_timeout_is_uncertain(self):
        async def timeout(_):
            raise httpx.ReadTimeout("Synthetic timeout")
        self.assertEqual(await submit(self.payload(), "test-key",
            transport=httpx.MockTransport(timeout)), (None, 0))
