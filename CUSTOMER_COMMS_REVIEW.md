# Customer Communications branch review

- `/customer-communications` is a draft-only editor. Use the starter layout or paste HTML, write a plain-text alternative (or generate a starting point from HTML), and review both formats. Drafts are currently page-local and are lost on reload.
- Preview is sandboxed with scripts, external resources, and interaction disabled. It is not an Outlook/Gmail rendering check.
- The editor requires a signed Microsoft session, its own email allowlist, and a service ID match. It is off by default; do not enable it on both Render services.
- The SendGrid webhook path is `/webhook/customer-comms/sendgrid`. It validates the signature against the original bytes and a configured provider public key, then deduplicates by event ID. It persists only the correlated message ID, event metadata, and time.
- The delivery CSV at `/api/customer-communications/{campaign}/delivery.csv` separates API submission status from the latest delivery event. A blank delivery status is not proof of delivery or failure. The row number links the report back to the approved audience without including email addresses in the report.

Configuration names: `CUSTOMER_COMMS_ENABLED` (off by default), `CUSTOMER_COMMS_SERVICE_ID` (must match `RENDER_SERVICE_ID`), `CUSTOMER_COMMS_ALLOWLIST` (comma-separated), `CUSTOMER_COMMS_WEBHOOK_PUBLIC_KEY` (base64 DER public key), and `CUSTOMER_COMMS_DATA_DIR` (private directory on the intended service's persistent disk).

Still pending: browser walkthrough; durable editor drafts, audience mapping/review screens, approval and worker wiring, internal-test UI, and real provider webhook verification. Do not enable live sending or use customer data during branch review.
