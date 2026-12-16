# Customer Communications branch review

- `/customer-communications` saves one private working draft per authorized user. Save persists the editor fields, privacy variants, and duplicate selections. The mapped CSV review is saved separately. Importing a new audience resets assignments and duplicate decisions.
- Map the original CSV's email, account identifier, opt-out, and privacy form type columns. Explicitly map the flag values, review duplicate groups, and assign content separately by privacy type. Unknown preferences and opt-outs are excluded. Attachments are not supported; do not approve a campaign that requires them.
- Stage an immutable review, then open it by campaign ID to inspect sender, recipients, and both message formats. Test one variant at a time using a configured Microf mailbox. A test with an uncertain outcome cannot be repeated automatically. Approval requires an accepted test for every staged variant and explicit confirmation of the same snapshot.
- Preview is sandboxed with scripts, external resources, and interaction disabled. It is not an Outlook/Gmail rendering check.
- The editor requires a signed Microsoft session, its own email allowlist, and a service ID match. It is off by default; do not enable it on both Render services.
- The SendGrid webhook path is `/webhook/customer-comms/sendgrid`. It validates the signature against the original bytes and a configured provider public key, then deduplicates by event ID. It persists only the correlated message ID, event metadata, and time.
- The delivery CSV at `/api/customer-communications/{campaign}/delivery.csv` separates API submission status from the latest delivery event. A blank delivery status is not proof of delivery or failure. The row number links the report back to the approved audience without including email addresses in the report.

Configuration names: `CUSTOMER_COMMS_ENABLED` (off by default), `CUSTOMER_COMMS_SERVICE_ID` (must match `RENDER_SERVICE_ID`), `CUSTOMER_COMMS_ALLOWLIST` (comma-separated), `CUSTOMER_COMMS_WEBHOOK_PUBLIC_KEY` (base64 DER public key), and `CUSTOMER_COMMS_DATA_DIR` (private directory on the intended service's persistent disk).

Additional configuration names: `CUSTOMER_COMMS_SENDER`, `CUSTOMER_COMMS_INTERNAL_TEST_ENABLED` (off by default), and `CUSTOMER_COMMS_TEST_ALLOWLIST`. Mutations require the origin configured in `RENDER_EXTERNAL_URL`.

- The worker runs only on the configured service, with `CUSTOMER_COMMS_LIVE_WORKER_ENABLED=1`, a SendGrid key, and a configured webhook public key. Leave it off for review. The disk lock prevents concurrent worker instances; on restart interrupted sends become uncertain and are not retried. Provider throttling is persisted on disk.
- Pause prevents new batch claims but does not recall an in-flight request. Resume is owner-only, applies to the same approved snapshot, and fails closed if there are in-flight, rejected, or uncertain submissions. Keep those campaigns paused pending reconciliation; do not reset their queue or restage to retry.
- The opt-in browser smoke test (`PYTHONPATH=. python tests/browser_customer_comms.py`, with Playwright and Chrome installed) uses a loopback fixture, temporary storage, and a mocked transport. It never starts the production app or enables the live worker.

Still pending before production: retention rules for customer data, a reconciliation procedure for held submissions, and real provider webhook verification. Do not enable live sending or use customer data during branch review.
