# Customer Communications branch review

- `/customer-communications` saves one private working draft per authorized user. Start from the sample layout or add heading, text, image, button, and divider blocks. Drag the handle to reorder, or use the move buttons. The visual builder generates email HTML and plain text; editing plain text manually keeps that version independent. Editing HTML directly switches the draft to source mode. Save persists the visual layout, editor fields, privacy variants, and duplicate selections. The mapped CSV review is saved separately. Importing a new audience resets assignments and duplicate decisions.
- Upload the original CSV, then match email, account identifier, preference, and form type using dropdowns populated from the file. Confirm suggested headers and classify the actual preference values shown with their counts. All values start as unknown and excluded; blank values remain excluded. The inspection step does not save the upload. Review duplicate groups and assign content separately by privacy type. Attachments are not supported; do not approve a campaign that requires them.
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

## Retention and holds

The incoming CSV file itself is not saved by Moogle. The mapped customer rows, editor drafts, frozen reviews, recipient-level submission states, and correlated events are stored on the private disk. Do not rely on this feature for retention of the original export or any required notice artifact.

Before production, Microf compliance must approve the workspace and campaign retention windows and review any hold or preservation requirement. Set the windows explicitly on each run; the app does not schedule deletion. For privacy notices that require proof of notice content or recipient history, preserve the necessary evidence in Microf's approved restricted system before purging from Moogle.

- Start with `python -m customer_comms_retention --workspace-days DAYS --campaign-days DAYS`. The dry run returns counts only. The service ID must match.
- Only after review and confirmation that no hold applies, use the same command with `--apply --confirmed-no-hold` and set `CUSTOMER_COMMS_RETENTION_HOLD=0` for that authorized run. Default or any other value blocks deletion. Do not use this batch operation when a legal or operational hold applies; exclusion by case is not implemented.
- Expired workspaces are cleared. Finished campaigns and abandoned reviews are eligible, based on last action and delivery event age. Approved/paused campaigns, in-flight or uncertain submissions or tests, and rejected live submissions remain protected. Pre-migration workspace rows with unknown age are not guessed or expired.
- Archival removes the snapshot's sender, message bodies, audience, row-level records, internal test records, and provider event identifiers from the active database. It retains the campaign ID, snapshot digest, audit actions, aggregate submission counts and counts of provider events (not unique recipients). The digest continues to block restaging that exact snapshot. Archived campaigns cannot resume.
- Disk backups, snapshots, exported files, SendGrid-held data, and the original source export need their own access and retention controls. Database cleanup is not proof of erasure from backups or storage media.

## Uncertain submission runbook

1. Leave the campaign paused. Do not restage it or resend the affected rows. Export the restricted delivery report with the opaque message IDs and check the matching SendGrid events or authorized account activity. A timeout, an interrupted worker, or no matching event does not establish that a message was never sent.
2. Select **Apply verified SendGrid events**. A correlated signed event establishes that SendGrid handled the message; a bounce or drop is not delivery. The action changes only the submission state, never sends or requeues. Late verified events can still appear in the report after an unknown is closed.
3. If evidence is incomplete, keep the hold. After the authorized reviewer decides to close the remaining unknown submissions without resending, open an internal case, use its reference (e.g. `OPS-123`), and choose **Close remaining unknown sends without retry**. Only members of `CUSTOMER_COMMS_RECONCILIATION_ALLOWLIST` who own the campaign can close unknowns. Record the evidence and decision in the restricted case, not the app or logs.
4. Check the counts again. Resume requires a separate action and releases only never-submitted queued rows or explicitly rate-limited retries. Unknown closed rows remain excluded. Rejected live submissions remain blocked pending a separate operational decision.

## Webhook verification without email

Local tests sign representative SendGrid events with an ephemeral key and check raw-byte verification, tamper rejection, deduplication, message correlation and reconciliation. No real SendGrid call or email is needed.

For a provider-originated check later, use SendGrid's **Test Your Integration** against an approved HTTPS receiver with the mail worker and internal tests off. It sends example events, not emails. For a signature test, use a saved signed webhook configuration and its public key; an unsaved setup does not have the signing key yet. Do not repoint an existing live webhook or use a public request collector for Microf events. A SendGrid sample verifies reachability and signatures; it will not prove real message-ID correlation or delivery. No endpoint was exposed or changed during local verification.
