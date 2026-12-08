# Moogle notices

The /send-notices page uses Moogle's Microsoft sign-in. Its CSV intake, batch list, reports, and downloads require a signed session for an address in NOTICES_ALLOWED_EMAILS. The sync-token bypass used by other Moogle endpoints does not grant report visibility.

## Render configuration

Use the existing persistent disk and a single running Moogle service. Settings go in the service environment or secret files. Keep production credentials, templates, and consumer data out of Git.

| Setting | Value |
| --- | --- |
| NOTICES_ALLOWED_EMAILS | Renee Mitchell and Cher Shell's verified Microsoft sign-in addresses, comma-separated |
| NOTICES_ORIGIN | The exact HTTPS browser origin of the Moogle instance |
| NOTICES_DB | Optional. Defaults to /var/data/notices/batches.sqlite3 |
| NOTICES_REPORT_EMAIL_DAYS | Microf's approved address retention in days, a positive integer |
| NOTICES_TEMPLATES_PATH | Path to a Render secret file containing the two approved templates |
| AWS_REGION | Region of the SES identity, configuration set, and feedback queue |
| NOTICES_FROM | The exact SES-verified sender address |
| NOTICES_SES_IDENTITY | The same dedicated SES email-address identity |
| NOTICES_CONFIGURATION_SET | Dedicated SES configuration set |
| NOTICES_TOPIC_ARN | Private SNS topic receiving SES delivery and bounce events |
| NOTICES_SQS_URL | Private SQS queue subscribed to that SNS topic |
| NOTICES_SEND_ENABLED | Set to 1 after an internal end-to-end test. Any other value pauses new batches and the send queue. Feedback polling continues. |

The existing Azure tenant must be tenant-specific and SESSION_SECRET must be at least 32 characters. Use normal AWS credential discovery with a scoped runtime identity. The app needs ses:SendEmail, ses:GetAccount, ses:GetEmailIdentity, ses:GetConfigurationSetEventDestinations, and sqs:ReceiveMessage and sqs:DeleteMessage for its queue. Scope the grants to the sending identity, configuration set and queue where AWS supports resource scoping.

## SES feedback

- Confirm production access and secure a regional quota of at least 5,000 recipients per rolling 24 hours and at least 1 recipient per second. Request 10,000 if desired for headroom. Moogle itself reserves up to 5,000 attempts per rolling day and spaces requests at least one second apart.
- Verify the dedicated sending address and configure the sending domain with DKIM. Turn off email feedback forwarding for the dedicated address and clear any legacy identity-level SNS feedback destinations. Keep Virtual Deliverability Manager off in the SES account used for the feature.
- Configure one enabled SNS destination in the SES configuration set with SEND, DELIVERY, BOUNCE, COMPLAINT, REJECT, and DELIVERY_DELAY. Use a private SNS topic and a private encrypted SQS queue. Limit SES publishing to the intended account and configuration-set source, and allow SNS to enqueue only from that topic. Enable encrypted transport and restrict queue reads to the Moogle runtime. Subscribe the queue with raw message delivery disabled. Use no email subscribers.
- Use a neutral approved subject and place any personalized copy in the body. Moogle sends plain text, with an opaque row ID as its only custom SES tag. Renee and Cher read delivery outcomes from Moogle. Authorized AWS infrastructure operators may have access to underlying event payloads, and SES necessarily processes the message at send time.

A Render secret file contains versioned plain-text templates in this shape. The sample is for an internal test only. Use both approved template types before a live pilot.

```json
{
  "pre-repossession": {
    "version": "internal-test",
    "subject": "Internal notice workflow test",
    "body": "Hi {{first_name}},\n\nThis is an internal test."
  }
}
```

## Pilot and operations

Use a separate test deployment or verified internal recipients plus the SES mailbox simulator. Submit a dummy CSV with email and optional first_name columns. Verify that a successful delivery and a simulated bounce appear in Moogle, that unauthorized users cannot reach the page or export, and that no bounce email arrives in Outlook. Confirm with AWS and Microf that the exact notice types can be sent through SES and approved for electronic delivery.

Each valid CSV row is a send, including repeated addresses. Use the final approved CSV as the send list. The browser never sends addresses to AWS directly. Moogle stores recipient rows and their outcomes on the Render disk and does not retain the original upload. First names are cleared after the attempt is resolved; report addresses are cleared after the configured period. Batch metadata and outcome counts remain. Limit disk backup and AWS infrastructure access to authorized operators, and follow Microf's approved backup retention.

An unconfirmed send is held for review. SES SendEmail has no idempotency key, so restarting the worker or having a network timeout after an attempt does not trigger a resend. If an SES delivery event later arrives, it can resolve the row. An explicit throttling response requeues the address. Review unconfirmed rows before deciding whether to send again.
