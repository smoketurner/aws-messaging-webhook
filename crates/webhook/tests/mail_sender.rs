#![expect(clippy::unwrap_used, reason = "test code panics on setup failure")]

//! The sender: claiming a queued send, building it, calling SES once, and
//! recording what happened.
//!
//! The property these are really about is that one queued message produces at
//! most one SES call, whatever the sender is handed.

use aws_messaging_webhook::actions::SendOutcome;
use aws_messaging_webhook::mail::object_keys;
use aws_messaging_webhook::mail::sender::{
    Handled, Resolution, handle_send, resolve_unknown, sweep,
};
use axum::http::StatusCode;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use mailbox::labels::Label;
use mailbox::send::{SendFailure, SendState, SendStatus};
use mailbox::test_fixtures::at;
use mailbox::time::Timestamp;
use mailbox::{InboxId, ids, time};
use mailbox::{MessageId, SesMessageId, ThreadId};
use mailbox_store::keys::TableKey;
use serde_json::{Value, json};
use std::sync::Arc;
use webhook_test_support::objects::{ObjectFailure, Op};
use webhook_test_support::{Harness, TEST_INBOX, api, api_harness};

/// A deadline far enough off that no send runs out of time.
fn deadline() -> tokio::time::Instant {
    tokio::time::Instant::now()
        .checked_add(std::time::Duration::from_secs(120))
        .unwrap()
}

/// Queues one send through the real API and returns its message id.
#[expect(
    clippy::indexing_slicing,
    reason = "test: JSON indexing; a panic here is the test failing"
)]
async fn queued(h: &Harness, body: &Value) -> MessageId {
    let (status, value) =
        api::post(h, &format!("/v0/inboxes/{TEST_INBOX}/messages/send"), body).await;
    assert_eq!(status, StatusCode::OK);
    MessageId::new(value["message_id"].as_str().unwrap())
}

/// The labels on a thread, which roll up its messages' labels.
async fn thread_labels(h: &Harness, thread_id: &ThreadId) -> Vec<Label> {
    h.state
        .mailbox
        .get_thread(&InboxId::new(TEST_INBOX), thread_id, 1, None)
        .await
        .unwrap()
        .unwrap()
        .thread
        .labels
}

fn body() -> Value {
    json!({
        "to": "recipient@example.net",
        "subject": "Hello",
        "text": "the body",
    })
}

fn state_of(h: &Harness, message_id: &MessageId) -> SendState {
    let item = h
        .mail
        .raw_item(&TableKey {
            pk: format!("OUTBOX#{message_id}"),
            sk: "STATE".to_owned(),
        })
        .unwrap();
    serde_dynamo::from_item(item).unwrap()
}

#[tokio::test]
async fn a_queued_send_reaches_ses_once_and_is_recorded_sent() {
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(handled, Handled::Sent);
    {
        let sent = h.state.ses.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].to, vec!["recipient@example.net"]);
        assert!(sent[0].raw_text().contains("Subject: Hello"));
    }

    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Sent);

    let message = h
        .state
        .mailbox
        .get_message(
            &InboxId::new(TEST_INBOX),
            &MessageId::new(message_id.as_str()),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.labels, vec!["sent"]);
    assert_eq!(thread_labels(&h, &message.thread_id).await, vec!["sent"]);
    // A settled send's state ages out with its message.
    assert!(message.expires_at > 0);
    assert_eq!(
        state_of(&h, &message_id).expires_at,
        Some(message.expires_at)
    );
    assert_eq!(message.send_status, Some(SendStatus::Sent));
    assert_eq!(
        message.ses_message_id.as_ref().map(SesMessageId::as_str),
        Some(format!("ses-{message_id}").as_str())
    );
    assert!(message.sent_at.is_some());
}

#[tokio::test]
async fn a_second_delivery_of_the_same_record_does_not_send_again() {
    // At-most-once lives or dies here: the stream delivers at least once, so
    // the claim has to stop the second pass.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;

    let first = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    let second = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(first, Handled::Sent);
    assert_eq!(second, Handled::Skipped);
    assert_eq!(
        h.state.ses.sent.lock().unwrap().len(),
        1,
        "the message must reach SES exactly once"
    );
}

#[tokio::test]
async fn an_ambiguous_outcome_is_never_resent() {
    // SES may already hold the message, so a retry could deliver it twice.
    // The send stops as `unknown` and waits for an operator.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    *h.state.ses.send_outcome.lock().unwrap() = Some(SendOutcome::Unknown {
        reason: "connection reset".to_owned(),
    });

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    assert_eq!(handled, Handled::Unknown);
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Unknown);

    // A further delivery finds it no longer queued and leaves it alone.
    let again = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    assert_eq!(again, Handled::Skipped);
    assert_eq!(h.state.ses.sent.lock().unwrap().len(), 1);

    // The message keeps its queued label: it is neither sent nor known to
    // have failed, and claiming either would be a statement we cannot make.
    let message = h
        .state
        .mailbox
        .get_message(
            &InboxId::new(TEST_INBOX),
            &MessageId::new(message_id.as_str()),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.labels, vec!["queued"]);
    assert_eq!(message.send_status, Some(SendStatus::Unknown));
    // Nothing may expire a send an operator still has to resolve.
    assert_eq!(state_of(&h, &message_id).expires_at, None);
}

/// SES writes its own `Message-ID` over ours, so a message sent to this inbox
/// arrives back carrying the SES form. The copy joins the sent message's
/// thread rather than starting one, and a reply from anyone else naming that
/// id would do the same.
#[tokio::test]
async fn a_send_to_this_inbox_arrives_back_in_its_thread() {
    let h = api_harness().await;
    let message_id = queued(
        &h,
        &json!({
            "to": TEST_INBOX.to_owned(),
            "subject": "Note to self",
            "text": "the body",
        }),
    )
    .await;
    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    let raw = format!(
        "From: {TEST_INBOX}@example.com\r\nTo: {TEST_INBOX}@example.com\r\nSubject: Note to self\r\nMessage-ID: <ses-{message_id}@email.amazonses.com>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\nthe body\r\n"
    );
    h.state.objects.seed(
        "inbound/raw/copy",
        axum::body::Bytes::from(raw),
        "message/rfc822",
    );
    let received_at = "2026-01-01T00:05:00.000Z";
    let inner = json!({
        "notificationType": "Received",
        "mail": { "messageId": "inbound-copy", "timestamp": received_at },
        "receipt": {
            "recipients": [TEST_INBOX.to_owned()],
            "timestamp": received_at,
            "spamVerdict": { "status": "PASS" },
            "virusVerdict": { "status": "PASS" },
            "spfVerdict": { "status": "PASS" },
            "dkimVerdict": { "status": "PASS" },
            "dmarcVerdict": { "status": "PASS" },
            "action": {
                "type": "S3",
                "bucketName": webhook_test_support::MAIL_BUCKET,
                "objectKey": "inbound/raw/copy",
            },
        },
    });
    let status = webhook_test_support::post(
        Arc::clone(&h.state),
        "/webhooks/ses/inbound",
        &webhook_test_support::wrapped(&h, &inner),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let copy_id = ids::inbound_message_id("inbound-copy", time::parse(received_at).unwrap());
    let copy = h
        .state
        .mailbox
        .get_message(
            &InboxId::new(TEST_INBOX),
            &MessageId::new(copy_id.to_string()),
        )
        .await
        .unwrap()
        .expect("the copy was stored");
    assert_eq!(copy.thread_id, ThreadId::from(&message_id));
    let thread = h
        .state
        .mailbox
        .get_thread(
            &InboxId::new(TEST_INBOX),
            &ThreadId::new(message_id.as_str()),
            10,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(thread.thread.message_count, 2);
}

#[tokio::test]
async fn a_refused_send_is_recorded_rejected_and_not_retried() {
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    *h.state.ses.send_outcome.lock().unwrap() = Some(SendOutcome::Failed {
        reason: "MessageRejected".to_owned(),
    });

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(handled, Handled::Failed);
    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Failed);
    assert!(state.failure.is_some());

    let message = h
        .state
        .mailbox
        .get_message(
            &InboxId::new(TEST_INBOX),
            &MessageId::new(message_id.as_str()),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.labels, vec!["rejected"]);
    assert_eq!(
        thread_labels(&h, &message.thread_id).await,
        vec!["rejected"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_retryable_outcome_hands_the_send_back() {
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    *h.state.ses.send_outcome.lock().unwrap() = Some(SendOutcome::Retryable {
        reason: "Throttled".to_owned(),
    });

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(handled, Handled::Skipped);
    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Queued);
    assert_eq!(state.transient_failures, 1);
    // `requeued_at` appearing is what re-triggers the sender.
    assert!(state.requeued_at.is_some());

    // The next attempt sends it.
    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    assert_eq!(handled, Handled::Sent);
    assert_eq!(h.state.ses.sent.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_send_that_keeps_failing_is_eventually_abandoned() {
    // Otherwise a permanently unavailable SES would keep one message
    // circulating forever.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;

    let mut outcomes = 0;
    for _ in 0..8 {
        *h.state.ses.send_outcome.lock().unwrap() = Some(SendOutcome::Retryable {
            reason: "Throttled".to_owned(),
        });
        let handled = handle_send(&h.state, &message_id, deadline())
            .await
            .unwrap();
        outcomes += 1;
        if handled == Handled::Failed {
            break;
        }
    }

    assert!(outcomes < 8, "it should give up rather than loop forever");
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Failed);
}

#[tokio::test]
async fn a_send_whose_spec_is_gone_fails_rather_than_looping() {
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    h.state
        .objects
        .inject(object_keys::spec(&message_id), ObjectFailure::NotFound);

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(handled, Handled::Failed);
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Failed);
    assert!(h.state.ses.sent.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_unreachable_object_store_hands_the_send_back() {
    // A transient failure must not strand the send in `sending` with nobody
    // holding it. The release re-triggers the sender by itself, so the
    // invocation succeeds rather than also asking for a redelivery, which
    // would double the attempts.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    h.state
        .objects
        .inject(object_keys::spec(&message_id), ObjectFailure::Transient);

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    assert_eq!(handled, Handled::Skipped);

    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Queued);
    assert_eq!(state.transient_failures, 1);
    assert!(state.requeued_at.is_some());

    // With the store back, the retry sends it.
    h.state.objects.clear(&object_keys::spec(&message_id));
    assert_eq!(
        handle_send(&h.state, &message_id, deadline())
            .await
            .unwrap(),
        Handled::Sent
    );
}

#[tokio::test(start_paused = true)]
async fn an_object_store_that_stays_unavailable_eventually_fails_the_send() {
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    h.state
        .objects
        .inject(object_keys::spec(&message_id), ObjectFailure::Transient);

    let mut attempts = 0;
    loop {
        attempts += 1;
        let handled = handle_send(&h.state, &message_id, deadline())
            .await
            .unwrap();
        if handled == Handled::Failed || attempts == 10 {
            break;
        }
    }

    assert!(attempts < 10, "it should give up rather than loop forever");
    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Failed);
    assert_eq!(state.failure, Some(SendFailure::OutboxUnavailable));
    assert!(h.state.ses.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_object_store_refusal_fails_the_send_without_retrying() {
    // Access denied answers the same way every time.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    h.state
        .objects
        .inject(object_keys::spec(&message_id), ObjectFailure::Permanent);

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(handled, Handled::Failed);
    let state = state_of(&h, &message_id);
    assert_eq!(state.failure, Some(SendFailure::OutboxUnavailable));
    assert_eq!(state.transient_failures, 0);
    assert!(h.state.ses.sent.lock().unwrap().is_empty());
    // The unreadable spec is the only record of the send's parts, so cleanup
    // keeps it rather than stranding them.
    let deleted = h.state.objects.calls(Op::Delete);
    assert!(deleted.is_empty(), "{deleted:?}");
}

#[tokio::test]
async fn an_unparseable_spec_keeps_its_outbox_so_parts_are_not_orphaned() {
    // A spec that is present but cannot be parsed as a `SendSpec` is the same
    // hazard as a spec that cannot be read at all: the spec is the only record
    // of which parts exist, so deleting it would strand every part under
    // `outbox/<message_id>/parts/<attachment_id>` where nothing would find them.
    // Enqueue uploads every inline part before the spec, so whenever a spec
    // exists, its parts exist too — this send carries one, so a part is live at
    // the moment `clear_outbox` runs.
    let h = api_harness().await;
    let mut request = body();
    request["attachments"] = json!([{ "content": STANDARD.encode("file bytes") }]);
    let message_id = queued(&h, &request).await;
    assert!(h.state.objects.contains(&object_keys::spec(&message_id)));
    let part_key = h
        .state
        .objects
        .calls(Op::Put)
        .into_iter()
        .find(|k| k.contains("/parts/"))
        .expect("enqueue uploads the part before the spec");
    assert!(
        h.state.objects.contains(&part_key),
        "the part should be present before cleanup"
    );

    // Overwrite the well-formed spec with bytes that will not parse, simulating
    // a partial write or a rolling deploy whose new binary cannot read the old
    // spec. `load_spec` treats this as a permanent `SendSpecMissing` failure,
    // which settles and routes through `clear_outbox`.
    h.state.objects.seed(
        object_keys::spec(&message_id),
        axum::body::Bytes::from_static(b"not json"),
        "application/json",
    );

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    assert_eq!(handled, Handled::Failed);
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Failed);
    assert_eq!(
        state_of(&h, &message_id).failure,
        Some(SendFailure::SendSpecMissing)
    );

    // The spec is kept as the index of the parts, and nothing is deleted — the
    // same outcome as `an_object_store_refusal_fails_the_send_without_retrying`
    // for the read-failure arm of the same `match`.
    assert!(
        h.state.objects.contains(&object_keys::spec(&message_id)),
        "the unparseable spec is the only record of which parts exist; it must be kept"
    );
    assert!(
        h.state.objects.contains(&part_key),
        "the part must not be orphaned"
    );
    let deleted = h.state.objects.calls(Op::Delete);
    assert!(
        deleted.is_empty(),
        "cleanup must keep the spec and parts when the spec cannot be parsed: {deleted:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_load_that_outlasts_the_deadline_hands_the_send_back_without_sending() {
    // A slow load must not run the invocation out while it holds the claim.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    h.state
        .objects
        .inject(object_keys::spec(&message_id), ObjectFailure::Hang);

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(handled, Handled::Skipped);
    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Queued);
    assert_eq!(state.transient_failures, 1);
    assert!(h.state.ses.sent.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_accepted_send_that_cannot_be_recorded_keeps_its_ses_call_mark() {
    // SES has the message. Leaving the claim marked is what stops the sweep
    // from sending it a second time.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    *h.state.ses.store_failures_after_send.lock().unwrap() = 100;

    let result = handle_send(&h.state, &message_id, deadline()).await;

    assert!(result.is_err(), "{result:?}");
    assert_eq!(h.state.ses.sent.lock().unwrap().len(), 1);
    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Sending);
    assert!(state.ses_call_at.is_some());
}

/// The sweep measures a claim's age against the time it is handed (its
/// schedule's fire time), not the clock.
#[tokio::test]
async fn the_sweep_judges_a_claim_against_the_time_it_is_given() {
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    h.state
        .mailbox
        .claim_send(
            &MessageId::new(message_id.as_str()),
            at("2026-01-01T00:00:00.000Z"),
        )
        .await
        .unwrap();

    let fourteen_minutes_on = at("2026-01-01T00:14:00.000Z");
    let report = sweep(&h.state, fourteen_minutes_on).await.unwrap();
    assert_eq!(report.still_working, 1);
    assert_eq!(report.released, 0);

    let sixteen_minutes_on = at("2026-01-01T00:16:00.000Z");
    let report = sweep(&h.state, sixteen_minutes_on).await.unwrap();
    assert_eq!(report.released, 1);
    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Queued);
    assert_eq!(state.requeued_at, Some(at("2026-01-01T00:16:00.000Z")));
}

#[tokio::test]
async fn the_sweep_marks_a_stale_claim_unknown_once_ses_may_have_been_called() {
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    let claimed = h
        .state
        .mailbox
        .claim_send(
            &MessageId::new(message_id.as_str()),
            at("2020-01-01T00:00:00.000Z"),
        )
        .await
        .unwrap()
        .unwrap();
    h.state
        .mailbox
        .note_ses_call(&claimed, at("2020-01-01T00:00:01.000Z"))
        .await
        .unwrap()
        .unwrap();

    let report = sweep(&h.state, Timestamp::now()).await.unwrap();

    assert_eq!(report.marked_unknown, 1);
    assert_eq!(report.released, 0);
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Unknown);
    assert!(h.state.ses.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_sweep_carries_on_past_a_send_it_cannot_update() {
    let h = api_harness().await;
    let first = queued(&h, &body()).await;
    let second = queued(&h, &body()).await;
    for message_id in [&first, &second] {
        h.state
            .mailbox
            .claim_send(
                &MessageId::new(message_id.as_str()),
                at("2020-01-01T00:00:00.000Z"),
            )
            .await
            .unwrap();
    }
    h.mail.inject(mailbox_store::Injected::Transient);

    let report = sweep(&h.state, Timestamp::now()).await.unwrap();

    assert_eq!(report.errors, 1);
    assert_eq!(report.released, 1);
}

#[tokio::test]
async fn attachments_are_read_from_the_outbox_and_reach_ses() {
    let h = api_harness().await;
    let mut request = body();
    request["attachments"] = json!([{
        "content": STANDARD.encode("file bytes"),
        "filename": "notes.txt",
        "content_type": "text/plain",
    }]);
    let message_id = queued(&h, &request).await;

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(handled, Handled::Sent);
    let sent = h.state.ses.sent.lock().unwrap();
    let raw = sent[0].raw_text();
    assert!(raw.contains("multipart/mixed"), "{raw}");
    assert!(raw.contains("notes.txt"), "{raw}");
}

#[tokio::test]
async fn bcc_is_given_to_ses_but_stays_out_of_the_message() {
    let h = api_harness().await;
    let mut request = body();
    request["bcc"] = json!(["hidden@example.net"]);
    let message_id = queued(&h, &request).await;

    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    let sent = h.state.ses.sent.lock().unwrap();
    assert_eq!(sent[0].bcc, vec!["hidden@example.net"]);
    assert!(
        !sent[0].raw_text().contains("hidden@example.net"),
        "the hidden recipient must not appear in the document"
    );
}

#[tokio::test]
async fn a_url_attachment_is_fetched_and_reaches_ses() {
    let h = api_harness().await;
    h.state
        .fetcher
        .serve_url("https://example.com/report.pdf", b"report bytes");
    let mut request = body();
    request["attachments"] = json!([{
        "url": "https://example.com/report.pdf",
        "filename": "report.pdf",
        "content_type": "application/pdf",
    }]);
    let message_id = queued(&h, &request).await;

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(handled, Handled::Sent);
    let sent = h.state.ses.sent.lock().unwrap();
    assert!(
        sent[0].raw_text().contains("report.pdf"),
        "{}",
        sent[0].raw_text()
    );
    assert_eq!(
        h.state.fetcher.fetched.lock().unwrap().as_slice(),
        ["https://example.com/report.pdf"]
    );
}

#[tokio::test]
async fn a_fetched_attachment_is_stored_so_a_retry_does_not_fetch_again() {
    // The URL's content could change between attempts; the message that was
    // built once must stay the message that is sent.
    let h = api_harness().await;
    h.state
        .fetcher
        .serve_url("https://example.com/report.pdf", b"report bytes");
    let mut request = body();
    request["attachments"] = json!([{ "url": "https://example.com/report.pdf" }]);
    let message_id = queued(&h, &request).await;

    *h.state.ses.send_outcome.lock().unwrap() = Some(SendOutcome::Retryable {
        reason: "Throttled".to_owned(),
    });
    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(
        h.state.fetcher.fetched.lock().unwrap().len(),
        1,
        "the second attempt should reuse the stored bytes"
    );
}

#[tokio::test]
async fn an_unfetchable_url_fails_the_send_rather_than_sending_without_it() {
    // Going out without the attachment would be worse than not going out.
    let h = api_harness().await;
    let mut request = body();
    request["attachments"] = json!([{ "url": "https://example.com/missing.pdf" }]);
    let message_id = queued(&h, &request).await;

    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert_eq!(handled, Handled::Failed);
    assert!(h.state.ses.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_unknown_message_is_skipped() {
    let h = api_harness().await;

    let handled = handle_send(&h.state, &MessageId::new("no-such-message"), deadline())
        .await
        .unwrap();

    assert_eq!(handled, Handled::Skipped);
    assert!(h.state.ses.sent.lock().unwrap().is_empty());
}

/// Feeds one SES event for `ses_message_id` through the real webhook path.
async fn ses_event(h: &Harness, kind: &str, ses_message_id: &str) -> StatusCode {
    let inner = json!({
        "notificationType": kind,
        "mail": { "messageId": ses_message_id },
    });
    let body = webhook_test_support::wrapped(h, &inner);
    webhook_test_support::post(Arc::clone(&h.state), "/webhooks/ses/events", &body).await
}

#[tokio::test]
async fn an_ses_delivery_event_labels_the_message_it_belongs_to() {
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    let status = ses_event(&h, "Delivery", &format!("ses-{message_id}")).await;

    assert_eq!(status, StatusCode::OK);
    let message = h
        .state
        .mailbox
        .get_message(
            &InboxId::new(TEST_INBOX),
            &MessageId::new(message_id.as_str()),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        message.labels.contains(&Label::Delivered),
        "{:?}",
        message.labels
    );
    assert!(message.labels.contains(&Label::Sent));
}

/// An out-of-office reply arrives as a `Bounce`, but the message reached
/// the recipient: it is labelled `auto_replied`, never `bounced`, and
/// suppresses nobody.
#[tokio::test]
async fn an_auto_reply_is_not_labelled_as_a_bounce() {
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    let bounce = |sub_type: &str, ses_message_id: &str| {
        json!({
            "eventType": "Bounce",
            "mail": { "messageId": ses_message_id },
            "bounce": {
                "bounceType": "Transient",
                "bounceSubType": sub_type,
                "bouncedRecipients": [{ "emailAddress": "away@example.net" }],
            },
        })
    };
    let inner = bounce("AutoReply", &format!("ses-{message_id}"));
    let body = webhook_test_support::wrapped(&h, &inner);

    let status =
        webhook_test_support::post(Arc::clone(&h.state), "/webhooks/ses/events", &body).await;

    assert_eq!(status, StatusCode::OK);
    let labels = |h: &Harness| {
        let state = Arc::clone(&h.state);
        let message_id = message_id.clone();
        async move {
            state
                .mailbox
                .get_message(
                    &InboxId::new(TEST_INBOX),
                    &MessageId::new(message_id.as_str()),
                )
                .await
                .unwrap()
                .unwrap()
                .labels
        }
    };
    let after_auto_reply = labels(&h).await;
    assert!(
        after_auto_reply.contains(&Label::AutoReplied),
        "{after_auto_reply:?}"
    );
    assert!(
        !after_auto_reply.contains(&Label::Bounced),
        "{after_auto_reply:?}"
    );
    let suppressed = h.calls().iter().any(|call| call.starts_with("suppress"));
    assert!(!suppressed, "an automatic reply suppresses nobody");

    // Any other transient bounce is still a bounce.
    let inner = bounce("MailboxFull", &format!("ses-{message_id}"));
    let body = webhook_test_support::wrapped(&h, &inner);
    webhook_test_support::post(Arc::clone(&h.state), "/webhooks/ses/events", &body).await;
    assert!(labels(&h).await.contains(&Label::Bounced));
}

#[tokio::test]
async fn events_for_mail_this_service_did_not_send_are_ignored() {
    // Most events on a shared configuration set are for other senders.
    let h = api_harness().await;

    let status = ses_event(&h, "Delivery", "ses-someone-else").await;

    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn later_events_add_labels_rather_than_replacing_them() {
    // These arrive out of order under at-least-once delivery, so a message
    // that both bounced and was opened should say both.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    let ses_id = format!("ses-{message_id}");

    ses_event(&h, "Delivery", &ses_id).await;
    ses_event(&h, "Open", &ses_id).await;

    let message = h
        .state
        .mailbox
        .get_message(
            &InboxId::new(TEST_INBOX),
            &MessageId::new(message_id.as_str()),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(message.labels.contains(&Label::Delivered));
    assert!(message.labels.contains(&Label::Opened));
}

#[tokio::test]
async fn the_sweep_releases_a_claim_whose_sender_died() {
    // A sender killed mid-send leaves the state `sending` with no stream
    // record to re-trigger it; nothing but the sweep would notice.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    h.state
        .mailbox
        .claim_send(
            &MessageId::new(message_id.as_str()),
            at("2020-01-01T00:00:00.000Z"),
        )
        .await
        .unwrap();
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Sending);

    let report = sweep(&h.state, Timestamp::now()).await.unwrap();

    assert_eq!(report.released, 1);
    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Queued);
    assert!(state.requeued_at.is_some());
}

#[tokio::test]
async fn a_send_whose_sender_keeps_dying_eventually_fails_past_the_cap() {
    // Symmetric to an_object_store_that_stays_unavailable_eventually_fails_the_send,
    // which proves the live hand_back path caps at MAX_TRANSIENT_FAILURES (5).
    // A sender killed before note_ses_call leaves a stale claim the sweep
    // releases; each release bumps transient_failures. After the cap is
    // exceeded the sweep should fail the send, as hand_back does, so a poison
    // message that OOMs each sender during load cannot churn forever.
    const CAP: u32 = 5;
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;

    let mut abandoned = 0;
    for _ in 0..(CAP + 2) {
        h.state
            .mailbox
            .claim_send(
                &MessageId::new(message_id.as_str()),
                at("2020-01-01T00:00:00.000Z"),
            )
            .await
            .unwrap();
        let report = sweep(&h.state, Timestamp::now()).await.unwrap();
        abandoned += report.abandoned;
    }

    let state = state_of(&h, &message_id);
    assert_ne!(
        state.send_status,
        SendStatus::Queued,
        "once the cap is exceeded the sweep should stop requeuing; got {:?} with transient_failures={}",
        state.send_status,
        state.transient_failures
    );
    // It settles as a failure an operator can see, not as `unknown` (SES was
    // never called here) and not left `sending`.
    assert_eq!(state.send_status, SendStatus::Failed);
    assert_eq!(
        state.failure.map(SendFailure::as_str),
        Some("sender_abandoned")
    );
    // A settled send ages out with its message; the looping send had none.
    assert!(state.expires_at.is_some(), "an abandoned send must age out");
    // Exactly one sweep transitioned it to Failed; the rest either released
    // (under the cap) or did nothing (already failed, so not `sending`).
    assert_eq!(abandoned, 1);

    // Once failed it is no longer `sending`, so further sweeps leave it alone.
    let report = sweep(&h.state, Timestamp::now()).await.unwrap();
    assert_eq!(report.abandoned, 0);
    assert_eq!(report.released, 0);
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Failed);
}

#[tokio::test]
async fn the_sweep_releases_until_the_cap_lets_it_fail() {
    // The boundary: the first four releases (transient_failures 0..3) are
    // Released, and the fifth attempt (transient_failures == 4) is Failed,
    // matching hand_back's `transient_failures + 1 >= MAX_TRANSIENT_FAILURES`.
    const CAP: u32 = 5;
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;

    for attempt in 0..(CAP - 1) {
        h.state
            .mailbox
            .claim_send(
                &MessageId::new(message_id.as_str()),
                at("2020-01-01T00:00:00.000Z"),
            )
            .await
            .unwrap();
        let report = sweep(&h.state, Timestamp::now()).await.unwrap();
        assert_eq!(report.released, 1, "attempt {attempt} should be released");
        assert_eq!(
            report.abandoned, 0,
            "attempt {attempt} should not be failed"
        );
        let state = state_of(&h, &message_id);
        assert_eq!(state.send_status, SendStatus::Queued);
        assert_eq!(state.transient_failures, attempt + 1);
    }

    // The fifth claim trips the cap and is failed rather than requeued.
    h.state
        .mailbox
        .claim_send(
            &MessageId::new(message_id.as_str()),
            at("2020-01-01T00:00:00.000Z"),
        )
        .await
        .unwrap();
    let report = sweep(&h.state, Timestamp::now()).await.unwrap();
    assert_eq!(report.released, 0);
    assert_eq!(report.abandoned, 1);
    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Failed);
    assert_eq!(state.failure, Some(SendFailure::SenderAbandoned));
    assert!(state.expires_at.is_some());
}

#[tokio::test]
async fn the_sweep_leaves_a_recent_claim_alone() {
    // Taking a send away from a sender still working on it is how the same
    // message gets sent twice.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    h.state
        .mailbox
        .claim_send(&MessageId::new(message_id.as_str()), Timestamp::now())
        .await
        .unwrap();

    let report = sweep(&h.state, Timestamp::now()).await.unwrap();

    assert_eq!(report.released, 0);
    assert_eq!(report.still_working, 1);
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Sending);
}

#[tokio::test]
async fn the_sweep_reports_unknown_sends_without_touching_them() {
    // SES may hold these; releasing one could deliver it twice.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    *h.state.ses.send_outcome.lock().unwrap() = Some(SendOutcome::Unknown {
        reason: "connection reset".to_owned(),
    });
    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    let report = sweep(&h.state, Timestamp::now()).await.unwrap();

    assert_eq!(report.unknown, 1);
    assert_eq!(report.released, 0);
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Unknown);
    assert_eq!(h.state.ses.sent.lock().unwrap().len(), 1);
}

/// Drives a send to `unknown`, which is the only state an operator resolves.
async fn stuck_unknown(h: &Harness) -> MessageId {
    let message_id = queued(h, &body()).await;
    *h.state.ses.send_outcome.lock().unwrap() = Some(SendOutcome::Unknown {
        reason: "connection reset".to_owned(),
    });
    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    assert_eq!(state_of(h, &message_id).send_status, SendStatus::Unknown);
    message_id
}

/// Feeds one SES event through the real webhook path for mail tagged as
/// `message_id`, which SES accepted under `ses_message_id` at 00:00:30.
async fn tagged_ses_event(
    h: &Harness,
    kind: &str,
    ses_message_id: &str,
    message_id: &MessageId,
) -> StatusCode {
    let inner = json!({
        "eventType": kind,
        "mail": {
            "messageId": ses_message_id,
            "timestamp": "2026-01-01T00:00:30.000Z",
            "tags": {
                "ses:configuration-set": ["ConfigSet"],
                "mailbox_message": [message_id.as_str()],
            },
        },
    });
    let body = webhook_test_support::wrapped(h, &inner);
    webhook_test_support::post(Arc::clone(&h.state), "/webhooks/ses/events", &body).await
}

async fn stored_message(h: &Harness, message_id: &MessageId) -> mailbox::MailMessage {
    h.state
        .mailbox
        .get_message(&InboxId::new(TEST_INBOX), message_id)
        .await
        .unwrap()
        .unwrap()
}

/// SES answered, but the answer never reached this service. The first event
/// SES publishes for the message is the same answer arriving another way, so
/// it settles the send without an operator.
#[tokio::test]
async fn an_ses_event_settles_an_unknown_send_as_sent() {
    let h = api_harness().await;
    let message_id = stuck_unknown_with_attachment(&h).await;

    let status = tagged_ses_event(&h, "Delivery", "ses-real-id", &message_id).await;

    assert_eq!(status, StatusCode::OK);
    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Sent);
    assert!(state.expires_at.is_some(), "a settled send ages out");
    let message = stored_message(&h, &message_id).await;
    assert!(message.labels.contains(&Label::Sent));
    assert!(!message.labels.contains(&Label::Queued));
    // Dated by when SES took the message, not by when the event arrived.
    assert_eq!(message.sent_at, Some(at("2026-01-01T00:00:30.000Z")));
    // The same event is then labelled onto it, as any later one will be.
    assert!(
        message.labels.contains(&Label::Delivered),
        "{:?}",
        message.labels
    );
    assert_eq!(
        h.state
            .mailbox
            .resolve_ses_message(&SesMessageId::new("ses-real-id"))
            .await
            .unwrap()
            .map(|(_, id)| id),
        Some(message_id.clone())
    );
    assert_outbox_cleared(&h, &message_id);
    // Nothing was sent again to get here.
    assert_eq!(h.state.ses.sent.lock().unwrap().len(), 1);
}

/// The sender called SES and then could not record the answer: the send is
/// still `sending`, carrying only its SES-call mark, until the sweep would
/// make it `unknown`. An event arriving first settles it just the same.
#[tokio::test]
async fn an_ses_event_settles_a_send_whose_outcome_was_never_recorded() {
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    let claimed = h
        .state
        .mailbox
        .claim_send(&message_id, at("2026-01-01T00:00:00.000Z"))
        .await
        .unwrap()
        .unwrap();
    h.state
        .mailbox
        .note_ses_call(&claimed, at("2026-01-01T00:00:01.000Z"))
        .await
        .unwrap()
        .unwrap();

    // `Send` carries no label of its own; it is still SES saying it has it.
    tagged_ses_event(&h, "Send", "ses-real-id", &message_id).await;

    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Sent);
    let message = stored_message(&h, &message_id).await;
    assert!(message.labels.contains(&Label::Sent));

    // The sweep then has nothing left to recover.
    let report = sweep(&h.state, at("2026-01-01T01:00:00.000Z"))
        .await
        .unwrap();
    assert_eq!(report.marked_unknown, 0);
    assert_eq!(report.unknown, 0);
}

/// A tag is only a claim by whoever sent the mail, and other senders share
/// the configuration set. An event cannot settle a send this service has not
/// itself offered to SES.
#[tokio::test]
async fn an_ses_event_cannot_settle_a_send_that_never_reached_ses() {
    let h = api_harness().await;
    let waiting = queued(&h, &body()).await;
    let claimed = queued(&h, &body()).await;
    h.state
        .mailbox
        .claim_send(&claimed, at("2026-01-01T00:00:00.000Z"))
        .await
        .unwrap()
        .unwrap();

    tagged_ses_event(&h, "Delivery", "ses-forged-1", &waiting).await;
    tagged_ses_event(&h, "Delivery", "ses-forged-2", &claimed).await;

    assert_eq!(state_of(&h, &waiting).send_status, SendStatus::Queued);
    assert_eq!(state_of(&h, &claimed).send_status, SendStatus::Sending);
    for message_id in [&waiting, &claimed] {
        let message = stored_message(&h, message_id).await;
        assert!(message.labels.contains(&Label::Queued));
        assert!(!message.labels.contains(&Label::Delivered));
    }
}

/// SES raises `Reject` for a message it took but never tried to deliver, so
/// it is no proof of a send; the send stays with the operator.
#[tokio::test]
async fn an_ses_reject_event_does_not_settle_an_unknown_send() {
    let h = api_harness().await;
    let message_id = stuck_unknown(&h).await;

    tagged_ses_event(&h, "Reject", "ses-real-id", &message_id).await;

    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Unknown);
}

#[tokio::test]
async fn an_operator_can_send_an_unknown_message_again() {
    let h = api_harness().await;
    let message_id = stuck_unknown(&h).await;

    resolve_unknown(&h.state, &message_id, Resolution::Resend)
        .await
        .unwrap();

    // Back in the queue, with the count of failed attempts reset: the
    // operator has looked at it and decided.
    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Queued);
    assert_eq!(state.transient_failures, 0);
    assert!(state.requeued_at.is_some());
    assert!(state.operator_resend_at.is_some());

    // And the sender will now pick it up.
    assert_eq!(
        handle_send(&h.state, &message_id, deadline())
            .await
            .unwrap(),
        Handled::Sent
    );
    assert_eq!(h.state.ses.sent.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn an_operator_can_close_an_unknown_message_as_sent() {
    let h = api_harness().await;
    let message_id = stuck_unknown(&h).await;

    resolve_unknown(&h.state, &message_id, Resolution::CloseSent)
        .await
        .unwrap();

    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Sent);
    let message = h
        .state
        .mailbox
        .get_message(
            &InboxId::new(TEST_INBOX),
            &MessageId::new(message_id.as_str()),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.labels, vec!["sent"]);
    // Nothing was sent to close it.
    assert_eq!(h.state.ses.sent.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_operator_can_close_an_unknown_message_as_failed() {
    let h = api_harness().await;
    let message_id = stuck_unknown(&h).await;

    resolve_unknown(&h.state, &message_id, Resolution::CloseFailed)
        .await
        .unwrap();

    let state = state_of(&h, &message_id);
    assert_eq!(state.send_status, SendStatus::Failed);
    assert_eq!(
        state.failure.map(SendFailure::as_str),
        Some("closed_by_operator")
    );
}

#[tokio::test]
async fn only_an_unknown_send_can_be_resolved() {
    // Resolving a send that is still in flight would race the sender holding
    // it, and resolving a finished one would rewrite a settled outcome.
    let h = api_harness().await;
    let message_id = queued(&h, &body()).await;
    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Sent);

    let error = resolve_unknown(&h.state, &message_id, Resolution::Resend)
        .await
        .unwrap_err();

    assert!(format!("{error:?}").contains("not unknown"), "{error:?}");
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Sent);
}

#[tokio::test]
async fn a_sent_message_leaves_no_outbox_objects_behind() {
    let h = api_harness().await;
    let mut request = body();
    request["attachments"] = json!([{ "content": STANDARD.encode("file bytes") }]);
    let message_id = queued(&h, &request).await;
    assert!(h.state.objects.contains(&object_keys::spec(&message_id)));

    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();

    assert!(
        !h.state.objects.contains(&object_keys::spec(&message_id)),
        "the spec should be gone once the message has gone out"
    );
    let deleted = h.state.objects.calls(Op::Delete);
    assert!(
        deleted.iter().any(|k| k.contains("/parts/")),
        "the attachment should be removed too: {deleted:?}"
    );
}

#[tokio::test]
async fn a_failed_send_leaves_no_outbox_objects_behind() {
    let h = api_harness().await;
    let mut request = body();
    request["attachments"] = json!([{ "content": STANDARD.encode("file bytes") }]);
    let message_id = queued(&h, &request).await;
    assert!(h.state.objects.contains(&object_keys::spec(&message_id)));

    *h.state.ses.send_outcome.lock().unwrap() = Some(SendOutcome::Failed {
        reason: "MessageRejected".to_owned(),
    });
    let handled = handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    assert_eq!(handled, Handled::Failed);

    assert!(
        !h.state.objects.contains(&object_keys::spec(&message_id)),
        "the spec should be gone once the message has failed permanently"
    );
    let deleted = h.state.objects.calls(Op::Delete);
    assert!(
        deleted.iter().any(|k| k.contains("/parts/")),
        "the attachment should be removed too: {deleted:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_send_abandoned_after_repeated_transient_failures_clears_its_outbox() {
    let h = api_harness().await;
    let mut request = body();
    request["attachments"] = json!([{ "content": STANDARD.encode("file bytes") }]);
    let message_id = queued(&h, &request).await;
    assert!(h.state.objects.contains(&object_keys::spec(&message_id)));

    let mut attempts = 0;
    let mut handled = Handled::Skipped;
    while handled != Handled::Failed && attempts < 8 {
        attempts += 1;
        *h.state.ses.send_outcome.lock().unwrap() = Some(SendOutcome::Retryable {
            reason: "Throttled".to_owned(),
        });
        handled = handle_send(&h.state, &message_id, deadline())
            .await
            .unwrap();
    }
    assert_eq!(
        handled,
        Handled::Failed,
        "it should give up rather than loop forever"
    );

    assert!(
        !h.state.objects.contains(&object_keys::spec(&message_id)),
        "the spec should be gone once the message has failed permanently"
    );
    let deleted = h.state.objects.calls(Op::Delete);
    assert!(
        deleted.iter().any(|k| k.contains("/parts/")),
        "the attachment should be removed too: {deleted:?}"
    );
}

#[tokio::test]
async fn an_unknown_send_keeps_its_outbox_so_it_can_be_resent() {
    // Clearing these would make an operator resend impossible.
    let h = api_harness().await;
    let message_id = stuck_unknown(&h).await;

    assert!(
        h.state.objects.contains(&object_keys::spec(&message_id)),
        "an unresolved send must keep what it would be rebuilt from"
    );
}

/// Drives a send that carries an attachment to `unknown`, so a resolution can
/// be checked against both outbox objects a send leaves behind.
#[expect(
    clippy::indexing_slicing,
    reason = "test: JSON indexing; a panic here is the test failing"
)]
async fn stuck_unknown_with_attachment(h: &Harness) -> MessageId {
    let mut request = body();
    request["attachments"] = json!([{ "content": STANDARD.encode("file bytes") }]);
    let message_id = queued(h, &request).await;
    assert!(h.state.objects.contains(&object_keys::spec(&message_id)));
    *h.state.ses.send_outcome.lock().unwrap() = Some(SendOutcome::Unknown {
        reason: "connection reset".to_owned(),
    });
    handle_send(&h.state, &message_id, deadline())
        .await
        .unwrap();
    assert_eq!(state_of(h, &message_id).send_status, SendStatus::Unknown);
    message_id
}

/// Asserts the send's spec and its attachment part are both gone.
fn assert_outbox_cleared(h: &Harness, message_id: &MessageId) {
    assert!(
        !h.state.objects.contains(&object_keys::spec(message_id)),
        "the spec should be gone once the send has settled"
    );
    let deleted = h.state.objects.calls(Op::Delete);
    assert!(
        deleted.iter().any(|k| k.contains("/parts/")),
        "the attachment should be removed too: {deleted:?}"
    );
}

#[tokio::test]
async fn an_operator_closing_an_unknown_send_as_sent_clears_its_outbox() {
    // `ClosedSent` settles the send exactly as `Sent` does — the record takes
    // its message's TTL and nothing will assemble it again — so it owes the
    // same cleanup. `outbox/` has no lifecycle rule to reap what it leaves.
    let h = api_harness().await;
    let message_id = stuck_unknown_with_attachment(&h).await;

    resolve_unknown(&h.state, &message_id, Resolution::CloseSent)
        .await
        .unwrap();

    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Sent);
    assert_outbox_cleared(&h, &message_id);
}

#[tokio::test]
async fn an_operator_closing_an_unknown_send_as_failed_clears_its_outbox() {
    // The same for the other terminal resolution: `CloseFailed` records a
    // `Failed` outcome without going through the sender's own failure path.
    let h = api_harness().await;
    let message_id = stuck_unknown_with_attachment(&h).await;

    resolve_unknown(&h.state, &message_id, Resolution::CloseFailed)
        .await
        .unwrap();

    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Failed);
    assert_outbox_cleared(&h, &message_id);
}

#[tokio::test]
async fn an_operator_resending_an_unknown_send_keeps_its_outbox() {
    // The other side of the rule: a resumed send is not settled, and it is
    // about to be assembled again, so clearing its outbox would break it.
    let h = api_harness().await;
    let message_id = stuck_unknown_with_attachment(&h).await;

    resolve_unknown(&h.state, &message_id, Resolution::Resend)
        .await
        .unwrap();

    assert!(
        h.state.objects.contains(&object_keys::spec(&message_id)),
        "a resumed send must keep what it will be rebuilt from"
    );
    assert_eq!(
        handle_send(&h.state, &message_id, deadline())
            .await
            .unwrap(),
        Handled::Sent
    );
}

#[tokio::test]
async fn a_send_the_sweep_abandons_clears_its_outbox() {
    // The sweep's own terminal failure settles the send without going through
    // the sender's failure path, so it owes the same cleanup.
    const CAP: u32 = 5;
    let h = api_harness().await;
    let mut request = body();
    request["attachments"] = json!([{ "content": STANDARD.encode("file bytes") }]);
    let message_id = queued(&h, &request).await;
    assert!(h.state.objects.contains(&object_keys::spec(&message_id)));

    for _ in 0..CAP {
        h.state
            .mailbox
            .claim_send(
                &MessageId::new(message_id.as_str()),
                at("2020-01-01T00:00:00.000Z"),
            )
            .await
            .unwrap();
        sweep(&h.state, Timestamp::now()).await.unwrap();
    }

    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Failed);
    assert_outbox_cleared(&h, &message_id);
}

#[tokio::test]
async fn a_send_the_sweep_releases_keeps_its_outbox() {
    // A release is not a settle: the send goes back in the queue and must
    // still have the spec and parts the next sender assembles it from.
    let h = api_harness().await;
    let mut request = body();
    request["attachments"] = json!([{ "content": STANDARD.encode("file bytes") }]);
    let message_id = queued(&h, &request).await;

    h.state
        .mailbox
        .claim_send(
            &MessageId::new(message_id.as_str()),
            at("2020-01-01T00:00:00.000Z"),
        )
        .await
        .unwrap();
    let report = sweep(&h.state, Timestamp::now()).await.unwrap();

    assert_eq!(report.released, 1);
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Queued);
    assert!(
        h.state.objects.contains(&object_keys::spec(&message_id)),
        "a requeued send must keep what it will be rebuilt from"
    );
    assert!(
        h.state.objects.calls(Op::Delete).is_empty(),
        "a release must delete nothing"
    );
}

#[tokio::test]
async fn a_stale_claim_moved_to_unknown_keeps_its_outbox() {
    // The sweep's other non-settling outcome: SES may hold the message, so an
    // operator may yet resend it and the outbox must survive.
    let h = api_harness().await;
    let mut request = body();
    request["attachments"] = json!([{ "content": STANDARD.encode("file bytes") }]);
    let message_id = queued(&h, &request).await;

    let claimed = h
        .state
        .mailbox
        .claim_send(
            &MessageId::new(message_id.as_str()),
            at("2020-01-01T00:00:00.000Z"),
        )
        .await
        .unwrap()
        .expect("the send was queued, so the claim wins");
    h.state
        .mailbox
        .note_ses_call(&claimed, at("2020-01-01T00:00:00.000Z"))
        .await
        .unwrap();
    let report = sweep(&h.state, Timestamp::now()).await.unwrap();

    assert_eq!(report.marked_unknown, 1);
    assert_eq!(state_of(&h, &message_id).send_status, SendStatus::Unknown);
    assert!(
        h.state.objects.contains(&object_keys::spec(&message_id)),
        "an unresolved send must keep what it would be rebuilt from"
    );
}
