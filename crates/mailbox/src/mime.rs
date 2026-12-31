//! Inbound MIME parsing. Outbound MIME is built in `mail::build`.

use std::collections::BTreeMap;

use bytes::Bytes;
use mail_parser::{
    AddressList, ContentType, Mailbox, Message as MimeMessage, MessageParser, MessagePart,
    MessageRef, PartKind, PartRole, TextList, preview_html, preview_text,
};

use crate::content::MessageContent;
use crate::wire::ContentDisposition;
use crate::{
    ADDRESS_MAX_BYTES, ATTACHMENT_FIELD_MAX, ATTACHMENTS_MAX, HEADER_NAME_MAX, HEADER_VALUE_MAX,
    HEADERS_BUDGET, INBOUND_ADDRESS_LIST_MAX, PREVIEW_CHARS, REFERENCES_MAX, REFERENCES_MAX_BYTES,
    SUBJECT_MAX_BYTES,
};

#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    #[error("malformed MIME message")]
    Malformed,
}

/// One kept attachment part extracted from the raw MIME, normalized and
/// ready to be persisted to `attachments/<mid>/<att_id>`.
#[derive(Debug, Clone)]
pub struct ParsedAttachment {
    pub filename: Option<String>,
    pub content_type: String,
    pub content_disposition: ContentDisposition,
    pub content_id: Option<String>,
    pub bytes: Bytes,
}

/// A parsed inbound message, before thread resolution and item assembly:
/// [`MailMessage`](crate::MailMessage)'s summary fields, the [`MessageContent`] document, and the
/// kept attachment parts, which have not yet been written to S3 or given
/// deterministic ids.
///
/// `message`'s identity, threading and bookkeeping fields (`inbox_id`,
/// `thread_id`, `message_id`, `labels`, `timestamp`, `attachments`,
/// `raw_s3_key`, `thread_snapshot`, `delivery`, `version`, `created_at`,
/// `updated_at`, `expires_at`, …) are placeholders — ingest resolves one
/// per matching inbox and overwrites them; only the fields [`parse_inbound`]
/// documents are meaningful here. `content.verdicts` is likewise filled in
/// by ingest from the SES receipt.
#[derive(Debug, Clone)]
pub struct ParsedInbound {
    pub message: ParsedMessage,
    pub content: MessageContent,
    pub attachments: Vec<ParsedAttachment>,
}

/// The fields of an inbound message that come from its MIME alone.
#[derive(Debug, Clone)]
pub struct ParsedMessage {
    pub rfc_message_id: String,
    pub in_reply_to: Option<String>,
    pub from: String,
    pub to: Vec<String>,
    pub cc: Vec<String>,
    pub bcc: Vec<String>,
    pub subject: String,
    pub preview: String,
    pub size: u64,
    pub attachments_truncated: bool,
}

const DEFAULT_CONTENT_TYPE: &str = "application/octet-stream";
/// A normalized content type is a lowercase `type/subtype` token, at most
/// this many bytes.
const NORMALIZED_CONTENT_TYPE_MAX_BYTES: usize = 127;

/// Parses a raw MIME message: addresses, subject, date,
/// `Message-ID`/`In-Reply-To`/`References`, concatenated text and html body
/// parts, headers within the caps, and attachment selection and
/// normalization. Runs inside `tokio::task::spawn_blocking` at the ingest
/// call site: the raw bytes and the borrowed `mail_parser::Message` are
/// dropped
/// when this function returns, since every field is copied into owned
/// `String`/`Bytes` before then.
///
/// Only `parse_inbound`'s content fields are populated on the returned
/// [`ParsedInbound::message`] — see that struct's doc for which fields are
/// placeholders.
///
/// # Errors
///
/// Returns [`ParseError`] when `mail-parser` cannot construct a message from
/// `raw` at all — a permanent ingest failure, since a retry would parse the
/// same bytes.
pub fn parse_inbound(raw: &[u8]) -> Result<ParsedInbound, ParseError> {
    // The parser's default 1 MiB cap on a header block skips the field that
    // crosses it and every later one, `Content-Type` included. SES already
    // bounds the message and each kept value is capped below, so no block is
    // cut; the parser's limits on header and value counts still apply.
    let parsed = MessageParser::default()
        .max_header_size(raw.len())
        .parse(raw)
        .ok_or(ParseError::Malformed)?;

    let from = flatten_addresses(parsed.from(), INBOUND_ADDRESS_LIST_MAX)
        .into_iter()
        .next()
        .unwrap_or_default();
    let to = flatten_addresses(parsed.to(), INBOUND_ADDRESS_LIST_MAX);
    let cc = flatten_addresses(parsed.cc(), INBOUND_ADDRESS_LIST_MAX);
    let bcc = flatten_addresses(parsed.bcc(), INBOUND_ADDRESS_LIST_MAX);
    let reply_to = flatten_addresses(parsed.reply_to(), INBOUND_ADDRESS_LIST_MAX);

    // Capped like `In-Reply-To`/`References`: persisted verbatim, an
    // oversized `Message-ID` would push the DynamoDB message item past the
    // 400 KB item limit — a permanent transaction cancellation that drops
    // the message and orphans its already-written content document.
    let rfc_message_id = parsed.message_id().map_or_default(wrap_id);
    let in_reply_to = id_list(parsed.in_reply_to()).into_iter().next();
    let mut references = id_list(parsed.references());
    if references.len() > REFERENCES_MAX {
        // Keep the nearest (last) ids — thread resolution walks References
        // nearest-first.
        let start = references.len().saturating_sub(REFERENCES_MAX);
        references = references.split_off(start);
    }

    let subject = truncate_bytes(parsed.subject().unwrap_or_default(), SUBJECT_MAX_BYTES);

    // `mail-parser`'s RFC 8621 body lists copy a lone body part into the
    // other list (`PartRole::CopiedBody`), as a convenience for callers that
    // want "the body" in either form, and `text_body()` also lists inline
    // media parts (an inline `image/svg+xml` in `multipart/mixed`). A5 wants
    // only genuine parts of each kind, so each list is filtered to its real
    // `PartKind`, and the preview is derived from the filtered bodies rather
    // than `body_preview`, which reads the unfiltered first part.
    #[expect(
        clippy::disallowed_methods,
        reason = "the one place the unfiltered body lists are read, filtered here"
    )]
    let (text, html) = (
        join_body_parts(
            parsed
                .text_body()
                .filter(|part| matches!(part.kind(), PartKind::Text)),
        ),
        join_body_parts(
            parsed
                .html_body()
                .filter(|part| matches!(part.kind(), PartKind::Html)),
        ),
    );
    let preview = preview(text.as_deref(), html.as_deref());

    let headers = collect_headers(&parsed);

    let attachment_count = attachment_parts(&parsed).count();
    let attachments = attachment_parts(&parsed)
        .take(ATTACHMENTS_MAX)
        .map(|part| build_attachment(&part))
        .collect();

    let message = ParsedMessage {
        rfc_message_id,
        in_reply_to,
        from,
        to,
        cc,
        bcc,
        subject,
        preview,
        size: u64::try_from(raw.len()).unwrap_or(u64::MAX),
        attachments_truncated: attachment_count > ATTACHMENTS_MAX,
    };

    let content = MessageContent {
        text,
        html,
        headers,
        references,
        reply_to,
        verdicts: None,
    };

    Ok(ParsedInbound {
        message,
        content,
        attachments,
    })
}

/// Truncates `input` to at most `max_bytes` bytes, on a `char` boundary.
fn truncate_bytes(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        input.to_owned()
    } else {
        let (kept, _) = input.split_at(input.floor_char_boundary(max_bytes));
        kept.to_owned()
    }
}

/// `Name <address>` when a non-empty display name is present, else the bare
/// address. `None` for a malformed entry with no address at all.
///
/// The result has to parse back to the same mailbox: a reply re-reads these
/// strings with `address::envelope_address` to find its recipients. So the
/// name is the part that gives way to [`ADDRESS_MAX_BYTES`], never the
/// `<address>`, and a name `mail-parser`
/// decoded from a quoted string or an encoded word is written back as an
/// RFC 5322 phrase (section 3.2.5): quoted when it holds a special, with
/// control characters (a decoded `=0A`) folded to spaces.
fn format_addr(addr: &Mailbox<'_>) -> Option<String> {
    let address = addr.address()?;
    let framing = address.len().saturating_add(" <>".len());
    let name = addr
        .name()
        .zip(ADDRESS_MAX_BYTES.checked_sub(framing))
        .and_then(|(name, budget)| display_name(name, budget));
    Some(match name {
        Some(name) => format!("{name} <{address}>"),
        None => truncate_bytes(address, ADDRESS_MAX_BYTES),
    })
}

/// RFC 5322 `specials` (section 3.2.3): a phrase holding any of them has to
/// be a quoted string.
const PHRASE_SPECIALS: &[char] = &[
    '(', ')', '<', '>', '[', ']', ':', ';', '@', '\\', ',', '.', '"',
];

/// `name` as a phrase of at most `budget` bytes, or `None` when nothing of
/// it fits. Truncation drops whole characters, so it never splits a `\"`
/// escape or a UTF-8 sequence.
fn display_name(name: &str, budget: usize) -> Option<String> {
    let name: String = name
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let name = name.trim();
    if !name.contains(PHRASE_SPECIALS) {
        let kept = truncate_bytes(name, budget);
        let kept = kept.trim_end();
        return (!kept.is_empty()).then(|| kept.to_owned());
    }
    let mut quoted = String::from("\"");
    for c in name.chars() {
        let escape = matches!(c, '"' | '\\');
        let needed = quoted
            .len()
            .saturating_add(usize::from(escape))
            .saturating_add(c.len_utf8())
            .saturating_add("\"".len());
        if needed > budget {
            break;
        }
        if escape {
            quoted.push('\\');
        }
        quoted.push(c);
    }
    (quoted.len() > 1).then(|| {
        quoted.push('"');
        quoted
    })
}

/// Flattens an address header (a plain list, or a group — whose member
/// addresses are flattened without the group name) into display strings,
/// capped at `cap` entries (`INBOUND_ADDRESS_LIST_MAX`).
fn flatten_addresses(address: Option<AddressList<'_>>, cap: usize) -> Vec<String> {
    let Some(address) = address else {
        return Vec::new();
    };
    address
        .mailboxes()
        .filter_map(|mailbox| format_addr(&mailbox))
        .take(cap)
        .collect()
}

/// `Message-ID`/`In-Reply-To`/`References` are parsed by `mail-parser` with
/// the angle brackets stripped; this re-wraps an id to the RFC form our
/// own [`crate::ids::our_rfc_message_id`] and [`crate::ids::ses_rfc_ids`]
/// produce. The id is truncated to [`REFERENCES_MAX_BYTES`] (leaving room
/// for the `<>` wrapping) so a single oversized id — still under the SES raw
/// receive limit but able to JSON-escape sixfold — can never push the stored
/// content document past the read cap, nor the message item past DynamoDB's
/// item-size limit.
fn wrap_id(id: &str) -> String {
    format!(
        "<{}>",
        truncate_bytes(id, REFERENCES_MAX_BYTES.saturating_sub(2))
    )
}

/// Every id in an `In-Reply-To`/`References` header, each through
/// [`wrap_id`].
fn id_list(value: Option<TextList<'_>>) -> Vec<String> {
    value.map_or_default(|ids| ids.iter().map(wrap_id).collect())
}

/// A message's listing snippet: `preview_text` over the text body, else
/// `preview_html` over the HTML body. Inbound and outbound both derive it
/// here, so the same body lists the same way whichever way it travelled.
#[must_use]
pub fn preview(text: Option<&str>, html: Option<&str>) -> String {
    match text {
        Some(text) => preview_text(text, PREVIEW_CHARS).into_owned(),
        None => html.map_or_default(|html| preview_html(html, PREVIEW_CHARS)),
    }
}

/// Concatenates every part's text with `\n` (A5); `None` when there are no
/// parts of this kind.
fn join_body_parts<'a>(parts: impl Iterator<Item = MessagePart<'a>>) -> Option<String> {
    let joined = parts
        .filter_map(|part| part.text())
        .collect::<Vec<_>>()
        .join("\n");
    (!joined.is_empty()).then_some(joined)
}

/// Builds the message-level `headers` map from the raw header text
/// (`raw_name`/`raw_value`, so values keep their original encoding rather than
/// `mail-parser`'s structured decode), truncating each name/value to its cap
/// and stopping once `HEADERS_BUDGET` is reached. Later headers with the
/// same name overwrite earlier ones.
fn collect_headers(message: &MimeMessage<'_>) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    let mut budget = 0usize;
    for header in message.headers() {
        if budget >= HEADERS_BUDGET {
            break;
        }
        let name = truncate_bytes(header.raw_name().trim(), HEADER_NAME_MAX);
        let value = String::from_utf8_lossy(header.raw_value());
        let value = truncate_bytes(value.trim(), HEADER_VALUE_MAX);
        budget = budget
            .saturating_add(name.len())
            .saturating_add(value.len());
        headers.insert(name, value);
    }
    headers
}

/// Normalizes a `Content-Type` to a lowercase `type/subtype` token within
/// the size cap, falling back to [`DEFAULT_CONTENT_TYPE`] for anything
/// missing, oversized, or containing whitespace/control characters — so a
/// hostile inbound content type can never make a later `PutObject` fail to
/// build.
fn normalize_content_type(content_type: Option<ContentType<'_>>) -> String {
    let Some(content_type) = content_type else {
        return DEFAULT_CONTENT_TYPE.to_owned();
    };
    let mut value = content_type.subtype().map_or_else(
        || content_type.ctype().to_owned(),
        |subtype| format!("{}/{}", content_type.ctype(), subtype),
    );
    value.make_ascii_lowercase();
    let valid = value.len() <= NORMALIZED_CONTENT_TYPE_MAX_BYTES
        && value.contains('/')
        && !value.chars().any(|c| c.is_control() || c.is_whitespace());
    if valid {
        value
    } else {
        DEFAULT_CONTENT_TYPE.to_owned()
    }
}

/// `inline` when the `Content-Disposition` says so (case-insensitively),
/// else `attachment`, the disposition default.
fn normalized_disposition(part: &MessagePart<'_>) -> ContentDisposition {
    let is_inline = part
        .content_disposition()
        .is_some_and(|cd| cd.ctype().eq_ignore_ascii_case("inline"));
    if is_inline {
        ContentDisposition::Inline
    } else {
        ContentDisposition::Attachment
    }
}

/// A filename for a nested `message/rfc822` part: the inner
/// message's own subject, sanitized to strip control characters and capped
/// at `ATTACHMENT_FIELD_MAX` bytes (leaving room for the `.eml` suffix),
/// else `"message"` when the inner subject is absent or blank.
fn nested_message_filename(inner: Option<MessageRef<'_>>) -> String {
    let subject = inner
        .and_then(|inner| inner.subject())
        .map(str::trim)
        .filter(|subject| !subject.is_empty())
        .unwrap_or("message");
    let sanitized: String = subject.chars().filter(|c| !c.is_control()).collect();
    format!(
        "{}.eml",
        truncate_bytes(&sanitized, ATTACHMENT_FIELD_MAX.saturating_sub(4))
    )
}

/// The top-level message's attachment parts, in document order: every part
/// `mail-parser` lists as an attachment, plus inline media shown in a body
/// (`PartRole::MediaBody`). RFC 8621 leaves inline media shown in both
/// bodies out of `attachments()`, but its bytes are only reachable here, so
/// an inline image in `multipart/mixed` or a `cid:` target is still kept.
/// Parts of nested messages are excluded; the nested message is one part.
fn attachment_parts<'m>(message: &'m MimeMessage<'_>) -> impl Iterator<Item = MessagePart<'m>> {
    message
        .root()
        .parts()
        .filter(|part| part.is_attachment() || part.role() == PartRole::MediaBody)
}

/// Builds one kept attachment's metadata and bytes. A nested
/// `message/rfc822` part is stored as its own raw bytes under a synthesized
/// filename and content type; inner parts are never flattened.
fn build_attachment(part: &MessagePart<'_>) -> ParsedAttachment {
    let content_disposition = normalized_disposition(part);
    let content_id = part
        .content_id()
        .map(|id| truncate_bytes(id, ATTACHMENT_FIELD_MAX));
    let bytes = Bytes::copy_from_slice(&part.decoded());

    if part.is_message() {
        return ParsedAttachment {
            filename: Some(nested_message_filename(part.nested())),
            content_type: "message/rfc822".to_owned(),
            content_disposition,
            content_id,
            bytes,
        };
    }

    ParsedAttachment {
        filename: part
            .attachment_name()
            .map(|name| truncate_bytes(name, ATTACHMENT_FIELD_MAX)),
        content_type: normalize_content_type(part.content_type()),
        content_disposition,
        content_id,
        bytes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ATTACHMENTS_MAX;

    fn fixture(bytes: &[u8]) -> ParsedInbound {
        parse_inbound(bytes).unwrap()
    }

    #[test]
    fn plain_text_message() {
        let parsed = fixture(include_bytes!("../tests/fixtures/mail/plain.eml"));
        assert_eq!(parsed.message.from, "Alice Sender <alice@example.com>");
        assert_eq!(parsed.message.to, ["Bob Recipient <bob@example.com>"]);
        assert_eq!(parsed.message.subject, "Plain text hello");
        assert_eq!(parsed.message.rfc_message_id, "<plain-1@example.com>");
        assert!(parsed.content.text.unwrap().contains("Hello Bob"));
        assert!(parsed.content.html.is_none());
        assert!(parsed.attachments.is_empty());
        assert!(!parsed.message.attachments_truncated);
    }

    #[test]
    fn multipart_alternative_keeps_both_bodies() {
        let parsed = fixture(include_bytes!(
            "../tests/fixtures/mail/multipart-alternative.eml"
        ));
        assert_eq!(parsed.content.text.unwrap().trim(), "Plain body.");
        assert!(parsed.content.html.unwrap().contains("HTML body."));
    }

    #[test]
    fn attachment_with_content_id() {
        let parsed = fixture(include_bytes!(
            "../tests/fixtures/mail/attachment-content-id.eml"
        ));
        assert_eq!(parsed.attachments.len(), 1);
        let attachment = &parsed.attachments[0];
        assert_eq!(attachment.content_id.as_deref(), Some("logo123"));
        assert_eq!(attachment.content_disposition, ContentDisposition::Inline);
        assert_eq!(attachment.content_type, "image/png");
        assert_eq!(attachment.filename.as_deref(), Some("logo.png"));
        assert_eq!(attachment.bytes.as_ref(), b"hello world");
    }

    #[test]
    fn reply_captures_in_reply_to_and_references() {
        let parsed = fixture(include_bytes!(
            "../tests/fixtures/mail/reply-references.eml"
        ));
        assert_eq!(
            parsed.message.in_reply_to.as_deref(),
            Some("<plain-1@example.com>")
        );
        assert_eq!(
            parsed.content.references,
            ["<root-0@example.com>", "<plain-1@example.com>"]
        );
    }

    /// The message's own `Message-ID` is capped to `REFERENCES_MAX_BYTES` at
    /// parse time, mirroring `id_list` for `References`/`In-Reply-To`. Without
    /// this cap an oversized `Message-ID` is persisted verbatim into the
    /// DynamoDB `Put` item, exceeding the 400 KB per-item limit and yielding
    /// a permanent `TransactionCanceledException` that silently drops the
    /// message (the S3 content document is already written and orphaned).
    /// The `<>` wrapping survives truncation.
    #[test]
    fn a_giant_message_id_is_truncated_to_the_per_entry_cap() {
        let giant_id = "a".repeat(500_000);
        let raw = format!(
            "From: a@example.com\r\nTo: b@example.com\r\n\
             Subject: cap\r\nMessage-ID: <{giant_id}@example.com>\r\n\
             MIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nbody\r\n"
        );
        let parsed = parse_inbound(raw.as_bytes()).unwrap();
        let id = &parsed.message.rfc_message_id;
        assert_eq!(id.len(), REFERENCES_MAX_BYTES);
        assert!(id.starts_with('<'));
        assert!(id.ends_with('>'));
    }

    /// A `References` id larger than the per-entry cap is truncated to it at
    /// parse time, so a single oversized id (still under the raw receive
    /// limit) can never push the content document past the read cap after
    /// JSON-escaping. The `<>` wrapping survives truncation.
    #[test]
    fn a_giant_references_id_is_truncated_to_the_per_entry_cap() {
        let giant_id = "\0".repeat(5_000);
        let raw = format!(
            "From: a@example.com\r\nTo: b@example.com\r\n\
             Subject: cap\r\nMessage-ID: <m@example.com>\r\n\
             References: <{giant_id}>\r\nMIME-Version: 1.0\r\n\
             Content-Type: text/plain; charset=utf-8\r\n\r\nbody\r\n"
        );
        let parsed = parse_inbound(raw.as_bytes()).unwrap();
        assert_eq!(parsed.content.references.len(), 1);
        let id = &parsed.content.references[0];
        assert_eq!(id.len(), REFERENCES_MAX_BYTES);
        assert!(id.starts_with('<'));
        assert!(id.ends_with('>'));
    }

    #[test]
    fn inline_text_parts_are_concatenated_with_newline() {
        let parsed = fixture(include_bytes!(
            "../tests/fixtures/mail/inline-text-parts.eml"
        ));
        assert_eq!(parsed.content.text.unwrap(), "First part.\nSecond part.");
    }

    #[test]
    fn nested_message_is_stored_whole_not_flattened() {
        let parsed = fixture(include_bytes!("../tests/fixtures/mail/nested-rfc822.eml"));
        assert_eq!(parsed.attachments.len(), 1);
        let attachment = &parsed.attachments[0];
        assert_eq!(attachment.content_type, "message/rfc822");
        assert_eq!(
            attachment.filename.as_deref(),
            Some("Original subject line.eml")
        );
        let inner = std::str::from_utf8(&attachment.bytes).unwrap();
        assert!(inner.contains("This is the original nested message body."));
    }

    #[test]
    fn rfc2231_encoded_filename_is_decoded() {
        let parsed = fixture(include_bytes!(
            "../tests/fixtures/mail/encoded-word-filename.eml"
        ));
        assert_eq!(parsed.attachments.len(), 1);
        assert_eq!(parsed.attachments[0].filename.as_deref(), Some("été.pdf"));
    }

    #[test]
    fn attachment_with_no_filename_is_omitted() {
        let parsed = fixture(include_bytes!("../tests/fixtures/mail/no-filename.eml"));
        assert_eq!(parsed.attachments.len(), 1);
        assert_eq!(parsed.attachments[0].filename, None);
        assert_eq!(
            parsed.attachments[0].content_type,
            "application/octet-stream"
        );
    }

    #[test]
    fn malformed_message_is_a_parse_error() {
        let error =
            parse_inbound(include_bytes!("../tests/fixtures/mail/malformed.eml")).unwrap_err();
        assert!(matches!(error, ParseError::Malformed));
    }

    #[test]
    fn hostile_content_type_falls_back_to_octet_stream() {
        let parsed = fixture(include_bytes!(
            "../tests/fixtures/mail/hostile-content-type.eml"
        ));
        assert_eq!(parsed.attachments.len(), 1);
        assert_eq!(
            parsed.attachments[0].content_type,
            "application/octet-stream"
        );
    }

    #[test]
    fn empty_input_is_malformed() {
        let error = parse_inbound(b"").unwrap_err();
        assert!(matches!(error, ParseError::Malformed));
    }

    /// Only the first 100 attachment parts are kept; the rest are
    /// signaled by `attachments_truncated` and reachable only in the raw MIME.
    #[test]
    fn more_than_100_attachments_are_truncated_at_selection() {
        use std::fmt::Write as _;

        let mut raw = String::from(
            "From: alice@example.com\r\nTo: bob@example.com\r\nSubject: many parts\r\nMessage-ID: <many-1@example.com>\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"b\"\r\n\r\n",
        );
        for i in 0..150 {
            write!(
                raw,
                "--b\r\nContent-Type: application/octet-stream\r\nContent-Transfer-Encoding: base64\r\nContent-Disposition: attachment; filename=\"part{i}.bin\"\r\n\r\naGVsbG8=\r\n"
            ).unwrap();
        }
        raw.push_str("--b--\r\n");

        let parsed = parse_inbound(raw.as_bytes()).unwrap();
        assert_eq!(parsed.attachments.len(), ATTACHMENTS_MAX);
        assert!(parsed.message.attachments_truncated);
    }

    #[test]
    fn addresses_and_headers_stay_within_caps() {
        let parsed = fixture(include_bytes!("../tests/fixtures/mail/plain.eml"));
        assert!(parsed.content.headers.contains_key("Subject"));
        assert!(parsed.content.headers.contains_key("From"));
    }

    /// A 1 MB body, generated at test time.
    #[test]
    fn one_megabyte_body_is_preserved_without_truncation() {
        let body = "A".repeat(1_000_000);
        let raw = format!(
            "From: alice@example.com\r\nTo: bob@example.com\r\nSubject: big body\r\nMessage-ID: <big-body-1@example.com>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n{body}"
        );
        let parsed = parse_inbound(raw.as_bytes()).unwrap();
        assert_eq!(parsed.content.text.unwrap().len(), 1_000_000);
    }

    /// A ≈ 30 MB message, generated at test time.
    #[test]
    fn thirty_megabyte_attachment_parses_without_panicking() {
        let payload = "A".repeat(30_000_000);
        let raw = format!(
            "From: alice@example.com\r\nTo: bob@example.com\r\nSubject: big attachment\r\nMessage-ID: <big-att-1@example.com>\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"b\"\r\n\r\n--b\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nsmall body\r\n--b\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"big.bin\"\r\n\r\n{payload}\r\n--b--\r\n"
        );
        let parsed = parse_inbound(raw.as_bytes()).unwrap();
        assert_eq!(parsed.attachments.len(), 1);
        assert_eq!(parsed.attachments[0].bytes.len(), 30_000_000);
    }

    /// A text-only message must not synthesize an `html` body from
    /// `mail-parser`'s "fall back to the other kind" convenience — see the
    /// comment on `parse_inbound`'s body extraction.
    #[test]
    fn text_only_message_has_no_html_fallback() {
        let parsed = fixture(include_bytes!("../tests/fixtures/mail/plain.eml"));
        assert!(parsed.content.html.is_none());
        assert!(parsed.content.text.is_some());
    }

    /// An inline non-text part in a `multipart/mixed` message is placed in
    /// `text_bodies()` by `mail-parser`, but it is not a genuine text part.
    /// `is_text_html()` only matches `PartType::Html`, so the old
    /// `!part.is_text_html()` filter let such parts through; their decoded
    /// bytes are valid UTF-8 (SVG XML always is; the base64 `image/png` here
    /// decodes to `hello`), so `join_body_parts` concatenated them into
    /// `content.text` after the real body. The inline images must be kept
    /// only as attachments, never appended to the plain text body — and the
    /// fix must hold regardless of `Content-Transfer-Encoding`.
    #[test]
    fn inline_image_in_multipart_mixed_is_not_appended_to_text_body() {
        let parsed = fixture(include_bytes!(
            "../tests/fixtures/mail/inline-image-mixed.eml"
        ));
        assert_eq!(parsed.content.text.as_deref(), Some("Hello body."));
        assert_eq!(parsed.message.preview, "Hello body.");
        assert!(parsed.content.html.is_none());

        assert_eq!(parsed.attachments.len(), 2);

        let svg = &parsed.attachments[0];
        assert_eq!(svg.content_type, "image/svg+xml");
        assert_eq!(svg.content_disposition, ContentDisposition::Inline);
        assert_eq!(svg.content_id.as_deref(), Some("badge123"));
        assert_eq!(svg.filename.as_deref(), Some("badge.svg"));
        assert!(std::str::from_utf8(&svg.bytes).unwrap().contains("<svg"));

        let png = &parsed.attachments[1];
        assert_eq!(png.content_type, "image/png");
        assert_eq!(png.content_disposition, ContentDisposition::Inline);
        assert_eq!(png.content_id.as_deref(), Some("dot123"));
        assert_eq!(png.filename.as_deref(), Some("dot.png"));
        assert_eq!(png.bytes.as_ref(), b"hello");
    }

    /// An inline image ahead of the text is the first entry in
    /// `text_bodies()`, which is all `body_preview` reads, so the preview came
    /// back empty while the text body was correct.
    #[test]
    fn inline_image_before_the_text_leaves_text_and_preview_intact() {
        let parsed = fixture(include_bytes!(
            "../tests/fixtures/mail/inline-image-first.eml"
        ));
        assert_eq!(parsed.content.text.as_deref(), Some("Hello body."));
        assert_eq!(parsed.message.preview, "Hello body.");
        assert_eq!(parsed.attachments.len(), 1);
    }
}
