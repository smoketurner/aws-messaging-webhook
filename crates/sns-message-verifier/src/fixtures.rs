//! Test fixtures: throwaway RSA keys, self-signed certificates, and signed
//! SNS envelope bodies, so consumers can exercise verification end-to-end
//! without AWS. Gated behind the `test-fixtures` feature — never enable it in
//! a production build.

#![expect(
    clippy::unwrap_used,
    clippy::missing_panics_doc,
    reason = "test fixtures panic on setup failure by design"
)]

use std::str::FromStr;
use std::time::{Duration, SystemTime};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rsa::PrivateKey;
use rsa::pkcs8::EncodePublicKey;
use rsa::signature::{SignatureEncoding, Signer};
use serde_json::{Value, json};
use sha1::Sha1;
use sha2::Sha256;
use x509_cert::builder::profile::cabf::Root;
use x509_cert::builder::{Builder, CertificateBuilder};
use x509_cert::der::EncodePem;
use x509_cert::name::Name;
use x509_cert::serial_number::SerialNumber;
use x509_cert::spki::SubjectPublicKeyInfoOwned;
use x509_cert::time::{Time, Validity};

use crate::canonical::build_string_to_sign;
use crate::envelope::SnsEnvelope;

pub struct SnsFixture {
    pub private_key: PrivateKey,
    pub cert_pem: String,
}

impl SnsFixture {
    #[must_use]
    pub fn new() -> Self {
        Self::with_validity(Validity::from_now(Duration::from_hours(1)).unwrap())
    }

    #[must_use]
    pub fn expired() -> Self {
        let not_before = SystemTime::now()
            .checked_sub(Duration::from_hours(2))
            .unwrap();
        let not_after = SystemTime::now()
            .checked_sub(Duration::from_hours(1))
            .unwrap();
        Self::with_validity(Validity::new(
            Time::try_from(not_before).unwrap(),
            Time::try_from(not_after).unwrap(),
        ))
    }

    #[must_use]
    pub fn not_yet_valid() -> Self {
        let not_before = SystemTime::now()
            .checked_add(Duration::from_hours(1))
            .unwrap();
        let not_after = SystemTime::now()
            .checked_add(Duration::from_hours(2))
            .unwrap();
        Self::with_validity(Validity::new(
            Time::try_from(not_before).unwrap(),
            Time::try_from(not_after).unwrap(),
        ))
    }

    fn with_validity(validity: Validity) -> Self {
        let mut rng = rand::rng();
        let private_key = PrivateKey::new(&mut rng, 2048).unwrap();

        let public_key_der = private_key.to_public_key().to_public_key_der().unwrap();
        let spki = SubjectPublicKeyInfoOwned::try_from(public_key_der.as_bytes()).unwrap();
        let signer = rsa::pkcs1v15::SigningKey::<Sha256>::new(private_key.clone());
        let profile = Root::new(
            false,
            Name::from_str("CN=sns-message-verifier test,O=sns-message-verifier,C=US").unwrap(),
        )
        .unwrap();
        let builder =
            CertificateBuilder::new(profile, SerialNumber::from(1u32), validity, spki).unwrap();
        let cert = builder
            .build::<_, rsa::pkcs1v15::Signature>(&signer)
            .unwrap();
        let cert_pem = cert.to_pem(x509_cert::der::pem::LineEnding::LF).unwrap();

        Self {
            private_key,
            cert_pem,
        }
    }

    /// Signs `envelope` in place: computes the canonical string, signs it with
    /// this fixture's key at the given `SignatureVersion`, and sets the
    /// `Signature`/`SignatureVersion` fields.
    pub fn sign(&self, envelope: &mut Value, signature_version: &str) {
        envelope["SignatureVersion"] = json!(signature_version);
        let parsed: SnsEnvelope = serde_json::from_value(envelope.clone()).unwrap();
        let canonical = build_string_to_sign(&parsed).unwrap();

        let signature_b64 = if signature_version == "1" {
            let key = rsa::pkcs1v15::SigningKey::<Sha1>::new(self.private_key.clone());
            let signature: rsa::pkcs1v15::Signature = key.sign(canonical.as_bytes());
            STANDARD.encode(signature.to_bytes())
        } else {
            let key = rsa::pkcs1v15::SigningKey::<Sha256>::new(self.private_key.clone());
            let signature: rsa::pkcs1v15::Signature = key.sign(canonical.as_bytes());
            STANDARD.encode(signature.to_bytes())
        };
        envelope["Signature"] = json!(signature_b64);
    }
}

impl Default for SnsFixture {
    fn default() -> Self {
        Self::new()
    }
}

/// A plausible `Notification` body pointing at `cert_url`; sign before use.
#[must_use]
pub fn notification(cert_url: &str) -> Value {
    json!({
        "Type": "Notification",
        "MessageId": "165545c9-2a5c-472c-8df2-7ff2be2b3b1b",
        "TopicArn": "arn:aws:sns:us-east-1:123456789012:test-topic",
        "Subject": "test subject",
        "Message": "{\"hello\":\"world\"}",
        "Timestamp": "2026-08-03T19:12:52.000Z",
        "SignatureVersion": "1",
        "Signature": "",
        "SigningCertURL": cert_url,
        "UnsubscribeURL": "https://sns.us-east-1.amazonaws.com/?Action=Unsubscribe"
    })
}

/// A plausible `SubscriptionConfirmation` body; sign before use.
#[must_use]
pub fn subscription_confirmation(cert_url: &str) -> Value {
    json!({
        "Type": "SubscriptionConfirmation",
        "MessageId": "436b8b2e-9b0f-49c8-9b6e-5d1a2f7c8e9a",
        "TopicArn": "arn:aws:sns:us-east-1:123456789012:test-topic",
        "Message": "You have chosen to subscribe to the topic.",
        "Timestamp": "2026-08-03T19:12:52.000Z",
        "SignatureVersion": "1",
        "Signature": "",
        "SigningCertURL": cert_url,
        "SubscribeURL": "https://sns.us-east-1.amazonaws.com/?Action=ConfirmSubscription&Token=abc",
        "Token": "abc123"
    })
}
