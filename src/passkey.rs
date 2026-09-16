// Minimal pure-Rust WebAuthn relying party (the server side of "passkeys").
//
// Scope on purpose is small so we don't drag in OpenSSL:
//   * only ES256 (COSE alg -7 / P-256) — the default of every platform
//     authenticator (Windows Hello, Android, iOS, security keys);
//   * attestation is treated as "none" — we never verify a manufacturer cert
//     chain (passkeys use "none" anyway), we only pull the public key out.
//
// The two functions that matter — verify_registration and verify_assertion —
// are plain, side-effect-free, and unit-tested with a software authenticator.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use p256::ecdsa::signature::Verifier;
use p256::ecdsa::{Signature, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

// ---------- small helpers ----------

pub fn b64url_encode(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Decode base64url, tolerating stray padding some clients add.
pub fn b64url_decode(s: &str) -> Result<Vec<u8>, String> {
    let s = s.trim_end_matches('=');
    URL_SAFE_NO_PAD
        .decode(s.as_bytes())
        .map_err(|e| format!("bad base64url: {e}"))
}

pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(bytes);
    h.finalize().into()
}

/// 32 bytes of cryptographically-strong randomness for a challenge.
pub fn random_challenge() -> Vec<u8> {
    let mut buf = [0u8; 32];
    getrandom::fill(&mut buf).expect("system RNG unavailable");
    buf.to_vec()
}

// ---------- stored credential ----------

/// A registered passkey, as we keep it on disk (inside the User record).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoredPasskey {
    /// Credential id, base64url.
    pub cred_id: String,
    /// Public key as uncompressed SEC1 point (0x04 || X || Y), base64url.
    pub public_key: String,
    /// Signature counter last seen (0 if the authenticator doesn't use one).
    pub sign_count: u32,
    /// Human label ("этот ноутбук", "телефон"…).
    pub label: String,
    pub created_ms: u64,
}

// ---------- what the browser sends back ----------

#[derive(Debug, Deserialize)]
pub struct RegistrationCredential {
    #[serde(rename = "rawId")]
    pub raw_id: String,
    pub response: RegistrationResponse,
}

#[derive(Debug, Deserialize)]
pub struct RegistrationResponse {
    #[serde(rename = "clientDataJSON")]
    pub client_data_json: String,
    #[serde(rename = "attestationObject")]
    pub attestation_object: String,
}

#[derive(Debug, Deserialize)]
pub struct AssertionCredential {
    #[serde(rename = "rawId")]
    pub raw_id: String,
    pub response: AssertionResponse,
}

#[derive(Debug, Deserialize)]
pub struct AssertionResponse {
    #[serde(rename = "clientDataJSON")]
    pub client_data_json: String,
    #[serde(rename = "authenticatorData")]
    pub authenticator_data: String,
    pub signature: String,
}

// ---------- clientDataJSON ----------

#[derive(Debug, Deserialize)]
struct ClientData {
    #[serde(rename = "type")]
    type_: String,
    challenge: String,
    origin: String,
}

/// Validate the collected client data for the given ceremony type.
fn check_client_data(
    raw: &[u8],
    expected_type: &str,
    rp_id: &str,
    challenge: &[u8],
) -> Result<(), String> {
    let cd: ClientData =
        serde_json::from_slice(raw).map_err(|e| format!("clientDataJSON parse: {e}"))?;
    if cd.type_ != expected_type {
        return Err(format!("wrong type: {} != {}", cd.type_, expected_type));
    }
    let got = b64url_decode(&cd.challenge)?;
    if got != challenge {
        return Err("challenge mismatch".into());
    }
    if origin_host(&cd.origin) != rp_id {
        return Err(format!("origin {} not allowed for rp_id {}", cd.origin, rp_id));
    }
    Ok(())
}

/// Extract the host (no scheme, no port) from an origin like `http://localhost:4000`.
fn origin_host(origin: &str) -> String {
    let no_scheme = origin.split("://").nth(1).unwrap_or(origin);
    let host = no_scheme.split('/').next().unwrap_or(no_scheme);
    host.split(':').next().unwrap_or(host).to_string()
}

// ---------- authenticatorData ----------

const FLAG_UP: u8 = 0x01; // user present
const FLAG_AT: u8 = 0x40; // attested credential data present

struct AuthData {
    rp_id_hash: [u8; 32],
    flags: u8,
    sign_count: u32,
    /// (credential_id, cose_public_key_bytes) — only when AT flag is set.
    attested: Option<(Vec<u8>, Vec<u8>)>,
}

fn parse_auth_data(bytes: &[u8]) -> Result<AuthData, String> {
    if bytes.len() < 37 {
        return Err("authData too short".into());
    }
    let mut rp_id_hash = [0u8; 32];
    rp_id_hash.copy_from_slice(&bytes[0..32]);
    let flags = bytes[32];
    let sign_count = u32::from_be_bytes([bytes[33], bytes[34], bytes[35], bytes[36]]);

    let attested = if flags & FLAG_AT != 0 {
        // aaguid(16) | credIdLen(2) | credId(L) | COSE key(CBOR, rest)
        if bytes.len() < 55 {
            return Err("authData missing attested credential data".into());
        }
        let cred_len = u16::from_be_bytes([bytes[53], bytes[54]]) as usize;
        let key_start = 55 + cred_len;
        if bytes.len() < key_start {
            return Err("authData credential id truncated".into());
        }
        let cred_id = bytes[55..key_start].to_vec();
        let cose = bytes[key_start..].to_vec();
        Some((cred_id, cose))
    } else {
        None
    };

    Ok(AuthData {
        rp_id_hash,
        flags,
        sign_count,
        attested,
    })
}

// ---------- COSE EC2 public key ----------

/// Pull the (x, y) affine coordinates out of a COSE_Key for an ES256/P-256 key.
fn cose_es256_xy(cose: &[u8]) -> Result<([u8; 32], [u8; 32]), String> {
    use ciborium::value::Value;
    let val: Value =
        ciborium::from_reader(cose).map_err(|e| format!("COSE key parse: {e}"))?;
    let map = match val {
        Value::Map(m) => m,
        _ => return Err("COSE key is not a map".into()),
    };

    let get_int = |key: i128| -> Option<&Value> {
        map.iter().find_map(|(k, v)| match k {
            Value::Integer(i) if i128::from(*i) == key => Some(v),
            _ => None,
        })
    };
    let as_i128 = |v: &Value| -> Option<i128> {
        match v {
            Value::Integer(i) => Some(i128::from(*i)),
            _ => None,
        }
    };
    let as_bytes = |v: &Value| -> Option<Vec<u8>> {
        match v {
            Value::Bytes(b) => Some(b.clone()),
            _ => None,
        }
    };

    // kty(1) == EC2(2), alg(3) == ES256(-7), crv(-1) == P-256(1)
    if get_int(1).and_then(as_i128) != Some(2) {
        return Err("COSE key is not EC2".into());
    }
    if get_int(3).and_then(as_i128) != Some(-7) {
        return Err("COSE key alg is not ES256".into());
    }
    if get_int(-1).and_then(as_i128) != Some(1) {
        return Err("COSE key curve is not P-256".into());
    }
    let x = get_int(-2).and_then(as_bytes).ok_or("COSE key missing x")?;
    let y = get_int(-3).and_then(as_bytes).ok_or("COSE key missing y")?;
    if x.len() != 32 || y.len() != 32 {
        return Err("COSE key coordinate not 32 bytes".into());
    }
    let mut xa = [0u8; 32];
    let mut ya = [0u8; 32];
    xa.copy_from_slice(&x);
    ya.copy_from_slice(&y);
    Ok((xa, ya))
}

/// Build the uncompressed SEC1 encoding (0x04 || X || Y) from coordinates.
fn sec1_from_xy(x: &[u8; 32], y: &[u8; 32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(65);
    out.push(0x04);
    out.extend_from_slice(x);
    out.extend_from_slice(y);
    out
}

// ---------- the two ceremonies ----------

/// Verify a registration ceremony and produce the credential to store.
pub fn verify_registration(
    rp_id: &str,
    challenge: &[u8],
    cred: &RegistrationCredential,
    now_ms: u64,
    label: String,
) -> Result<StoredPasskey, String> {
    let client_data = b64url_decode(&cred.response.client_data_json)?;
    check_client_data(&client_data, "webauthn.create", rp_id, challenge)?;

    let att_obj = b64url_decode(&cred.response.attestation_object)?;
    // attestationObject is a CBOR map; we only need its "authData".
    let att: ciborium::value::Value =
        ciborium::from_reader(&att_obj[..]).map_err(|e| format!("attestationObject parse: {e}"))?;
    let auth_data_bytes = match att {
        ciborium::value::Value::Map(m) => m
            .into_iter()
            .find_map(|(k, v)| match (k, v) {
                (ciborium::value::Value::Text(t), ciborium::value::Value::Bytes(b))
                    if t == "authData" =>
                {
                    Some(b)
                }
                _ => None,
            })
            .ok_or("attestationObject has no authData")?,
        _ => return Err("attestationObject is not a map".into()),
    };

    let auth = parse_auth_data(&auth_data_bytes)?;
    if auth.rp_id_hash != sha256(rp_id.as_bytes()) {
        return Err("rpIdHash mismatch".into());
    }
    if auth.flags & FLAG_UP == 0 {
        return Err("user-presence flag not set".into());
    }
    let (cred_id, cose) = auth
        .attested
        .ok_or("no attested credential data in authData")?;

    let (x, y) = cose_es256_xy(&cose)?;
    let sec1 = sec1_from_xy(&x, &y);
    // Sanity-check the point actually decodes to a valid P-256 key.
    VerifyingKey::from_sec1_bytes(&sec1).map_err(|e| format!("invalid public key: {e}"))?;

    // Make sure the credential id the browser reported matches authData.
    if b64url_decode(&cred.raw_id)? != cred_id {
        return Err("rawId does not match authData credential id".into());
    }

    Ok(StoredPasskey {
        cred_id: b64url_encode(&cred_id),
        public_key: b64url_encode(&sec1),
        sign_count: auth.sign_count,
        label,
        created_ms: now_ms,
    })
}

/// Verify an authentication ceremony against a stored credential.
/// Returns the new signature counter on success.
pub fn verify_assertion(
    rp_id: &str,
    challenge: &[u8],
    stored: &StoredPasskey,
    cred: &AssertionCredential,
) -> Result<u32, String> {
    // The assertion must be for the credential we expect.
    if cred.raw_id.trim_end_matches('=') != stored.cred_id {
        return Err("assertion is for a different credential".into());
    }

    let client_data = b64url_decode(&cred.response.client_data_json)?;
    check_client_data(&client_data, "webauthn.get", rp_id, challenge)?;

    let auth_data = b64url_decode(&cred.response.authenticator_data)?;
    let auth = parse_auth_data(&auth_data)?;
    if auth.rp_id_hash != sha256(rp_id.as_bytes()) {
        return Err("rpIdHash mismatch".into());
    }
    if auth.flags & FLAG_UP == 0 {
        return Err("user-presence flag not set".into());
    }

    // Signed message is authenticatorData || SHA-256(clientDataJSON).
    let mut signed = auth_data.clone();
    signed.extend_from_slice(&sha256(&client_data));

    let sec1 = b64url_decode(&stored.public_key)?;
    let vk = VerifyingKey::from_sec1_bytes(&sec1)
        .map_err(|e| format!("stored public key invalid: {e}"))?;
    let sig_der = b64url_decode(&cred.response.signature)?;
    let sig = Signature::from_der(&sig_der).map_err(|e| format!("bad signature DER: {e}"))?;
    vk.verify(&signed, &sig)
        .map_err(|_| "signature verification failed".to_string())?;

    // Clone / replay hint: counter must not go backwards (0 means "unused").
    if stored.sign_count != 0 && auth.sign_count != 0 && auth.sign_count <= stored.sign_count {
        return Err("signature counter did not increase (possible cloned key)".into());
    }

    Ok(auth.sign_count)
}

// ---------- tests: a software authenticator drives the real crypto ----------

#[cfg(test)]
mod tests {
    use super::*;
    use ciborium::value::{Integer, Value};
    use p256::ecdsa::signature::Signer;
    use p256::ecdsa::{Signature, SigningKey};

    const RP_ID: &str = "localhost";
    const ORIGIN: &str = "http://localhost:4000";

    fn cbor(value: &Value) -> Vec<u8> {
        let mut out = Vec::new();
        ciborium::into_writer(value, &mut out).unwrap();
        out
    }

    /// Build the raw authenticatorData structure.
    fn make_auth_data(flags: u8, sign_count: u32, attested: Option<(&[u8], &[u8])>) -> Vec<u8> {
        let mut d = Vec::new();
        d.extend_from_slice(&sha256(RP_ID.as_bytes()));
        d.push(flags);
        d.extend_from_slice(&sign_count.to_be_bytes());
        if let Some((cred_id, cose)) = attested {
            d.extend_from_slice(&[0u8; 16]); // aaguid
            d.extend_from_slice(&(cred_id.len() as u16).to_be_bytes());
            d.extend_from_slice(cred_id);
            d.extend_from_slice(cose);
        }
        d
    }

    fn client_data(type_: &str, challenge: &[u8]) -> String {
        format!(
            r#"{{"type":"{}","challenge":"{}","origin":"{}"}}"#,
            type_,
            b64url_encode(challenge),
            ORIGIN
        )
    }

    /// A fixed test authenticator: one P-256 key, one credential id.
    fn authenticator() -> (SigningKey, Vec<u8>, Vec<u8>) {
        let signing = SigningKey::from_bytes(&[7u8; 32].into()).unwrap();
        let vk = signing.verifying_key();
        let point = vk.to_sec1_point(false); // 0x04 || X || Y
        let bytes = point.as_bytes();
        let x = bytes[1..33].to_vec();
        let y = bytes[33..65].to_vec();
        let cose = cbor(&Value::Map(vec![
            (Value::Integer(Integer::from(1i64)), Value::Integer(Integer::from(2i64))), // kty EC2
            (Value::Integer(Integer::from(3i64)), Value::Integer(Integer::from(-7i64))), // alg ES256
            (Value::Integer(Integer::from(-1i64)), Value::Integer(Integer::from(1i64))), // crv P-256
            (Value::Integer(Integer::from(-2i64)), Value::Bytes(x)),
            (Value::Integer(Integer::from(-3i64)), Value::Bytes(y)),
        ]));
        (signing, b"credential-0001".to_vec(), cose)
    }

    fn register(challenge: &[u8], cred_id: &[u8], cose: &[u8]) -> RegistrationCredential {
        let auth_data = make_auth_data(FLAG_UP | FLAG_AT, 0, Some((cred_id, cose)));
        let att = cbor(&Value::Map(vec![
            (Value::Text("fmt".into()), Value::Text("none".into())),
            (Value::Text("attStmt".into()), Value::Map(vec![])),
            (Value::Text("authData".into()), Value::Bytes(auth_data)),
        ]));
        RegistrationCredential {
            raw_id: b64url_encode(cred_id),
            response: RegistrationResponse {
                client_data_json: b64url_encode(client_data("webauthn.create", challenge).as_bytes()),
                attestation_object: b64url_encode(&att),
            },
        }
    }

    fn assert_login(
        signing: &SigningKey,
        challenge: &[u8],
        cred_id: &[u8],
        sign_count: u32,
    ) -> AssertionCredential {
        let auth_data = make_auth_data(FLAG_UP, sign_count, None);
        let client = client_data("webauthn.get", challenge);
        let mut signed = auth_data.clone();
        signed.extend_from_slice(&sha256(client.as_bytes()));
        let sig: Signature = signing.sign(&signed);
        AssertionCredential {
            raw_id: b64url_encode(cred_id),
            response: AssertionResponse {
                client_data_json: b64url_encode(client.as_bytes()),
                authenticator_data: b64url_encode(&auth_data),
                signature: b64url_encode(sig.to_der().as_bytes()),
            },
        }
    }

    #[test]
    fn full_round_trip() {
        let (signing, cred_id, cose) = authenticator();

        // Registration.
        let reg_challenge = b"registration-challenge-000000000".to_vec();
        let reg = register(&reg_challenge, &cred_id, &cose);
        let stored = verify_registration(RP_ID, &reg_challenge, &reg, 123, "test".into())
            .expect("registration should verify");
        assert_eq!(stored.cred_id, b64url_encode(&cred_id));
        assert_eq!(stored.sign_count, 0);

        // Login with a real signature.
        let login_challenge = b"login-challenge-0000000000000001".to_vec();
        let assertion = assert_login(&signing, &login_challenge, &cred_id, 1);
        let new_count = verify_assertion(RP_ID, &login_challenge, &stored, &assertion)
            .expect("assertion should verify");
        assert_eq!(new_count, 1);
    }

    #[test]
    fn rejects_wrong_challenge() {
        let (signing, cred_id, cose) = authenticator();
        let reg = register(b"registration-challenge-000000000", &cred_id, &cose);
        let stored = verify_registration(RP_ID, b"registration-challenge-000000000", &reg, 0, "t".into())
            .unwrap();

        let assertion = assert_login(&signing, b"the-real-challenge-00000000000001", &cred_id, 1);
        // Server thinks the challenge was something else.
        let err = verify_assertion(RP_ID, b"a-DIFFERENT-challenge-00000000001", &stored, &assertion);
        assert!(err.is_err(), "must reject a challenge mismatch");
    }

    #[test]
    fn rejects_tampered_signature() {
        let (signing, cred_id, cose) = authenticator();
        let reg = register(b"registration-challenge-000000000", &cred_id, &cose);
        let stored =
            verify_registration(RP_ID, b"registration-challenge-000000000", &reg, 0, "t".into()).unwrap();

        let challenge = b"login-challenge-0000000000000009";
        let mut assertion = assert_login(&signing, challenge, &cred_id, 1);
        // Flip the signature bytes.
        let mut sig = b64url_decode(&assertion.response.signature).unwrap();
        let last = sig.len() - 1;
        sig[last] ^= 0xff;
        assertion.response.signature = b64url_encode(&sig);
        assert!(verify_assertion(RP_ID, challenge, &stored, &assertion).is_err());
    }

    #[test]
    fn rejects_wrong_origin() {
        // clientData with a foreign origin must be refused.
        let challenge = b"registration-challenge-000000000";
        let bad_client = format!(
            r#"{{"type":"webauthn.create","challenge":"{}","origin":"https://evil.example"}}"#,
            b64url_encode(challenge)
        );
        let (_s, cred_id, cose) = authenticator();
        let auth_data = make_auth_data(FLAG_UP | FLAG_AT, 0, Some((&cred_id, &cose)));
        let att = cbor(&Value::Map(vec![
            (Value::Text("fmt".into()), Value::Text("none".into())),
            (Value::Text("authData".into()), Value::Bytes(auth_data)),
        ]));
        let reg = RegistrationCredential {
            raw_id: b64url_encode(&cred_id),
            response: RegistrationResponse {
                client_data_json: b64url_encode(bad_client.as_bytes()),
                attestation_object: b64url_encode(&att),
            },
        };
        assert!(verify_registration(RP_ID, challenge, &reg, 0, "t".into()).is_err());
    }
}
