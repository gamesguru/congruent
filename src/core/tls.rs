use std::sync::Arc;

use ring::rand::SecureRandom as _;
use rustls::{
	Error, SignatureScheme,
	crypto::{
		CryptoProvider, KeyProvider, SecureRandom, WebPkiSupportedAlgorithms,
		ring::{DEFAULT_CIPHER_SUITES, DEFAULT_KX_GROUPS, sign::any_supported_type},
	},
	pki_types::PrivateKeyDer,
	sign::SigningKey,
};
use webpki::ring as webpki_algs;

#[derive(Debug)]
struct Ring;

impl SecureRandom for Ring {
	fn fill(&self, buf: &mut [u8]) -> Result<(), rustls::crypto::GetRandomFailed> {
		ring::rand::SystemRandom::new()
			.fill(buf)
			.map_err(|_| rustls::crypto::GetRandomFailed)
	}
}

impl KeyProvider for Ring {
	fn load_private_key(
		&self,
		key_der: PrivateKeyDer<'static>,
	) -> Result<Arc<dyn SigningKey>, Error> {
		any_supported_type(&key_der)
	}
}

static SUPPORTED_SIG_ALGS: WebPkiSupportedAlgorithms = WebPkiSupportedAlgorithms {
	all: &[
		webpki_algs::ECDSA_P256_SHA256,
		webpki_algs::ECDSA_P256_SHA384,
		webpki_algs::ECDSA_P384_SHA256,
		webpki_algs::ECDSA_P384_SHA384,
		webpki_algs::ED25519,
		webpki_algs::RSA_PSS_2048_8192_SHA256_LEGACY_KEY,
		webpki_algs::RSA_PSS_2048_8192_SHA384_LEGACY_KEY,
		webpki_algs::RSA_PSS_2048_8192_SHA512_LEGACY_KEY,
		webpki_algs::RSA_PKCS1_2048_8192_SHA256,
		webpki_algs::RSA_PKCS1_2048_8192_SHA384,
		webpki_algs::RSA_PKCS1_2048_8192_SHA512,
		webpki_algs::RSA_PKCS1_2048_8192_SHA256_ABSENT_PARAMS,
		webpki_algs::RSA_PKCS1_2048_8192_SHA384_ABSENT_PARAMS,
		webpki_algs::RSA_PKCS1_2048_8192_SHA512_ABSENT_PARAMS,
	],
	mapping: &[
		(SignatureScheme::ECDSA_NISTP384_SHA384, &[
			webpki_algs::ECDSA_P384_SHA384,
			webpki_algs::ECDSA_P256_SHA384,
		]),
		(SignatureScheme::ECDSA_NISTP256_SHA256, &[
			webpki_algs::ECDSA_P256_SHA256,
			webpki_algs::ECDSA_P384_SHA256,
		]),
		(SignatureScheme::ED25519, &[webpki_algs::ED25519]),
		(SignatureScheme::RSA_PSS_SHA512, &[
			webpki_algs::RSA_PSS_2048_8192_SHA512_LEGACY_KEY,
		]),
		(SignatureScheme::RSA_PSS_SHA384, &[
			webpki_algs::RSA_PSS_2048_8192_SHA384_LEGACY_KEY,
		]),
		(SignatureScheme::RSA_PSS_SHA256, &[
			webpki_algs::RSA_PSS_2048_8192_SHA256_LEGACY_KEY,
		]),
		(SignatureScheme::RSA_PKCS1_SHA512, &[webpki_algs::RSA_PKCS1_2048_8192_SHA512]),
		(SignatureScheme::RSA_PKCS1_SHA384, &[webpki_algs::RSA_PKCS1_2048_8192_SHA384]),
		(SignatureScheme::RSA_PKCS1_SHA256, &[webpki_algs::RSA_PKCS1_2048_8192_SHA256]),
	],
};

/// Returns the `ring`-backed TLS crypto provider.
#[must_use]
pub fn ring_provider() -> CryptoProvider {
	CryptoProvider {
		cipher_suites: DEFAULT_CIPHER_SUITES.to_vec(),
		kx_groups: DEFAULT_KX_GROUPS.to_vec(),
		signature_verification_algorithms: SUPPORTED_SIG_ALGS,
		secure_random: &Ring,
		key_provider: &Ring,
	}
}
