//! Memory-bounded scrypt with db3-compatible hash framing and salt interpretation.

use std::{
	future::Future,
	pin::Pin,
	sync::{Arc, OnceLock},
};

use rand::rngs::OsRng;
use rand::RngCore;
use scrypt::{scrypt, Params};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use zeroize::Zeroizing;

use super::SecurityError;

/// A password derivation or verification operation on a shared provider.
pub type PasswordHashFuture<'a, T> =
	Pin<Box<dyn Future<Output = Result<T, SecurityError>> + Send + 'a>>;

/// The application-owned provider that writes and verifies opaque password credentials.
pub trait PasswordHash: Send + Sync {
	/// Produces a fresh, nonempty verifier in the provider's stored format.
	fn hash<'a>(&'a self, plaintext: &'a str) -> PasswordHashFuture<'a, String>;

	/// Checks the stored format and returns whether the plaintext matches.
	fn verify<'a>(&'a self, plaintext: &'a str, encoded: &'a str) -> PasswordHashFuture<'a, bool>;
}

/// Scrypt parameters for newly written hashes and bounds for verifying stored hashes.
#[derive(Clone, Debug)]
pub struct ScryptOptions {
	/// CPU/memory cost `N`; must be a power of two greater than one.
	pub cost: u32,
	/// Scrypt block size `r`.
	pub block_size: u32,
	/// Scrypt parallelization parameter `p`.
	pub parallelization: u32,
	/// Derived key length in bytes.
	pub key_length: usize,
	/// Random salt length before hexadecimal encoding.
	pub salt_length: usize,
	/// Maximum estimated scrypt working memory accepted for a single operation.
	pub max_memory_bytes: u64,
	/// Maximum `N * r * p` accepted for one operation, limiting malicious stored costs.
	pub max_work: u64,
}

impl Default for ScryptOptions {
	/// Uses the established db3 scrypt parameters and bounded verification resources.
	fn default() -> Self {
		Self {
			cost: 16_384,
			block_size: 8,
			parallelization: 1,
			key_length: 64,
			salt_length: 16,
			max_memory_bytes: 64 * 1024 * 1024,
			max_work: 16 * 1024 * 1024,
		}
	}
}

/// Asynchronous password hashing that runs CPU work on a bounded blocking pool.
///
/// All provider instances share two process-wide permits. A cancelled caller does
/// not release its permit until the already-started blocking derivation finishes.
/// This avoids unbounded CPU/memory growth and keeps the async worker runtime free.
#[derive(Clone)]
pub struct ScryptPasswordHash {
	options: ScryptOptions,
	permits: Arc<Semaphore>,
}

impl Default for ScryptPasswordHash {
	/// Creates the default provider without performing any expensive derivation.
	fn default() -> Self {
		Self {
			options: ScryptOptions::default(),
			permits: password_permits(),
		}
	}
}

impl ScryptPasswordHash {
	/// Validates configurable costs before allowing the provider to be used.
	pub fn new(options: ScryptOptions) -> Result<Self, SecurityError> {
		validate_parameters(
			options.cost,
			options.block_size,
			options.parallelization,
			options.key_length,
			&options,
		)?;
		if !(8..=512).contains(&options.salt_length) {
			return Err(SecurityError::PasswordParameters);
		}
		Ok(Self {
			options,
			permits: password_permits(),
		})
	}

	/// Hashes a password with a fresh salt and returns the versioned db3 text format.
	pub async fn hash(&self, plaintext: &str) -> Result<String, SecurityError> {
		let permit = self
			.permits
			.clone()
			.acquire_owned()
			.await
			.map_err(|_| SecurityError::PasswordTask)?;
		let plaintext = Zeroizing::new(plaintext.to_owned());
		let options = self.options.clone();
		tokio::task::spawn_blocking(move || {
			let _permit = permit;
			let mut random_salt = vec![0_u8; options.salt_length];
			OsRng
				.try_fill_bytes(&mut random_salt)
				.map_err(|_| SecurityError::RandomUnavailable)?;
			let salt = hex::encode(random_salt);
			let params = validate_parameters(
				options.cost,
				options.block_size,
				options.parallelization,
				options.key_length,
				&options,
			)?;
			let digest = derive(&plaintext, &salt, &params, options.key_length)?;
			Ok(format!(
				"scrypt$1${}${}${}${}${}${}",
				options.cost,
				options.block_size,
				options.parallelization,
				options.key_length,
				salt,
				hex::encode(digest.as_slice())
			))
		})
		.await
		.map_err(|_| SecurityError::PasswordTask)?
	}

	/// Verifies a supported hash using a constant-time digest comparison.
	///
	/// Malformed or resource-excessive stored hashes return `false` without scheduling
	/// CPU work. The salt is intentionally the UTF-8 hex string used by db3's Node
	/// implementation, rather than the decoded random bytes.
	pub async fn verify(&self, plaintext: &str, encoded: &str) -> Result<bool, SecurityError> {
		let Some(parsed) = parse_hash(encoded, &self.options) else {
			return Ok(false);
		};
		let permit = self
			.permits
			.clone()
			.acquire_owned()
			.await
			.map_err(|_| SecurityError::PasswordTask)?;
		let plaintext = Zeroizing::new(plaintext.to_owned());
		tokio::task::spawn_blocking(move || {
			let _permit = permit;
			let actual = derive(
				&plaintext,
				&parsed.salt,
				&parsed.params,
				parsed.digest.len(),
			)?;
			Ok(bool::from(
				actual.as_slice().ct_eq(parsed.digest.as_slice()),
			))
		})
		.await
		.map_err(|_| SecurityError::PasswordTask)?
	}
}

impl PasswordHash for ScryptPasswordHash {
	/// Creates a scrypt verifier using the existing bounded derivation pool.
	fn hash<'a>(&'a self, plaintext: &'a str) -> PasswordHashFuture<'a, String> {
		Box::pin(ScryptPasswordHash::hash(self, plaintext))
	}

	/// Verifies the established db3 scrypt format and cost bounds.
	fn verify<'a>(&'a self, plaintext: &'a str, encoded: &'a str) -> PasswordHashFuture<'a, bool> {
		Box::pin(ScryptPasswordHash::verify(self, plaintext, encoded))
	}
}

/// Supplies a shared semaphore so independent field providers cannot multiply CPU jobs.
fn password_permits() -> Arc<Semaphore> {
	static PERMITS: OnceLock<Arc<Semaphore>> = OnceLock::new();
	Arc::clone(PERMITS.get_or_init(|| Arc::new(Semaphore::new(2))))
}

/// Decoded hash data retained only long enough to verify one candidate password.
struct ParsedHash {
	params: Params,
	salt: String,
	digest: Zeroizing<Vec<u8>>,
}

/// Parses exactly eight fields and rejects oversized or noncanonical resource inputs.
fn parse_hash(encoded: &str, options: &ScryptOptions) -> Option<ParsedHash> {
	if encoded.len() > 4096 {
		return None;
	}
	let parts: Vec<_> = encoded.split('$').collect();
	if parts.len() != 8 || parts[0] != "scrypt" || parts[1] != "1" {
		return None;
	}
	let cost = parts[2].parse().ok()?;
	let block_size = parts[3].parse().ok()?;
	let parallelization = parts[4].parse().ok()?;
	let length: usize = parts[5].parse().ok()?;
	let params = validate_parameters(cost, block_size, parallelization, length, options).ok()?;
	if parts[6].is_empty()
		|| parts[6].len() > 1024
		|| parts[6].len() % 2 != 0
		|| !parts[6].bytes().all(|byte| byte.is_ascii_hexdigit())
		|| parts[7].len() != length.checked_mul(2)?
	{
		return None;
	}
	let digest = Zeroizing::new(hex::decode(parts[7]).ok()?);
	Some(ParsedHash {
		params,
		salt: parts[6].to_owned(),
		digest,
	})
}

/// Validates checked memory/CPU bounds before constructing scrypt's native parameters.
fn validate_parameters(
	cost: u32,
	block_size: u32,
	parallelization: u32,
	key_length: usize,
	options: &ScryptOptions,
) -> Result<Params, SecurityError> {
	if cost <= 1
		|| !cost.is_power_of_two()
		|| block_size == 0
		|| parallelization == 0
		|| !(1..=1024).contains(&key_length)
	{
		return Err(SecurityError::PasswordParameters);
	}
	let memory = 128_u64
		.checked_mul(u64::from(block_size))
		.and_then(|block| block.checked_mul(u64::from(cost) + u64::from(parallelization) + 2))
		.ok_or(SecurityError::PasswordParameters)?;
	let work = u64::from(cost)
		.checked_mul(u64::from(block_size))
		.and_then(|value| value.checked_mul(u64::from(parallelization)))
		.ok_or(SecurityError::PasswordParameters)?;
	if memory > options.max_memory_bytes || work > options.max_work {
		return Err(SecurityError::PasswordParameters);
	}
	// The low-level derivation uses the output buffer length. Params::len is only
	// used by PHC helpers, whose narrower length policy must not reject legacy hashes.
	Params::new(cost.trailing_zeros() as u8, block_size, parallelization, 32)
		.map_err(|_| SecurityError::PasswordParameters)
}

/// Derives bytes using the legacy UTF-8 salt convention and clears temporary key data.
fn derive(
	plaintext: &str,
	salt: &str,
	params: &Params,
	key_length: usize,
) -> Result<Zeroizing<Vec<u8>>, SecurityError> {
	let mut output = Zeroizing::new(vec![0_u8; key_length]);
	scrypt(
		plaintext.as_bytes(),
		salt.as_bytes(),
		params,
		output.as_mut_slice(),
	)
	.map_err(|_| SecurityError::PasswordParameters)?;
	Ok(output)
}
