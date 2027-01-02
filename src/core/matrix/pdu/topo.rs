use std::{fmt::Display, str::FromStr};

use super::PduCount;
use crate::{Error, err};

#[derive(Clone, Copy, Debug)]
pub struct TopoToken {
	pub depth: u64,
	pub pdu_count: PduCount,
	/// A bare PduCount token carried no depth. Keep that separate from a real
	/// topological token whose event happens to have depth zero.
	pub legacy: bool,
}

impl PartialEq for TopoToken {
	fn eq(&self, other: &Self) -> bool {
		self.depth == other.depth && self.pdu_count == other.pdu_count
	}
}

impl Eq for TopoToken {}

impl TopoToken {
	#[must_use]
	pub fn new(depth: u64, pdu_count: PduCount) -> Self {
		Self { depth, pdu_count, legacy: false }
	}

	#[must_use]
	pub fn is_legacy(&self) -> bool { self.legacy }

	/// Whether this is where an event is, such as the last one of a page, and not
	/// just a bound above events.
	#[must_use]
	pub fn is_exact(&self) -> bool { !self.legacy && self.depth != u64::MAX }

	#[must_use]
	pub fn max() -> Self { Self::new(u64::MAX, PduCount::max()) }

	#[must_use]
	pub fn min() -> Self { Self::new(0, PduCount::min()) }
}

impl Display for TopoToken {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		if self.legacy {
			write!(f, "{}", self.pdu_count)
		} else {
			write!(f, "t{}_{}", self.depth, self.pdu_count)
		}
	}
}

impl FromStr for TopoToken {
	type Err = Error;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		if let Some(rest) = s.strip_prefix('t') {
			if let Some((depth_str, count_str)) = rest.split_once('_') {
				let depth = depth_str
					.parse()
					.map_err(|_| err!(Request(InvalidParam("Invalid topo depth"))))?;
				let pdu_count = count_str.parse()?;
				return Ok(Self::new(depth, pdu_count));
			}
		}
		// Fallback for legacy PduCount tokens
		let pdu_count: PduCount = s.parse()?;
		Ok(Self { depth: 0, pdu_count, legacy: true })
	}
}

#[cfg(test)]
mod tests {
	use super::TopoToken;

	#[test]
	fn depth_zero_event_token_is_not_legacy() {
		let token: TopoToken = "t0_8310374".parse().unwrap();
		assert!(!token.is_legacy());
		assert_eq!(token.depth, 0);
		assert_eq!(token.to_string(), "t0_8310374");
	}

	#[test]
	fn bare_count_token_is_legacy_and_round_trips() {
		let token: TopoToken = "8310374".parse().unwrap();
		assert!(token.is_legacy());
		assert_eq!(token.to_string(), "8310374");
	}

	#[test]
	fn min_and_max_tokens_are_concrete() {
		assert!(!TopoToken::min().is_legacy());
		assert!(!TopoToken::max().is_legacy());
	}
}
