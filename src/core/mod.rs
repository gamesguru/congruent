#![type_length_limit = "12288"]
#![allow(clippy::disallowed_macros)]

pub mod alloc;
pub mod config;
pub mod console_history;
pub mod debug;
pub mod error;
pub mod info;
pub mod log;
pub mod matrix;
pub mod metrics;
pub mod mods;
pub mod rt;
pub mod server;
pub mod tls;
pub mod utils;

pub use ::arrayvec;
pub use ::http;
pub use ::slipstream;
pub use ::smallstr;
pub use ::smallvec;
pub use ::toml;
pub use config::Config;
pub use error::Error;
pub use info::{
	version,
	version::{name, version},
};
pub use matrix::{
	Event, EventTypeExt, Pdu, PduCount, PduEvent, PduId, RoomVersion, pdu, state_res,
};
pub use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
pub use rt::{JoinError, JoinHandle, JoinSet, RuntimeHandle, TimeoutError, timeout, timeout_at};
pub use server::Server;
pub use utils::{SmolIo, implement, result, result::Result};

pub use crate as conduwuit_core;

conduwuit_macros::introspect_crate! {}

#[cfg(any(not(conduwuit_mods), not(feature = "conduwuit_mods")))]
pub mod mods {
	#[macro_export]
	macro_rules! mod_ctor {
		() => {};
	}
	#[macro_export]
	macro_rules! mod_dtor {
		() => {};
	}
}
