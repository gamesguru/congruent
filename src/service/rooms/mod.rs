pub mod alias;
pub mod auth_adapter;
pub mod auth_chain;
pub mod delayed_events;
pub mod directory;
pub mod event_handler;
pub mod lazy_loading;
pub mod metadata;
pub mod monitor;
pub mod outlier;
pub mod pdu_metadata;
pub mod read_receipt;
pub mod reconcile;
pub mod search;
pub mod short;
pub mod spaces;
pub mod state;
pub mod state_accessor;
pub mod state_cache;
pub mod state_hamt;
pub mod state_partial;
pub(crate) mod stored_event;
pub mod threads;
pub mod timeline;
pub mod typing;
pub mod user;

use std::sync::Arc;

pub struct Service {
	pub alias: Arc<alias::Service>,
	pub auth_chain: Arc<auth_chain::Service>,
	pub directory: Arc<directory::Service>,
	pub delayed_events: Arc<delayed_events::Service>,
	pub event_handler: Arc<event_handler::Service>,
	pub lazy_loading: Arc<lazy_loading::Service>,
	pub metadata: Arc<metadata::Service>,
	pub outlier: Arc<outlier::Service>,
	pub state_partial: Arc<state_partial::Service>,
	pub pdu_metadata: Arc<pdu_metadata::Service>,
	pub read_receipt: Arc<read_receipt::Service>,
	pub search: Arc<search::Service>,
	pub short: Arc<short::Service>,
	pub spaces: Arc<spaces::Service>,
	pub state: Arc<state::Service>,
	pub state_accessor: Arc<state_accessor::Service>,
	pub state_cache: Arc<state_cache::Service>,
	pub state_hamt: Arc<state_hamt::Service>,
	pub threads: Arc<threads::Service>,
	pub timeline: Arc<timeline::Service>,
	pub typing: Arc<typing::Service>,
	pub user: Arc<user::Service>,
	pub monitor: Arc<monitor::Service>,
	pub reconcile: Arc<reconcile::Service>,
}
