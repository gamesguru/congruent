use conduwuit::{
	Result, debug, debug_error, debug_info, implement, trace, utils::response::LimitReadExt,
};

#[implement(super::Service)]
pub(super) async fn request_well_known(&self, dest: &str) -> Result<Option<String>> {
	let started = std::time::Instant::now();
	let started_ms = slipstream::MilliSecondsSinceUnixEpoch::now().get();
	debug!(
		target: "sender_debug",
		dest,
		ts_ms = started_ms,
		"well-known lookup starting"
	);
	let result = self.request_well_known_inner(dest).await;
	debug!(
		target: "sender_debug",
		dest,
		elapsed = ?started.elapsed(),
		ok = result.is_ok(),
		found = matches!(result, Ok(Some(_))),
		ts_ms = slipstream::MilliSecondsSinceUnixEpoch::now().get(),
		"well-known lookup finished"
	);
	result
}

#[implement(super::Service)]
async fn request_well_known_inner(&self, dest: &str) -> Result<Option<String>> {
	trace!("Requesting well known for {dest}");
	let response = self
		.services
		.client
		.well_known
		.get(format!("https://{dest}/.well-known/matrix/server"))
		.send()
		.await;

	trace!("response: {response:?}");
	if let Err(e) = &response {
		debug!("error: {e:?}");
		return Ok(None);
	}

	let response = response?;
	if !response.status().is_success() {
		debug!("response not 2XX");
		return Ok(None);
	}

	let Ok(text) = response.limit_read_text(8192).await else {
		debug!("failed to read well-known response (too large or non-text content)");
		return Ok(None);
	};
	trace!("response text: {text:?}");

	let body: slipstream::json::Value = slipstream::codec::from_str(&text).unwrap_or_default();

	let Some(m_server) = body
		.get("m.server")
		.and_then(slipstream::json::Value::as_str)
	else {
		debug_error!("response content missing or invalid");
		return Ok(None);
	};

	if slipstream::identifiers_validation::server_name::validate(m_server).is_err() {
		debug_error!("response content missing or invalid");
		return Ok(None);
	}

	debug_info!("{dest:?} found at {m_server:?}");
	Ok(Some(m_server.to_owned()))
}
