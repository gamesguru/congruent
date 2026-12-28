use std::time::Duration;

use conduwuit::{
	Err, Result, debug, debug_warn, err, error,
	utils::{self, content_disposition::make_content_disposition, math::ruma_from_usize},
};
use conduwuit_service::{
	Services,
	media::{Dim, FileMeta, MXC_LENGTH},
};
use slipstream::{
	Mxc, UserId,
	api::client::{
		authenticated_media::{
			get_content, get_content_as_filename, get_content_thumbnail, get_media_config,
			get_media_preview,
		},
		media::create_content,
	},
};

use crate::{
	Ruma,
	router::{
		extract::{ClientIp, State},
		response::{Response, media_file_response},
	},
};

/// Route wrappers for the file responses built without slipstream's
/// `Content-Disposition` header conversion, which rejects non-ASCII names.
pub(crate) async fn get_content_route_http(
	State(services): State<crate::State>,
	ClientIp(client): ClientIp,
	body: Ruma<get_content::v1::Request>,
) -> std::result::Result<Response, crate::router::ApiError> {
	get_content_route(State(services), ClientIp(client), body)
		.await
		.map_err(crate::router::ApiError)
}

pub(crate) async fn get_content_as_filename_route_http(
	State(services): State<crate::State>,
	ClientIp(client): ClientIp,
	body: Ruma<get_content_as_filename::v1::Request>,
) -> std::result::Result<Response, crate::router::ApiError> {
	get_content_as_filename_route(State(services), ClientIp(client), body)
		.await
		.map_err(crate::router::ApiError)
}

pub(crate) async fn get_content_thumbnail_route_http(
	State(services): State<crate::State>,
	ClientIp(client): ClientIp,
	body: Ruma<get_content_thumbnail::v1::Request>,
) -> std::result::Result<Response, crate::router::ApiError> {
	get_content_thumbnail_route(State(services), ClientIp(client), body)
		.await
		.map_err(crate::router::ApiError)
}

/// # `GET /_matrix/client/v1/media/config`
pub(crate) async fn get_media_config_route(
	State(services): State<crate::State>,
	_body: Ruma<get_media_config::v1::Request>,
) -> Result<get_media_config::v1::Response> {
	Ok(get_media_config::v1::Response {
		upload_size: ruma_from_usize(services.server.config.max_request_size),
	})
}

/// # `POST /_matrix/media/v3/upload`
///
/// Permanently save media in the server.
///
/// - Some metadata will be saved in the database
/// - Media will be saved in the media/ directory
pub(crate) async fn create_content_route(
	State(services): State<crate::State>,
	ClientIp(client): ClientIp,
	body: Ruma<create_content::v3::Request>,
) -> Result<create_content::v3::Response> {
	debug!(%client, "upload media request");
	let user = body.sender_user();
	if services.users.is_suspended(user).await? {
		return Err!(Request(UserSuspended("You cannot perform this action while suspended.")));
	}

	let filename = body.filename.as_deref();
	let content_type = body.content_type.as_deref();
	let content_disposition = make_content_disposition(None, content_type, filename);
	let ref mxc = Mxc {
		server_name: services.globals.server_name(),
		media_id: &utils::random_string(MXC_LENGTH),
	};

	if let Err(e) = services
		.media
		.create(mxc, Some(user), Some(&content_disposition), content_type, &body.file)
		.await
	{
		err!("Failed to save uploaded media: {e}");
		return Err!(Request(Unknown("Failed to save uploaded media")));
	}

	let blurhash = body.generate_blurhash.then(|| {
		services
			.media
			.create_blurhash(&body.file, content_type, filename)
			.ok()
			.flatten()
	});

	Ok(create_content::v3::Response {
		content_uri: slipstream::OwnedMxcUri::parse(mxc.to_string())?,
		blurhash: blurhash.flatten(),
	})
}

/// # `GET /_matrix/client/v1/media/thumbnail/{serverName}/{mediaId}`
///
/// Load media thumbnail from our server or over federation.
pub(crate) async fn get_content_thumbnail_route(
	State(services): State<crate::State>,
	ClientIp(client): ClientIp,
	body: Ruma<get_content_thumbnail::v1::Request>,
) -> Result<Response> {
	debug!(%client, "media thumbnail request");
	let user = body.sender_user();

	let dim = Dim::from_ruma(body.width, body.height, body.method)?;
	let mxc = Mxc {
		server_name: &body.server_name,
		media_id: &body.media_id,
	};

	let FileMeta {
		content,
		content_type,
		content_disposition,
	} = match fetch_thumbnail(&services, &mxc, Some(user), body.timeout_ms, &dim, true).await {
		| Ok(meta) => meta,
		| Err(conduwuit::Error::Io(e)) => match e.kind() {
			| std::io::ErrorKind::NotFound => return Err!(Request(NotFound("Media not found."))),
			| std::io::ErrorKind::PermissionDenied => {
				error!("Permission denied when trying to read file: {e:?}");
				return Err!(Request(Unknown("Unknown error when fetching file.")));
			},
			| _ => return Err!(Request(Unknown("Unknown error when fetching file."))),
		},
		| Err(e) => {
			conduwuit::info!(target: "media:thumbnail", %mxc, "Fetching thumbnail failed: {e:?}");
			return Err!(Request(NotFound("Media not found.")));
		},
	};

	let Some(file) = content else {
		return Err!(Request(NotFound("Media not found.")));
	};

	media_file_response(file, content_type, content_disposition)
}

/// # `GET /_matrix/client/v1/media/download/{serverName}/{mediaId}`
///
/// Load media from our server or over federation.
pub(crate) async fn get_content_route(
	State(services): State<crate::State>,
	ClientIp(client): ClientIp,
	body: Ruma<get_content::v1::Request>,
) -> Result<Response> {
	debug!(%client, "media download request");
	let user = body.sender_user();

	let mxc = Mxc {
		server_name: &body.server_name,
		media_id: &body.media_id,
	};

	let FileMeta {
		content,
		content_type,
		content_disposition,
	} = match fetch_file(&services, &mxc, Some(user), body.timeout_ms, None, true).await {
		| Ok(meta) => meta,
		| Err(conduwuit::Error::Io(e)) => match e.kind() {
			| std::io::ErrorKind::NotFound => return Err!(Request(NotFound("Media not found."))),
			| std::io::ErrorKind::PermissionDenied => {
				error!("Permission denied when trying to read file: {e:?}");
				return Err!(Request(Unknown("Unknown error when fetching file.")));
			},
			| _ => return Err!(Request(Unknown("Unknown error when fetching file."))),
		},
		| Err(e)
			if matches!(e.kind(), slipstream::api::client::error::ErrorKind::NotYetUploaded) =>
		{
			return Err(e);
		},
		| Err(e) => {
			debug_warn!(%mxc, "Fetching media failed: {e:?}");
			return Err!(Request(NotFound("Media not found.")));
		},
	};

	let Some(file) = content else {
		return Err!(Request(NotFound("Media not found.")));
	};

	media_file_response(file, content_type, content_disposition)
}

/// # `GET /_matrix/client/v1/media/download/{serverName}/{mediaId}/{fileName}`
///
/// Load media from our server or over federation as fileName.
pub(crate) async fn get_content_as_filename_route(
	State(services): State<crate::State>,
	ClientIp(client): ClientIp,
	body: Ruma<get_content_as_filename::v1::Request>,
) -> Result<Response> {
	debug!(%client, "media download filename request");
	let user = body.sender_user();

	let mxc = Mxc {
		server_name: &body.server_name,
		media_id: &body.media_id,
	};

	let filename = (!body.filename.is_empty()).then_some(body.filename.as_str());

	let FileMeta {
		content,
		content_type,
		content_disposition,
	} = match fetch_file(&services, &mxc, Some(user), body.timeout_ms, filename, true).await {
		| Ok(meta) => meta,
		| Err(conduwuit::Error::Io(e)) => match e.kind() {
			| std::io::ErrorKind::NotFound => return Err!(Request(NotFound("Media not found."))),
			| std::io::ErrorKind::PermissionDenied => {
				error!("Permission denied when trying to read file: {e:?}");
				return Err!(Request(Unknown("Unknown error when fetching file.")));
			},
			| _ => return Err!(Request(Unknown("Unknown error when fetching file."))),
		},
		| Err(e)
			if matches!(e.kind(), slipstream::api::client::error::ErrorKind::NotYetUploaded) =>
		{
			return Err(e);
		},
		| Err(e) => {
			debug_warn!(%mxc, "Fetching media failed: {e:?}");
			return Err!(Request(NotFound("Media not found.")));
		},
	};

	let Some(file) = content else {
		return Err!(Request(NotFound("Media not found.")));
	};

	media_file_response(file, content_type, content_disposition)
}

/// # `GET /_matrix/client/v1/media/preview_url`
///
/// Returns URL preview.
pub(crate) async fn get_media_preview_route(
	State(services): State<crate::State>,
	ClientIp(client): ClientIp,
	body: Ruma<get_media_preview::v1::Request>,
) -> Result<get_media_preview::v1::Response> {
	debug!(%client, "media preview request");
	let sender_user = body.sender_user();

	let url = &body.url;
	let url = conduwuit_service::media::parse_preview_url(&body.url).map_err(|e| {
		err!(Request(InvalidParam(
			debug_warn!(%sender_user, %url, "Requested URL is not valid: {e}")
		)))
	})?;

	if !services.media.url_preview_allowed(&url) {
		return Err!(Request(Forbidden(
			debug_warn!(%sender_user, %url, "URL is not allowed to be previewed")
		)));
	}

	let preview = services
		.media
		.get_url_preview(&url)
		.await
		.map_err(|error| {
			err!(Request(Unknown(
				debug_error!(%sender_user, %url, "Failed to fetch URL preview: {error}")
			)))
		})?;

	Ok(get_media_preview::v1::Response {
		data: slipstream::sswire::Raw::from_value(&preview),
	})
}

pub(super) async fn fetch_thumbnail(
	services: &Services,
	mxc: &Mxc<'_>,
	user: Option<&UserId>,
	timeout_ms: Duration,
	dim: &Dim,
	allow_remote: bool,
) -> Result<FileMeta> {
	let FileMeta {
		content,
		content_type,
		content_disposition,
	} = fetch_thumbnail_meta(services, mxc, user, timeout_ms, dim, allow_remote).await?;

	let content_disposition = Some(make_content_disposition(
		content_disposition.as_ref(),
		content_type.as_deref(),
		None,
	));

	Ok(FileMeta {
		content,
		content_type,
		content_disposition,
	})
}

pub(super) async fn fetch_file(
	services: &Services,
	mxc: &Mxc<'_>,
	user: Option<&UserId>,
	timeout_ms: Duration,
	filename: Option<&str>,
	allow_remote: bool,
) -> Result<FileMeta> {
	let FileMeta {
		content,
		content_type,
		content_disposition,
	} = fetch_file_meta(services, mxc, user, timeout_ms, allow_remote).await?;

	let content_disposition = Some(make_content_disposition(
		content_disposition.as_ref(),
		content_type.as_deref(),
		filename,
	));

	Ok(FileMeta {
		content,
		content_type,
		content_disposition,
	})
}

async fn fetch_thumbnail_meta(
	services: &Services,
	mxc: &Mxc<'_>,
	user: Option<&UserId>,
	timeout_ms: Duration,
	dim: &Dim,
	allow_remote: bool,
) -> Result<FileMeta> {
	if let Some(filemeta) = services.media.get_thumbnail(mxc, dim).await? {
		return Ok(filemeta);
	}

	if services.globals.server_is_ours(mxc.server_name) {
		return Err!(Request(NotFound("Local thumbnail not found.")));
	}

	if !allow_remote {
		return Err!(Request(NotFound("Remote thumbnail fetch disabled.")));
	}

	if user.is_none() {
		services.media.check_legacy_freeze()?;
	}

	services
		.media
		.fetch_remote_thumbnail(mxc, user, None, timeout_ms, dim)
		.await
}

async fn fetch_file_meta(
	services: &Services,
	mxc: &Mxc<'_>,
	user: Option<&UserId>,
	timeout_ms: Duration,
	allow_remote: bool,
) -> Result<FileMeta> {
	if let Some(filemeta) = services.media.get(mxc).await? {
		return Ok(filemeta);
	}

	if services.globals.server_is_ours(mxc.server_name) {
		return Err!(Request(NotFound("Local media not found.")));
	}

	if !allow_remote {
		return Err!(Request(NotFound("Remote media fetch disabled.")));
	}

	if user.is_none() {
		services.media.check_legacy_freeze()?;
	}

	services
		.media
		.fetch_remote_content(mxc, user, None, timeout_ms)
		.await
}
