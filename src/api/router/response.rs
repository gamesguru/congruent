use bytes::{Bytes, BytesMut};
use conduwuit::{
	Error, Result, err, error, utils::content_disposition::content_disposition_header,
};
use conduwuit_service::media::{CACHE_CONTROL_IMMUTABLE, CORP_CROSS_ORIGIN};
use http::{StatusCode, header};
use http_body_util::Full;
use slipstream::{
	api::{OutgoingResponse, client::uiaa::UiaaResponse},
	http_headers::ContentDisposition,
};

pub(crate) type Response = http::Response<Full<Bytes>>;

/// Build a media download response without letting a non-ASCII filename make
/// the whole response fail header validation. `Content-Disposition` is encoded
/// as an ASCII RFC 5987 value.
pub(crate) fn media_file_response(
	file: Vec<u8>,
	content_type: Option<String>,
	content_disposition: Option<ContentDisposition>,
) -> Result<Response> {
	let mut builder = http::Response::builder().status(StatusCode::OK);
	if let Some(content_type) = content_type {
		builder = builder.header(header::CONTENT_TYPE, content_type);
	}
	if let Some(content_disposition) = content_disposition {
		builder = builder.header(
			header::CONTENT_DISPOSITION,
			content_disposition_header(&content_disposition),
		);
	}
	builder
		.header("cross-origin-resource-policy", CORP_CROSS_ORIGIN)
		.header(header::CACHE_CONTROL, CACHE_CONTROL_IMMUTABLE)
		.body(Full::new(Bytes::from(file)))
		.map_err(|error| err!(Database("Failed to build media response: {error}")))
}

pub(crate) trait IntoResponse {
	fn into_response(self) -> Response;
}

impl IntoResponse for Response {
	fn into_response(self) -> Response { self }
}

impl IntoResponse for StatusCode {
	fn into_response(self) -> Response {
		http::Response::builder()
			.status(self)
			.body(Full::new(Bytes::new()))
			.expect("status-only response is valid")
	}
}

pub(crate) struct ApiError(pub(crate) Error);

impl From<Error> for ApiError {
	fn from(error: Error) -> Self { Self(error) }
}

impl From<slipstream::codec::DeError> for ApiError {
	fn from(error: slipstream::codec::DeError) -> Self { Self(error.into()) }
}

impl From<slipstream::api::error::IntoHttpError> for ApiError {
	fn from(error: slipstream::api::error::IntoHttpError) -> Self { Self(error.into()) }
}

impl IntoResponse for ApiError {
	fn into_response(self) -> Response {
		let status = self.0.status_code();
		if status == StatusCode::INTERNAL_SERVER_ERROR {
			conduwuit::warn!(
				error = %self.0,
				error_debug = ?self.0,
				kind = ?self.0.kind(),
				status = %status,
				"Server error"
			);
		} else if status.is_server_error() {
			conduwuit::warn!(
				error = %self.0,
				kind = ?self.0.kind(),
				status = %status,
				"Server error"
			);
		} else if status.is_client_error() {
			conduwuit::debug_error!(
				error = %self.0,
				kind = ?self.0.kind(),
				status = %status,
				"Client error"
			);
		}

		let response: UiaaResponse = self.0.into();
		response
			.try_into_http_response::<BytesMut>()
			.inspect_err(|e| error!("error response error: {e}"))
			.map_or_else(
				|_| StatusCode::INTERNAL_SERVER_ERROR.into_response(),
				|r| r.map(BytesMut::freeze).map(Full::new).into_response(),
			)
	}
}

impl<T, E> IntoResponse for Result<T, E>
where
	T: IntoResponse,
	E: IntoResponse,
{
	fn into_response(self) -> Response {
		match self {
			| Ok(response) => IntoResponse::into_response(response),
			| Err(error) => IntoResponse::into_response(error),
		}
	}
}

pub(crate) struct RumaResponse<T>(pub(crate) T)
where
	T: OutgoingResponse;

impl From<Error> for RumaResponse<UiaaResponse> {
	fn from(t: Error) -> Self { Self(t.into()) }
}

impl<T> IntoResponse for RumaResponse<T>
where
	T: OutgoingResponse,
{
	fn into_response(self) -> Response {
		self.0
			.try_into_http_response::<BytesMut>()
			.inspect_err(|e| error!("response error: {e}"))
			.map_or_else(
				|_| StatusCode::INTERNAL_SERVER_ERROR.into_response(),
				|r| r.map(BytesMut::freeze).map(Full::new).into_response(),
			)
	}
}
