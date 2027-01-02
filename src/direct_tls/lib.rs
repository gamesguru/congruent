use std::{error::Error, net::SocketAddr, sync::Arc, time::Duration};

use bytes::Bytes;
use conduwuit_core::{JoinSet, Result, Server, SmolIo, debug, err, info, tls::ring_provider, warn};
use futures::{FutureExt, future::Either};
use futures_rustls::{TlsAcceptor, rustls::ServerConfig};
use http::{Request, Response};
use http_body::Body;
use hyper::{
	body::Incoming,
	server::conn::http1,
	service::{HttpService, service_fn},
};
use rustls_pemfile::{certs, private_key};
use tower::{Service, ServiceExt};

const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(50);

async fn load_tls_config(certs_path: &str, key_path: &str) -> Result<Arc<ServerConfig>> {
	let certificate_data = async_fs::read(certs_path).await.map_err(|e| {
		err!(Config("tls.certs", "Failed to read certificate file {certs_path}: {e}"))
	})?;
	let key_data = async_fs::read(key_path).await.map_err(|e| {
		err!(Config("tls.key", "Failed to read private key file {key_path}: {e}"))
	})?;

	let certificates = certs(&mut certificate_data.as_slice())
		.collect::<std::result::Result<Vec<_>, _>>()
		.map_err(|e| err!(Config("tls.certs", "Failed to parse certificates: {e}")))?;
	let key = private_key(&mut key_data.as_slice())
		.map_err(|e| err!(Config("tls.key", "Failed to parse private key: {e}")))?
		.ok_or_else(|| err!(Config("tls.key", "No private key found in key file")))?;

	let config = ServerConfig::builder_with_provider(Arc::new(ring_provider()))
		.with_safe_default_protocol_versions()
		.map_err(|e| err!(Config("tls", "Failed to configure TLS: {e}")))?
		.with_no_client_auth()
		.with_single_cert(certificates, key)
		.map_err(|e| err!(Config("tls", "Failed to configure TLS: {e}")))?;

	Ok(Arc::new(config))
}

async fn accept_tls(
	acceptor: TlsAcceptor,
	stream: async_net::TcpStream,
) -> Option<futures_rustls::server::TlsStream<async_net::TcpStream>> {
	match futures::future::select(
		Box::pin(acceptor.accept(stream)),
		Box::pin(smol::Timer::after(TLS_HANDSHAKE_TIMEOUT)),
	)
	.await
	{
		| Either::Left((Ok(stream), _)) => Some(stream),
		| Either::Left((Err(error), _)) => {
			debug!(%error, "TLS handshake failed");
			None
		},
		| Either::Right((..)) => {
			debug!("TLS handshake timed out");
			None
		},
	}
}

/// TLS records start with the handshake content type; anything else on a
/// `dual_protocol` listener is treated as plain HTTP.
const TLS_HANDSHAKE_RECORD: u8 = 0x16;

async fn looks_like_tls(stream: &async_net::TcpStream) -> bool {
	let mut first = [0_u8; 1];
	let peeked = matches!(
		futures::future::select(
			Box::pin(stream.peek(&mut first)),
			Box::pin(smol::Timer::after(TLS_HANDSHAKE_TIMEOUT)),
		)
		.await,
		Either::Left((Ok(1), _))
	);

	peeked && first[0] == TLS_HANDSHAKE_RECORD
}

/// Serve one connection. On shutdown, close it as soon as it is idle: an open
/// keep-alive connection holds the application state alive and stalls teardown.
async fn drive<I, S>(
	server: &Arc<Server>,
	connection: http1::Connection<I, S>,
) -> hyper::Result<()>
where
	I: hyper::rt::Read + hyper::rt::Write + Unpin,
	S: HttpService<Incoming>,
	S::Error: Into<Box<dyn Error + Send + Sync>>,
	S::ResBody: 'static,
	<S::ResBody as Body>::Error: Into<Box<dyn Error + Send + Sync>>,
{
	let mut connection = std::pin::pin!(connection);
	futures::select! {
		result = connection.as_mut().fuse() => return result,
		() = server.until_shutdown().fuse() => {},
	}
	connection.as_mut().graceful_shutdown();
	connection.await
}

async fn reap(connections: &mut JoinSet<()>) {
	if connections.is_empty() {
		futures::future::pending::<()>().await;
	} else {
		let _ = connections.join_next().await;
	}
}

async fn listener<S, B, F>(
	server: Arc<Server>,
	service_factory: F,
	addr: SocketAddr,
	config: Arc<ServerConfig>,
	dual_protocol: bool,
) -> Result<()>
where
	F: Fn(SocketAddr) -> S + Clone + Send + Sync + 'static,
	S: Service<Request<Incoming>, Response = Response<B>> + Clone + Send + 'static,
	S::Future: Send + 'static,
	S::Error: Error + Send + Sync + 'static,
	B: Body<Data = Bytes> + Send + 'static,
	B::Error: Error + Send + Sync + 'static,
{
	let listener = async_net::TcpListener::bind(addr)
		.await
		.map_err(|e| err!(error!("Failed to bind direct TLS listener on {addr}: {e}")))?;
	let acceptor = TlsAcceptor::from(config);
	let mut connections = JoinSet::new();

	loop {
		let (stream, peer) = futures::select! {
			() = server.until_shutdown().fuse() => break,
			() = reap(&mut connections).fuse() => continue,
			accepted = listener.accept().fuse() => match accepted {
				| Ok(connection) => connection,
				| Err(error) => {
					warn!(%error, %addr, "Direct TLS accept failed; retrying");
					smol::Timer::after(ACCEPT_RETRY_DELAY).await;
					continue;
				},
			},
		};

		let acceptor = acceptor.clone();
		let app = service_factory(peer);
		let connection_server = Arc::clone(&server);
		connections.spawn_on(
			async move {
				let service = service_fn(move |request| app.clone().oneshot(request));
				// A silent client must not hold up shutdown while it is negotiating.
				let negotiate = async {
					if dual_protocol && !looks_like_tls(&stream).await {
						return Some(Either::Left(stream));
					}
					accept_tls(acceptor, stream).await.map(Either::Right)
				};
				let negotiated = futures::select! {
					negotiated = negotiate.fuse() => negotiated,
					() = connection_server.until_shutdown().fuse() => None,
				};
				let Some(stream) = negotiated else { return };
				let result = match stream {
					| Either::Left(stream) => {
						let connection =
							http1::Builder::new().serve_connection(SmolIo(stream), service);
						drive(&connection_server, connection).await
					},
					| Either::Right(stream) => {
						let connection =
							http1::Builder::new().serve_connection(SmolIo(stream), service);
						drive(&connection_server, connection).await
					},
				};
				if let Err(error) = result {
					debug!(%error, %peer, "Direct TLS connection closed with error");
				}
			},
			server.runtime(),
		);
	}

	// Stop accepting while the open connections drain.
	drop(listener);
	let timeout = Duration::from_secs(server.config.client_shutdown_timeout);
	let drained = conduwuit_core::timeout(timeout, async {
		while connections.join_next().await.is_some() {}
	})
	.await;
	if drained.is_err() {
		warn!(
			remaining = connections.len(),
			"Timed out draining direct TLS connections; cancelling them"
		);
		connections.abort_all();
	}
	Ok(())
}

pub async fn serve<S, B, F>(
	server: &Arc<Server>,
	addrs: Vec<SocketAddr>,
	service_factory: F,
) -> Result<()>
where
	F: Fn(SocketAddr) -> S + Clone + Send + Sync + 'static,
	S: Service<Request<Incoming>, Response = Response<B>> + Clone + Send + 'static,
	S::Future: Send + 'static,
	S::Error: Error + Send + Sync + 'static,
	B: Body<Data = Bytes> + Send + 'static,
	B::Error: Error + Send + Sync + 'static,
{
	let tls = &server.config.tls;
	let certs_path = tls.certs.as_deref().ok_or_else(|| {
		err!(Config("tls.certs", "Missing required value in tls config section"))
	})?;
	let key_path = tls
		.key
		.as_deref()
		.ok_or_else(|| err!(Config("tls.key", "Missing required value in tls config section")))?;

	info!("Direct TLS is enabled; a reverse proxy is recommended for production deployments.");
	debug!(
		"Using direct TLS. Certificate path {certs_path} and certificate private key path \
		 {key_path}"
	);
	let config = load_tls_config(certs_path, key_path).await?;

	if tls.dual_protocol {
		warn!(
			"dual_protocol is enabled; plain HTTP is also accepted on the TLS ports (insecure)"
		);
	}

	let mut listeners = Vec::with_capacity(addrs.len());
	for addr in addrs {
		listeners.push(server.runtime().spawn(listener(
			Arc::clone(server),
			service_factory.clone(),
			addr,
			Arc::clone(&config),
			tls.dual_protocol,
		)));
	}

	server.until_shutdown().await;
	// Each listener exits on shutdown once its connections have drained.
	for listener in listeners {
		match listener.await {
			| Ok(Ok(())) => {},
			| Ok(Err(error)) => warn!(%error, "Direct TLS listener terminated with error"),
			| Err(error) => warn!(%error, "Direct TLS listener task failed"),
		}
	}
	Ok(())
}
