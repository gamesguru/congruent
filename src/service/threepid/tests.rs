use slipstream::{ClientSecret, OwnedClientSecret};

use super::session::ValidationState;
use crate::{Services, mailer::messages, rooms::state::tests::setup_test_services_with};

/// Nothing listens on the webhook port, so every attempt to send fails. The
/// session is created before that and stays.
const EMAIL_CONFIG: &str = r#"
	[email]
	webhook_url = "http://127.0.0.1:1/"
	sender = "noreply@test.conduwuit.local"
"#;

async fn request_token(
	services: &Services,
	email: &str,
	client_secret: &ClientSecret,
	attempt: usize,
) -> conduwuit::Error {
	services
		.threepid
		.send_validation_email(
			email.to_owned(),
			|verification_link| messages::NewAccount {
				server_name: "test.conduwuit.local",
				verification_link,
			},
			client_secret,
			attempt,
		)
		.await
		.expect_err("the webhook is unreachable")
}

async fn pending(services: &Services, client_secret: &ClientSecret) -> (String, String) {
	let mut sessions = services.threepid.sessions.lock().await;
	let session = sessions
		.get_session_by_client_secret(client_secret)
		.expect("the session exists");
	let ValidationState::Pending(token) = &session.validation_state else {
		panic!("the session is still pending");
	};
	(session.email.clone(), token.token.clone())
}

#[conduwuit_macros::async_test]
async fn session_token_is_only_sent_to_its_own_address() {
	let (_guard, _server, services) = setup_test_services_with(EMAIL_CONFIG).await;
	let client_secret = OwnedClientSecret::parse("secret").unwrap();

	request_token(&services, "victim@example.org", &client_secret, 1).await;
	let before = pending(&services, &client_secret).await;
	assert_eq!(before.0, "victim@example.org");

	let error = request_token(&services, "attacker@example.org", &client_secret, 2).await;
	assert!(
		error.to_string().contains("Wrong email for session"),
		"refused before sending rather than by the webhook: {error}"
	);
	assert_eq!(pending(&services, &client_secret).await, before, "no new token is issued");

	// The rightful address can still ask for another email.
	request_token(&services, "victim@example.org", &client_secret, 2).await;
	let after = pending(&services, &client_secret).await;
	assert_eq!(after.0, before.0);
	assert_ne!(after.1, before.1, "a retry issues a new token");
}
