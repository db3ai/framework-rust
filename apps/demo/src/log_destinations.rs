//! Notes console, operator file, custom journal and optional mail preview.

use std::{
	path::{Path, PathBuf},
	sync::Arc,
};

use db3_app::logging::{
	EmailLogOptions, FileTransport, Level, Log, LogDestination, LogError, LogOptions, LogRoute,
	LogTransport,
};
use db3_app::mail::Mail;
use db3_app::server::App;

/// Opens the configured Notes logger and gives the host ownership of each destination.
pub async fn configure(host: &App, directory: &Path) -> Result<Arc<Log>, LogError> {
	let options = LogOptions {
		file: std::env::var_os("PLATFORM_LOG_FILE")
			.is_none()
			.then(|| directory.join("application.jsonl")),
		..Default::default()
	};
	let Some(directory) = std::env::var("DB3_NOTES_LOG_DIRECTORY")
		.ok()
		.map(|path| path.trim().to_owned())
		.filter(|path| !path.is_empty())
		.map(PathBuf::from)
	else {
		return host.configure_logging(options).await;
	};
	let journal = directory.join("incidents.jsonl");
	let mut routes = vec![
		LogRoute {
			destination: LogDestination::Console,
			level: Some(Level::Warn),
		},
		LogRoute {
			destination: LogDestination::File(directory.join("application.jsonl")),
			level: Some(Level::Info),
		},
		LogRoute {
			destination: LogDestination::Custom(Box::new(move || {
				Box::pin(async move {
					Ok(Arc::new(FileTransport::open(journal).await?) as Arc<dyn LogTransport>)
				})
			})),
			level: Some(Level::Info),
		},
	];
	if let Ok(outbox) = std::env::var("DB3_NOTES_NOTIFICATION_OUTBOX") {
		let outbox = PathBuf::from(outbox.trim());
		if !outbox.as_os_str().is_empty() {
			let mut options = EmailLogOptions::new(vec!["operator@example.test".into()]);
			options.subject_prefix = "Notes incident".into();
			routes.push(LogRoute {
				destination: LogDestination::Email {
					options,
					resolve: Arc::new(move || Arc::new(Mail::file(outbox.clone()))),
				},
				level: None,
			});
		}
	}
	host.configure_logging_with_transports(options, routes)
		.await
}
