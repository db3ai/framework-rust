//! Prints a local route inventory from an Nginx configuration snapshot.

use db3_app::network::{parse_nginx_routes, upstream_role};
use db3_demo::DemoResult;
use std::{
	collections::BTreeMap,
	ffi::OsStr,
	io::{self, Read, Write},
};

/// Reads configuration on standard input and reports its routes without booting Notes.
pub(crate) fn run() -> DemoResult {
	let mut args = std::env::args_os().skip(2);
	match args.next() {
		Some(option) if option == OsStr::new("--help") && args.next().is_none() => {
			println!("notes:proxy-routes < nginx.conf");
			return Ok(());
		}
		Some(_) => return Err("supply the Nginx configuration on standard input".into()),
		None => {}
	}
	let mut config = String::new();
	io::stdin().lock().read_to_string(&mut config)?;
	let routes = parse_nginx_routes(&config);
	let roles = routes
		.upstreams
		.keys()
		.map(|name| (*name, upstream_role(name)))
		.collect::<BTreeMap<_, _>>();
	let mut output = io::stdout().lock();
	serde_json::to_writer(
		&mut output,
		&serde_json::json!({ "routes": routes, "roles": roles }),
	)?;
	writeln!(output)?;
	Ok(())
}
