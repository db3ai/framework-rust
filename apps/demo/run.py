#!/usr/bin/env python3
"""Build and launch an isolated local db3 Rust demo, removing owned resources on exit."""
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, quote, unquote
import argparse
import os
import secrets
import shutil
import signal
import subprocess
import tempfile


def database_command(client, settings, environment, statement):
	"""Execute only launcher-authored SQL against the explicitly configured local account."""
	arguments=[client,'--no-defaults','--host='+settings.hostname,'--port='+str(settings.port or 3306),'--user='+unquote(settings.username or ''),'--execute='+statement]
	subprocess.run(arguments,env=environment,check=True,stdout=subprocess.DEVNULL)


def main():
	"""Own a uniquely named schema, data directory and child process through graceful cleanup."""
	parser=argparse.ArgumentParser(description=__doc__)
	parser.add_argument('--port',type=int,default=3002)
	parser.add_argument('--binary',type=Path,help='Use an already-built db3-demo executable')
	arguments=parser.parse_args()
	admin=os.environ.get('DB3_DEMO_ADMIN_URL') or os.environ.get('DB3_TEST_DATABASE_URL')
	if not admin:raise SystemExit('Set DB3_DEMO_ADMIN_URL to a local test account allowed to create/drop dedicated demo databases.')
	settings=urlsplit(admin)
	if settings.scheme!='mysql' or settings.hostname not in ('127.0.0.1','localhost','::1'):raise SystemExit('The isolated demo launcher requires an explicit localhost mysql URL.')
	client=shutil.which('mariadb') or shutil.which('mysql')
	if not client:raise SystemExit('A MariaDB/MySQL command-line client is required to own and clean up the demo database.')
	root=Path(__file__).resolve().parents[2]
	environment=os.environ.copy()
	if arguments.binary:
		binary=arguments.binary.resolve()
	else:
		subprocess.run(['cargo','build','--offline','-p','db3-demo'],cwd=root,env=environment,check=True)
		target=Path(environment.get('CARGO_TARGET_DIR',root/'target'))
		binary=(target/'debug/db3-demo').resolve()
	if not binary.is_file():raise SystemExit('Demo executable is missing: '+str(binary))
	name='db3_rust_demo_'+secrets.token_hex(10)
	data=Path(tempfile.mkdtemp(prefix='db3-rust-demo-'))
	environment['MYSQL_PWD']=unquote(settings.password or '')
	environment['DB3_DEMO_DATABASE_URL']=urlunsplit((settings.scheme,settings.netloc,'/'+name,'',''))
	environment['DB3_DEMO_DATA_ROOT']=str(data)
	environment['DB3_DEMO_PORT']=str(arguments.port)
	process=None
	created=False
	previous={}
	try:
		database_command(client,settings,environment,'CREATE DATABASE `'+name+'`')
		created=True
		process=subprocess.Popen([str(binary)],cwd=root,env=environment)
		def stop_child(signum, _frame):
			"""Forward only this launcher's termination signals to its owned demo process."""
			if process.poll() is None:process.send_signal(signum)
		for name_signal in (signal.SIGINT,signal.SIGTERM):previous[name_signal]=signal.signal(name_signal,stop_child)
		print('Dedicated demo data: '+str(data),flush=True)
		return process.wait()
	finally:
		if process is not None and process.poll() is None:
			process.terminate()
			try:process.wait(timeout=15)
			except subprocess.TimeoutExpired:process.kill();process.wait()
		for signum,handler in previous.items():signal.signal(signum,handler)
		if created:database_command(client,settings,environment,'DROP DATABASE `'+name+'`')
		shutil.rmtree(data,ignore_errors=True)
		print('Removed the owned demo database and data directory.',flush=True)


if __name__=='__main__':raise SystemExit(main())
