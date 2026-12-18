import { existsSync, realpathSync } from 'node:fs';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { runNativeDevelopment } from './nativeDevelopment.mjs';

const root = fileURLToPath(new URL('../../', import.meta.url));
const client = existsSync(resolve(root, 'apps/demo/client')) ? 'apps/demo/client' : 'client';
const websocket = client === 'client' ? 'framework-preview/client.js' : 'packages/app/src/websocket/client.js';
const passkeys = resolve(root, client, '../assets/auth/passkeys.mjs');

await runNativeDevelopment({
	root,
	sourcePaths: [client, websocket, passkeys, realpathSync(resolve(root, 'node_modules'))],
	serverEntry: `/${client}/entry-server.js`,
});
