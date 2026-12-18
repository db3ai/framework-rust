import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import fs from 'node:fs/promises';

const root = path.dirname(fileURLToPath(import.meta.url));
const modules = process.env.DB3_FRONTEND_MODULES;
if (!modules) throw new Error('Set DB3_FRONTEND_MODULES to an installed Vue 3 + esbuild node_modules directory. Prebuilt assets are committed for Rust-only runs.');
const require = createRequire(path.join(modules, '../package.json'));
const { build } = require('esbuild');
await fs.mkdir(path.join(root, '../assets'), { recursive: true });
const common = { bundle: true, minify: true, legalComments: 'eof', nodePaths: [modules], platform: 'browser', target: 'es2020', define: { 'process.env.NODE_ENV': '"production"', __VUE_OPTIONS_API__: 'true', __VUE_PROD_DEVTOOLS__: 'false', __VUE_PROD_HYDRATION_MISMATCH_DETAILS__: 'true' } };
await build({ ...common, entryPoints: [path.join(root, 'entry-client.js')], outfile: path.join(root, '../assets/client.js'), format: 'iife' });
await build({ ...common, entryPoints: [path.join(root, 'entry-server.js')], outfile: path.join(root, '../assets/server.js'), format: 'iife', globalName: 'DB3Renderer' });
await fs.copyFile(path.join(root, 'style.css'), path.join(root, '../assets/style.css'));
await fs.writeFile(path.join(root, '../assets/ssr-manifest.json'), JSON.stringify({ 'client/app.js': ['/assets/style.css'] }, null, '\t') + '\n');
await fs.copyFile(path.join(modules, 'vue/LICENSE'), path.join(root, '../assets/VUE-LICENSE.txt'));
