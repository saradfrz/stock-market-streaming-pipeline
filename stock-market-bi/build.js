import {mkdir, readFile, writeFile} from 'node:fs/promises';
import {fileURLToPath} from 'node:url';
import {join} from 'node:path';
import {build} from 'esbuild';

const root = fileURLToPath(new URL('.', import.meta.url));
const dist = join(root, 'dist');

await mkdir(join(dist, 'assets'), {recursive: true});
await build({
  entryPoints: [join(root, 'app.jsx')],
  bundle: true,
  outfile: join(dist, 'assets', 'app.js'),
  platform: 'browser',
  format: 'esm',
  target: ['es2020']
});
await writeFile(join(dist, 'index.html'), await readFile(join(root, 'index.html')));
