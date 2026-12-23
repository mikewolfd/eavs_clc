/**
 * Serves dist/site the way GitHub Pages does, to check the static site before it is published:
 * /a finds a.html, a folder finds its index.html, and anything else gets 404.html.
 */
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';

const ROOT = path.resolve('dist/site');
const PORT = Number(process.env.PORT ?? 4173);
const TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript',
  '.css': 'text/css',
  '.json': 'application/json',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.xml': 'application/xml',
};

const isFile = (f: string) => fs.statSync(f, { throwIfNoEntry: false })?.isFile() ?? false;

http
  .createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://localhost');
    let target: string;
    try {
      target = path.join(ROOT, path.normalize(decodeURIComponent(url.pathname)));
    } catch {
      res.writeHead(400).end();
      return;
    }
    const send = (file: string, status = 200) => {
      res.writeHead(status, { 'Content-Type': TYPES[path.extname(file)] ?? 'application/octet-stream' });
      fs.createReadStream(file).pipe(res);
    };
    if (isFile(target)) send(target);
    else if (isFile(`${target}.html`)) send(`${target}.html`);
    else if (isFile(path.join(target, 'index.html'))) {
      if (url.pathname.endsWith('/')) send(path.join(target, 'index.html'));
      else res.writeHead(301, { Location: `${url.pathname}/${url.search}` }).end();
    } else send(path.join(ROOT, '404.html'), 404);
  })
  .listen(PORT, () => console.log(`Static site on http://localhost:${PORT}`));
