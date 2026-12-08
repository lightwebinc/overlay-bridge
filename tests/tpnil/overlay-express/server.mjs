// server.mjs starts the released @bsv/overlay-express of the current
// directory's lock file in front of a stand-in engine, for the boundary
// harnesses beside it (brc22.mjs, brc24.mjs).
//
// The server is the package's own OverlayExpress class and its own routes.
// Two things stand in for the rest of a deployment: the engine methods the
// caller gives, and a SQL handle that does nothing. Any other engine method
// the server calls is answered with nothing and named in `asked`.
//
// Copyright 2026 Lightweb Inc. Licensed under the Apache License, Version 2.0.

import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';

// startOverlayExpress(methods, fail) -> { pinned, port, asked, askedAtStart }
//   pinned        the lock file's entry for the package (version, integrity)
//   asked         engine methods called since start, other than `methods`
//   askedAtStart  those called while the server started, sorted
export async function startOverlayExpress(methods, fail) {
  const here = process.cwd();
  for (const file of ['package-lock.json', 'node_modules/@bsv/overlay-express/package.json']) {
    if (!fs.existsSync(path.join(here, file))) fail(`${file} is not here: run from a version directory, after npm ci`);
  }
  process.on('uncaughtException', error => fail(`uncaught: ${error.message}`));
  const lock = JSON.parse(fs.readFileSync(path.join(here, 'package-lock.json'), 'utf8'));
  const pinned = lock.packages['node_modules/@bsv/overlay-express'];
  const installed = JSON.parse(fs.readFileSync(path.join(here, 'node_modules/@bsv/overlay-express/package.json'), 'utf8'));
  if (installed.version !== pinned.version) fail(`installed ${installed.version}, locked ${pinned.version}`);
  const entry = createRequire(path.join(here, 'package.json')).resolve('@bsv/overlay-express');
  const loaded = await import(pathToFileURL(entry).href);
  const OverlayExpress = loaded.default?.default ?? loaded.default;

  const asked = new Set();
  const engine = new Proxy({ managers: {}, lookupServices: {}, ...methods }, {
    get(target, key) {
      if (key in target) return target[key];
      if (typeof key === 'symbol' || key === 'then') return undefined;
      asked.add(key);
      return async () => ({});
    },
  });
  // A SQL handle that accepts any call: start() runs its migrations on it.
  const sql = new Proxy(function () {}, {
    get: (_, key) => (typeof key === 'symbol' || key === 'then' ? undefined : sql),
    apply: () => sql,
  });

  const port = await new Promise((resolve, reject) => {
    const probe = net.createServer();
    probe.once('error', reject);
    probe.listen(0, '127.0.0.1', () => { const p = probe.address().port; probe.close(() => resolve(p)); });
  });

  // The server logs each rejected request with a stack; keep its log out of
  // the observations.
  const quiet = { log() {}, info() {}, warn() {}, error() {}, debug() {} };
  const say = console.log;
  console.log = () => {};
  try {
    const server = new OverlayExpress('tpnil-boundary', '0000000000000000000000000000000000000000000000000000000000000001', 'overlay.example.com');
    server.configureLogger?.(quiet);
    server.configurePort(port);
    server.engine = engine;
    server.knex = sql;
    await server.start();
  } catch (error) {
    console.log = say;
    fail(`the server did not start: ${error.message}`);
  }
  console.log = say;
  const askedAtStart = [...asked].sort();
  asked.clear();
  return { pinned, port, asked, askedAtStart };
}

// post(port, route, headers, body, fail): one request. start() returns when
// it has asked to listen, so the first request allows the socket a moment.
export async function post(port, route, headers, body, fail) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await fetch(`http://127.0.0.1:${port}${route}`, { method: 'POST', headers, body });
    } catch (error) {
      if (attempt >= 20) fail(`the server does not answer on its port: ${error.message}`);
      await new Promise(resolve => setTimeout(resolve, 100));
    }
  }
}
