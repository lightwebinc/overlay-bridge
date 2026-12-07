#!/usr/bin/env node
// observe.mjs runs the BRC-22 submit boundary vectors through the HTTP route
// of a released overlay-express and requires each observation the vectors
// record for overlay-express.
//
//   cd tests/tpnil/brc22-express/<version> && npm ci --ignore-scripts
//   TPNIL_BRC22_VECTORS=<vectors.json> node ../observe.mjs
//
// The package is the one the directory's package-lock.json pins, by version
// and integrity. The server is the package's own OverlayExpress class and its
// own POST /submit route. Two things stand in for the rest of a deployment:
// an engine that records the topics it is handed and answers a fixed
// admittance, and a SQL handle that does nothing. No chain, wallet, database
// or fixture transaction is involved: the request body is one opaque byte.
//
// Copyright 2026 Lightweb Inc. Licensed under the Apache License, Version 2.0.

import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

const fail = why => { console.log(`BRC22 FAIL ${why}`); process.exit(1); };

const vectorsPath = process.env.TPNIL_BRC22_VECTORS;
if (!vectorsPath) fail('TPNIL_BRC22_VECTORS is not set');
const corpus = JSON.parse(fs.readFileSync(vectorsPath, 'utf8'));

// The package under test, from this directory's node_modules, and what the
// lock file says it is.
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

// The recording engine. submit is the one method the route under test calls;
// anything else the server asks of its engine while it starts is answered
// with nothing, and named in the output.
const handed = [];
const asked = new Set();
let admittance = { tm_example_1: { outputsToAdmit: [0], coinsToRetain: [] } };
// The route takes the engine's answer either as submit's return value or
// through the callback submit is given; a response vector is sent both ways.
let answerByCallback = false;
const engine = new Proxy({
  managers: {},
  lookupServices: {},
  async submit(tagged, onSteakReady) {
    handed.push(tagged.topics);
    if (answerByCallback) { onSteakReady(admittance); return undefined; }
    return admittance;
  },
}, {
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

// The server logs each rejected request with a stack; keep its log out of the
// observations.
const quiet = { log() {}, info() {}, warn() {}, error() {}, debug() {} };
const say = console.log;
console.log = () => {};
const server = new OverlayExpress('tpnil-brc22', '0000000000000000000000000000000000000000000000000000000000000001', 'overlay.example.com');
server.configureLogger?.(quiet);
server.configurePort(port);
server.engine = engine;
server.knex = sql;
try {
  await server.start();
} catch (error) {
  console.log = say;
  fail(`the server did not start: ${error.message}`);
}
console.log = say;
// What the server asked of its engine while it started. A request that asks
// the engine for anything but submit fails the run: "the engine was handed
// nothing" must not rest on watching one method alone.
const askedAtStart = [...asked].sort();
asked.clear();

async function post(headers) {
  // start() returns when it has asked to listen; allow the socket a moment.
  for (let attempt = 0; ; attempt++) {
    try {
      return await fetch(`http://127.0.0.1:${port}/submit`, {
        method: 'POST', headers: { 'content-type': 'application/octet-stream', ...headers }, body: new Uint8Array([0]),
      });
    } catch (error) {
      if (attempt >= 20) fail(`the server does not answer on its port: ${error.message}`);
      await new Promise(resolve => setTimeout(resolve, 100));
    }
  }
}

async function submit(header, topicsHeader) {
  if (String(header).toLowerCase() !== 'x-topics') fail(`a vector names the header ${header}; this harness knows X-Topics`);
  const before = handed.length;
  const response = await post({ [header]: topicsHeader });
  const text = await response.text();
  let body;
  try { body = JSON.parse(text); } catch { body = text; }
  if (asked.size > 0) fail(`the request made the server call engine.${[...asked].join(', engine.')}`);
  if (handed.length > before + 1) fail('one request reached the engine more than once');
  return { status: response.status, body, topics: handed.length > before ? handed[handed.length - 1] : null };
}

console.log(`BRC22 overlay-express ${pinned.version} ${pinned.integrity}`);
console.log(`BRC22 vectors ${corpus.id} ${corpus.version}`);
let observed = 0;
for (const vector of corpus.vectors) {
  const recorded = vector.observations.find(o => o.implementation === 'overlay-express');
  if (!recorded) continue;
  const want = recorded.result;
  let got;
  if ('body' in want) {
    // A response vector: the engine answers the vector's admittance, and the
    // observation is what the route puts on the wire around it.
    const fixed = admittance;
    admittance = vector.input.admittance;
    for (const byCallback of [false, true]) {
      answerByCallback = byCallback;
      got = await submit('X-Topics', '["tm_example_1"]');
      if (got.status !== 200 || !isDeepStrictEqual(got.body, want.body)) {
        fail(`${vector.id}: HTTP ${got.status} ${JSON.stringify(got.body)}, recorded body ${JSON.stringify(want.body)}`);
      }
    }
    answerByCallback = false;
    admittance = fixed;
    console.log(`BRC22 ${vector.id} runtime overlay-express: HTTP 200, the engine's answer is the response body, unwrapped: ${JSON.stringify(got.body)}`);
  } else if ('topics' in want) {
    got = await submit(vector.input.header, vector.input.value);
    if (got.status !== 200 || !isDeepStrictEqual(got.topics, want.topics)) {
      fail(`${vector.id}: HTTP ${got.status}, engine handed ${JSON.stringify(got.topics)}, recorded ${JSON.stringify(want.topics)}`);
    }
    console.log(`BRC22 ${vector.id} runtime overlay-express: HTTP 200, engine handed ${JSON.stringify(got.topics)}`);
  } else if ('rejected' in want) {
    got = await submit(vector.input.header, vector.input.value);
    const message = typeof got.body === 'object' && got.body !== null ? String(got.body.message) : String(got.body);
    if (got.status < 400 || got.status > 499 || got.topics !== null || !message.startsWith(want.rejected)) {
      fail(`${vector.id}: HTTP ${got.status} ${JSON.stringify(got.body)}, engine handed ${JSON.stringify(got.topics)}, recorded a rejection "${want.rejected}"`);
    }
    console.log(`BRC22 ${vector.id} runtime overlay-express: HTTP ${got.status}, engine handed nothing, "${message}"`);
  } else {
    fail(`${vector.id}: a recorded result this harness does not know: ${JSON.stringify(want)}`);
  }
  observed++;
}
if (observed === 0) fail('the vectors record no overlay-express observation');
console.log(`BRC22 engine methods the server called while starting, answered with nothing: ${askedAtStart.join(', ') || 'none'}`);
console.log('BRC22 engine methods the server called while handling a request: submit alone');
console.log(`BRC22 runtime: ${observed} vectors observed through overlay-express ${pinned.version}'s HTTP route, each as recorded`);
process.exit(0);
