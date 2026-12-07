#!/usr/bin/env node
// brc24.mjs runs the BRC-24 lookup boundary vectors through the HTTP route of
// a released overlay-express and requires each observation the vectors record
// for overlay-express.
//
//   cd tests/tpnil/overlay-express/<version> && npm ci --ignore-scripts
//   TPNIL_BRC24_VECTORS=<vectors.json> node ../brc24.mjs
//
// The server is the package's own OverlayExpress class and its own
// POST /lookup route (server.mjs). The engine is a stand-in that records the
// question it is asked and returns the answer, or the refusal, each vector
// states. No chain, storage or lookup service is involved.
//
// Copyright 2026 Lightweb Inc. Licensed under the Apache License, Version 2.0.

import fs from 'node:fs';
import { isDeepStrictEqual } from 'node:util';
import { startOverlayExpress, post } from './server.mjs';

const fail = why => { console.log(`BRC24 FAIL ${why}`); process.exit(1); };

const vectorsPath = process.env.TPNIL_BRC24_VECTORS;
if (!vectorsPath) fail('TPNIL_BRC24_VECTORS is not set');
const corpus = JSON.parse(fs.readFileSync(vectorsPath, 'utf8'));

// The stand-in engine: lookup is the one method the route under test calls.
const questions = [];
let answer = null;
let refusal = null;
const { pinned, port, asked, askedAtStart } = await startOverlayExpress({
  async lookup(question) {
    questions.push(question);
    if (refusal !== null) throw new Error(refusal);
    return answer;
  },
}, fail);

// The answer a vector gets when it states none: that of
// brc24.response.output-list.
const fixed = corpus.vectors.find(v => v.id === 'brc24.response.output-list')?.input.engineAnswer;
if (!fixed) fail('brc24.response.output-list states no engine answer');

// An engine answer as the vector states it, with beefHex given as bytes.
const fromHex = hex => {
  if (!/^([0-9a-f]{2})+$/.test(hex)) fail('a beefHex that is not lower-case hex of whole bytes');
  return [...Buffer.from(hex, 'hex')];
};
const engineAnswer = stated => ({
  ...stated,
  ...(stated.outputs ? { outputs: stated.outputs.map(({ beefHex, ...rest }) => (beefHex ? { ...rest, beef: fromHex(beefHex) } : rest)) } : {}),
});

console.log(`BRC24 overlay-express ${pinned.version} ${pinned.integrity}`);
console.log(`BRC24 vectors ${corpus.id} ${corpus.version}`);
let observed = 0;
for (const vector of corpus.vectors) {
  const recorded = vector.observations.find(o => o.implementation === 'overlay-express');
  if (!recorded) continue;
  if (recorded.evidence !== 'runtime') fail(`${vector.id}: the recorded overlay-express observation is not a runtime one`);
  const want = recorded.result;
  for (const key of Object.keys(want)) {
    if (!['httpStatus', 'rejected', 'engineAsked', 'contentType', 'body', 'layout', 'prefixHex', 'beefMagicHex'].includes(key)) {
      fail(`${vector.id}: a recorded result member this harness does not know: ${key}`);
    }
  }
  if (typeof vector.input.body !== 'string') fail(`${vector.id}: no request body`);

  answer = engineAnswer(vector.input.engineAnswer ?? fixed);
  refusal = vector.input.engineError ?? null;
  const before = questions.length;
  const response = await post(port, '/lookup', { 'content-type': 'application/json', ...(vector.input.headers ?? {}) }, vector.input.body, fail);
  const bytes = Buffer.from(await response.arrayBuffer());
  const contentType = (response.headers.get('content-type') ?? '').split(';')[0].trim();
  if (asked.size > 0) fail(`${vector.id}: the request made the server call engine.${[...asked].join(', engine.')}`);
  if (questions.length > before + 1) fail(`${vector.id}: one request reached the engine more than once`);
  const question = questions.length > before ? questions[questions.length - 1] : null;

  if (response.status !== want.httpStatus) {
    fail(`${vector.id}: HTTP ${response.status} ${bytes.toString().slice(0, 200)}, recorded ${want.httpStatus}`);
  }
  if (Boolean(want.rejected) === (response.status >= 200 && response.status < 300)) {
    fail(`${vector.id}: recorded rejected=${Boolean(want.rejected)} with HTTP ${response.status}`);
  }
  // A rejection that records no question is one the engine never saw.
  if (want.rejected && !('engineAsked' in want) && question !== null) {
    fail(`${vector.id}: the engine was asked ${JSON.stringify(question)}; recorded as not asked`);
  }
  if ('engineAsked' in want && !isDeepStrictEqual(question, want.engineAsked)) {
    fail(`${vector.id}: the engine was asked ${JSON.stringify(question)}, recorded ${JSON.stringify(want.engineAsked)}`);
  }
  if ('contentType' in want && contentType !== want.contentType) {
    fail(`${vector.id}: content type ${contentType}, recorded ${want.contentType}`);
  }
  let shown = '';
  if ('body' in want) {
    let body;
    try { body = JSON.parse(bytes.toString()); } catch { fail(`${vector.id}: the body is not JSON: ${bytes.toString().slice(0, 200)}`); }
    if (!isDeepStrictEqual(body, want.body)) fail(`${vector.id}: body ${JSON.stringify(body)}, recorded ${JSON.stringify(want.body)}`);
    shown = `, body ${JSON.stringify(body)}`;
  }
  if ('prefixHex' in want) {
    // The octet-stream answer: the recorded prefix (count, txid, output index,
    // context), then one BEEF to the end of the body.
    const hex = bytes.toString('hex');
    if (!hex.startsWith(want.prefixHex)) fail(`${vector.id}: the body starts ${hex.slice(0, want.prefixHex.length)}, recorded ${want.prefixHex}`);
    if (!hex.slice(want.prefixHex.length).startsWith(want.beefMagicHex)) {
      fail(`${vector.id}: after the outputs comes ${hex.slice(want.prefixHex.length, want.prefixHex.length + 8)}, recorded ${want.beefMagicHex}`);
    }
    shown = `, ${bytes.length} bytes: ${want.prefixHex} then a BEEF of ${bytes.length - want.prefixHex.length / 2} bytes`;
  }
  console.log(`BRC24 ${vector.id} runtime overlay-express: HTTP ${response.status}${contentType ? ` ${contentType}` : ''}, engine ${question === null ? 'not asked' : `asked ${JSON.stringify(question)}`}${shown}`);
  observed++;
}
if (observed === 0) fail('the vectors record no overlay-express observation');
console.log(`BRC24 engine methods the server called while starting, answered with nothing: ${askedAtStart.join(', ') || 'none'}`);
console.log('BRC24 engine methods the server called while handling a request: lookup alone');
console.log(`BRC24 runtime: ${observed} vectors observed through overlay-express ${pinned.version}'s HTTP route, each as recorded`);
process.exit(0);
