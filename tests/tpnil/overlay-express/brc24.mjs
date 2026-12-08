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
import path from 'node:path';
import { createRequire } from 'node:module';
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

// The SDK the server under test runs with, to read the BEEF it returns.
const { Beef } = createRequire(path.join(process.cwd(), 'package.json'))('@bsv/sdk');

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

// Whether a result meets the vector's expected result: every member the
// vector states must hold.
function meets(id, expected, got) {
  let all = true;
  for (const [key, value] of Object.entries(expected)) {
    if (key === 'rejected') all &&= value === got.rejected;
    else if (key === 'engineAsked') all &&= isDeepStrictEqual(got.question, value);
    else if (key === 'bodyContains') {
      all &&= got.json !== undefined && got.json !== null && typeof got.json === 'object'
        && Object.entries(value).every(([member, stated]) => isDeepStrictEqual(got.json[member], stated));
    } else fail(`${id}: an expected member this harness does not know: ${key}`);
  }
  return all;
}

// The octet-stream answer as overlay-express lays it out. Every field is read;
// the layout the vector records must be this one.
const LAYOUT = ['count: varint', 'txid: 32 bytes, as displayed', 'outputIndex: varint', 'context length: varint', 'context bytes', 'one BEEF for every output'];
function readOctetStream(id, bytes) {
  let at = 0;
  const varint = () => {
    if (at >= bytes.length) fail(`${id}: the octet-stream answer ends inside a field`);
    const first = bytes[at++];
    if (first < 0xfd) return first;
    const width = first === 0xfd ? 2 : first === 0xfe ? 4 : 8;
    if (at + width > bytes.length) fail(`${id}: the octet-stream answer ends inside a field`);
    const value = Number(bytes.readUIntLE(at, Math.min(width, 6)));
    at += width;
    return value;
  };
  const take = n => {
    if (at + n > bytes.length) fail(`${id}: the octet-stream answer ends inside a field`);
    at += n;
    return bytes.subarray(at - n, at);
  };
  const outputs = [];
  for (let n = varint(); n > 0; n--) {
    outputs.push({ txid: take(32).toString('hex'), outputIndex: varint(), context: [...take(varint())] });
  }
  return { outputs, prefixHex: bytes.subarray(0, at).toString('hex'), beef: bytes.subarray(at) };
}

const KNOWN = ['httpStatus', 'rejected', 'engineAsked', 'meetsExpected', 'contentType', 'body', 'layout', 'prefixHex', 'beef', 'bodyHex'];

console.log(`BRC24 overlay-express ${pinned.version} ${pinned.integrity}`);
console.log(`BRC24 vectors ${corpus.id} ${corpus.version}`);
let observed = 0;
for (const vector of corpus.vectors) {
  const recorded = vector.observations.find(o => o.implementation === 'overlay-express');
  if (!recorded) continue;
  if (recorded.evidence !== 'runtime') fail(`${vector.id}: the recorded overlay-express observation is not a runtime one`);
  const want = recorded.result;
  for (const key of Object.keys(want)) {
    if (!KNOWN.includes(key)) fail(`${vector.id}: a recorded result member this harness does not know: ${key}`);
  }
  if (typeof vector.input.body !== 'string') fail(`${vector.id}: no request body`);

  const stated = vector.input.engineAnswer ?? fixed;
  answer = engineAnswer(stated);
  refusal = vector.input.engineError ?? null;
  const before = questions.length;
  const response = await post(port, '/lookup', { 'content-type': 'application/json', ...(vector.input.headers ?? {}) }, vector.input.body, fail);
  const bytes = Buffer.from(await response.arrayBuffer());
  const contentType = (response.headers.get('content-type') ?? '').split(';')[0].trim();
  if (asked.size > 0) fail(`${vector.id}: the request made the server call engine.${[...asked].join(', engine.')}`);
  if (questions.length > before + 1) fail(`${vector.id}: one request reached the engine more than once`);
  const question = questions.length > before ? questions[questions.length - 1] : null;
  const accepted = response.status >= 200 && response.status < 300;

  if (response.status !== want.httpStatus) {
    fail(`${vector.id}: HTTP ${response.status} ${bytes.toString().slice(0, 200)}, recorded ${want.httpStatus}`);
  }
  if (Boolean(want.rejected) === accepted) {
    fail(`${vector.id}: recorded rejected=${Boolean(want.rejected)} with HTTP ${response.status}`);
  }
  // An observation that records no question is one where the engine was not
  // asked.
  if (!isDeepStrictEqual(question, 'engineAsked' in want ? want.engineAsked : null)) {
    fail(`${vector.id}: the engine was ${question === null ? 'not asked' : `asked ${JSON.stringify(question)}`}, recorded ${'engineAsked' in want ? JSON.stringify(want.engineAsked) : 'as not asked'}`);
  }
  if ('contentType' in want && contentType !== want.contentType) {
    fail(`${vector.id}: content type ${contentType}, recorded ${want.contentType}`);
  }
  let json;
  if (contentType === 'application/json') {
    try { json = JSON.parse(bytes.toString()); } catch { fail(`${vector.id}: the body is not JSON: ${bytes.toString().slice(0, 200)}`); }
  }
  let shown = '';
  if ('body' in want) {
    if (!isDeepStrictEqual(json, want.body)) fail(`${vector.id}: body ${bytes.toString().slice(0, 400)}, recorded ${JSON.stringify(want.body)}`);
    shown = `, body ${JSON.stringify(json)}`;
  }
  if (contentType === 'application/octet-stream') {
    // Read every field, then the BEEF with the server's own SDK, and compare
    // each with what the vector's engine answer states.
    for (const key of ['layout', 'prefixHex', 'beef', 'bodyHex']) if (!(key in want)) fail(`${vector.id}: an octet-stream answer needs a recorded ${key}`);
    if (!isDeepStrictEqual(want.layout, LAYOUT)) fail(`${vector.id}: the recorded layout is not the one this harness reads`);
    const read = readOctetStream(vector.id, bytes);
    if (bytes.toString('hex') !== want.bodyHex) fail(`${vector.id}: the body is not the recorded bodyHex`);
    if (read.prefixHex !== want.prefixHex) fail(`${vector.id}: the outputs are ${read.prefixHex}, recorded ${want.prefixHex}`);
    const txid = vector.input.fixture?.txid;
    const wantOutputs = stated.outputs.map(o => ({ txid, outputIndex: o.outputIndex, context: o.context ?? [] }));
    if (!isDeepStrictEqual(read.outputs, wantOutputs)) fail(`${vector.id}: the outputs read ${JSON.stringify(read.outputs)}, the engine answered ${JSON.stringify(wantOutputs)}`);
    let beef;
    try { beef = Beef.fromBinary([...read.beef]); } catch (error) { fail(`${vector.id}: what follows the outputs is not one BEEF: ${error.message}`); }
    const got = {
      magicHex: read.beef.subarray(0, 4).toString('hex'),
      containsFixtureTransaction: Boolean(beef.findTxid(txid)),
      equalsServiceBytes: stated.outputs.length === 1 && read.beef.toString('hex') === stated.outputs[0].beefHex,
    };
    if (!isDeepStrictEqual(got, want.beef)) fail(`${vector.id}: the BEEF is ${JSON.stringify(got)}, recorded ${JSON.stringify(want.beef)}`);
    shown = `, ${bytes.length} bytes: ${read.prefixHex} then a BEEF of ${read.beef.length} bytes ${JSON.stringify(got)}`;
  } else if ('prefixHex' in want || 'beef' in want || 'layout' in want || 'bodyHex' in want) {
    fail(`${vector.id}: an octet-stream answer is recorded; the content type is ${contentType}`);
  }
  if (vector.expected !== null && vector.expected !== undefined) {
    const met = meets(vector.id, vector.expected, { rejected: !accepted, question, json });
    if (met !== want.meetsExpected) fail(`${vector.id}: meets the expected result: ${met}, recorded ${want.meetsExpected}`);
    shown += met ? '; meets the expected result' : '; does not meet the expected result';
  } else if ('meetsExpected' in want) {
    fail(`${vector.id}: meetsExpected is recorded for a vector with no expected result`);
  }
  console.log(`BRC24 ${vector.id} runtime overlay-express: HTTP ${response.status}${contentType ? ` ${contentType}` : ''}, engine ${question === null ? 'not asked' : `asked ${JSON.stringify(question)}`}${shown}`);
  if (process.env.TPNIL_BRC24_SHOW_BODY && contentType === 'application/octet-stream') console.log(`BRC24 ${vector.id} bodyHex ${bytes.toString('hex')}`);
  observed++;
}
if (observed === 0) fail('the vectors record no overlay-express observation');
console.log(`BRC24 engine methods the server called while starting, answered with nothing: ${askedAtStart.join(', ') || 'none'}`);
console.log('BRC24 engine methods the server called while handling a request: lookup alone');
console.log(`BRC24 runtime: ${observed} vectors observed through overlay-express ${pinned.version}'s HTTP route, each as recorded`);
process.exit(0);
