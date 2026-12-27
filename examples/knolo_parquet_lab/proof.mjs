// Apache-2.0. The only publishable inputs are the six files named here.
import assert from 'node:assert/strict';
import { configFor } from './mount.mjs';
import { spawn, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync,
  readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('.', import.meta.url));
const bin = pkg => join(root, 'node_modules', '@knolo', pkg, 'bin',
  pkg === 'cli' ? 'knolo.mjs' : 'knolo-' + pkg + '.mjs');
const read = f => readFileSync(f, 'utf8');
const json = f => JSON.parse(read(f));
const save = (path, obj) => writeFileSync(path, JSON.stringify(obj, null, 2) + '\n');
const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const bundled = join(root, 'evidence');
const sql = 'width_px >= 3840 AND height_px >= 2160';
const prompts = {
  twins: 'identical trailers different row pairings',
  pruning: 'prune impossible groups count fixed groups',
  nulls: 'missing null counts recorded zero',
  trace: 'contact sheet scan trace',
  scope: 'unsupported layouts safe fallback',
  snapshot: 'snapshot binding cached count answers',
};
const names = Object.keys(prompts);
const dir = mkdtempSync(join(tmpdir(), 'framecheck-'));
const out = join(dir, 'box');
const data = join(dir, 'portable');
const mount = join(dir, 'mount.json');
const env = { HOME: dir, USERPROFILE: dir, TMPDIR: dir, PATH: process.env.PATH,
  ...(process.env.SystemRoot ? {SystemRoot: process.env.SystemRoot} : {}) };

function run(pkg, args, expectSuccess = true) {
  const result = spawnSync(process.execPath, [bin(pkg), ...args],
    { cwd: dir, env, encoding: 'utf8', timeout: 30000, maxBuffer: 4_000_000 });
  if (result.error) throw result.error;
  assert.equal(result.status === 0, expectSuccess,
    [pkg, args[0], args[1], result.status, result.stderr, result.stdout].join(' '));
  return result.stdout.trim();
}

function build() {
  const source = join(dir, 'cards');
  const config = join(dir, 'box.json');
  mkdirSync(source);
  mkdirSync(data);
  for (const name of names) {
    const rel = name + '.md';
    copyFileSync(join(root, 'cards', rel), join(source, rel));
  }
  save(config, { output: out, grokHome: dir, agentId: 'box', agents: ['box'],
    autoRebuild: false, scopes: { files: { roots: [source] },
      skills: { roots: [] }, memory: { roots: [] }, transcripts: { roots: [] } } });
  run('box', ['build', '--config', config]);
  const { scopes, skipped } = json(join(out, 'pins.json'));
  assert.deepEqual(Object.keys(scopes), ['files']);
  assert.deepEqual(skipped, []);
  run('box', ['export', '--config', config, '--scope', 'files', '--out',
    join(dir, 'export'), '--license', 'Apache-2.0']);
  for (const name of ['files.v5','policy.json']) {
    copyFileSync(join(out, name), join(data, name));
  }
  const {sha256, stateRoot} = scopes.files;
  const image = join(data, 'files.v5');
  assert.equal(sha(readFileSync(image)), sha256);
  run('cli', ['verify', image]);
  save(join(data, 'pin.json'), {sha256, stateRoot});
  save(mount, configFor(data, join(dir, 'audit')));
  return {sha256, stateRoot};
}

// One request at a time on the published MCP server's stdio transport.
async function serve(fn) {
  const child = spawn(process.execPath, [bin('mcp'), '--config', mount],
    { cwd: dir, env, stdio: ['pipe','pipe','pipe'] });
  const lines = createInterface({input:child.stdout});
  const messages = lines[Symbol.asyncIterator]();
  let id = 0, stderr = '';
  child.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk; });
  const timeout = setTimeout(() => child.kill(), 30000);
  const send = m => child.stdin.write(JSON.stringify({jsonrpc:'2.0', ...m}) + '\n');
  async function rpc(method, params) {
    send({id: ++id, method, params});
    for (;;) {
      const line = await messages.next();
      assert(!line.done, 'MCP stopped. ' + stderr);
      const response = JSON.parse(line.value);
      if (response.id === undefined) continue;
      assert.equal(response.id, id);
      assert(!response.error, JSON.stringify(response.error));
      return response.result;
    }
  }
  try {
    await rpc('initialize', { protocolVersion:'2025-11-25', capabilities:{},
      clientInfo: {name:'framecheck',version:'1.0.0'} });
    send({method:'notifications/initialized',params:{}});
    await fn(async (name, args={}) => {
      const reply = await rpc('tools/call', {name, arguments:args});
      assert(!reply.isError, JSON.stringify(reply.content));
      return reply.structuredContent ?? JSON.parse(reply.content[0].text);
    });
  } finally {
    clearTimeout(timeout);
    child.stdin.end();
    lines.close();
    child.kill();
  }
}

function resolveCount(fact, key, query = sql, unit = 'pixels') {
  if (fact.sql !== query || fact.unit !== unit || !Object.hasOwn(fact.counts, key))
    return 'READ';
  return fact.counts[key];
}

function snapshotFact(card) {
  return JSON.parse(card.split('```json\n')[1].split('\n```')[0]);
}

function checkAttachments(card) {
  const fact = snapshotFact(card);
  const report = json(join(root, 'fixtures', 'report.json'));
  let previous;
  for (const name of ['paired', 'reversed']) {
    const b = readFileSync(join(root,'fixtures',name+'.parquet'));
    const end = b.subarray(-8 - b.readUInt32LE(b.length-8));
    assert.equal(sha(end), report.trailer_sha256);
    if (previous) assert.deepEqual(end, previous);
    previous = end;
    const key = sha(b);
    assert.equal(key, report.files[name].sha256);
    assert.equal(resolveCount(fact, key), report.files[name].matches);
    assert.equal(resolveCount(fact, sha(end)), 'READ');
    assert.equal(resolveCount(fact, key, sql.replace('3840','4096')), 'READ');
    assert.equal(resolveCount(fact, key, sql, 'points'), 'READ');
  }
  assert.equal(resolveCount(fact, 'unseen'), 'READ');
  console.log('Cache: 7, 4. Shared trailer, other predicate, other units and unseen snapshot: READ.');
}

function checkFile(folder, name) {
  const path = join(folder, name + '.json');
  const bundle = json(path);
  const image = join(folder, 'files.v5');
  const verify = JSON.parse(run('cli', ['receipt', 'verify', path, '--pack', image]));
  assert(verify.ok && verify.decision === 'allow' && verify.redactedCaller);
  assert.equal(verify.receiptId, bundle.receipt.receiptId);
  const cite = JSON.parse(run('cli', ['receipt', 'cite', path, '--pack', image]));
  assert.equal(bundle.pack.byteSha256, sha(readFileSync(image)));
  assert.equal(bundle.pack.stateRoot, json(join(folder, 'pin.json')).stateRoot);
  assert.equal(bundle.receipt?.query ?? bundle.record?.query, prompts[name]);
  assert.equal(cite.bundleSha256, 'sha256-' + sha(readFileSync(path)));
  assert.equal(cite.pack.stateRoot, bundle.pack.stateRoot);
  assert.equal(cite.pack.byteSha256, bundle.pack.byteSha256);
  return {query:prompts[name], verify, cite};
}

async function queryCard(call, name, pin) {
  const query = prompts[name];
  const result = await call('knolo_search', {query, imageIds:['catalog'], limit:6});
  const hit = result.hits[0];
  assert(hit && hit.match === 'all', 'no full match: ' + name);
  const {objectId, imageId, stateRoot, receiptId} = hit;
  assert.equal(stateRoot, pin.stateRoot);
  const {content} = await call('knolo_get', {objectId, imageId, stateRoot});
  const original = read(join(root, 'cards', name+'.md')).trim();
  assert(content.endsWith(original), 'wrong source for ' + name);
  return {content, objectId, imageId, receiptId};
}

// Retrieve just the two public cards the local answer tool needs. Cite the
// fixed portable receipts after checking their hits against this live mount.
async function evidence() {
  const pin = json(join(bundled, 'pin.json'));
  save(mount, configFor(bundled, join(dir, 'audit')));
  const citations = {};
  let fact;
  await serve(async call => {
    const status = await call('knolo_verify');
    assert.equal(status.results[0].valid, true);
    assert.equal(status.results[0].stateRoot, pin.stateRoot);
    for (const name of ['snapshot', 'pruning']) {
      const {content, objectId, imageId} = await queryCard(call, name, pin);
      const {verify, cite} = checkFile(bundled, name);
      const {receipt} = json(join(bundled, name + '.json'));
      assert.equal(imageId, receipt.imageId);
      assert.equal(receipt.returned.length, 1);
      assert.equal(objectId, receipt.returned[0].objectId);
      citations[name] = {receiptId:verify.receiptId, objectId, cite};
      if (name === 'snapshot') fact = snapshotFact(content);
    }
  });
  return {fact, citations};
}

async function capture(pin) {
  const outputs = {};
  await serve(async call => {
    const status = await call('knolo_status');
    const verify = await call('knolo_verify');
    assert.equal(verify.results[0].valid, true);
    assert.equal(verify.results[0].stateRoot, pin.stateRoot);
    assert(status);
    for (const name of names) {
      const {content, receiptId} = await queryCard(call, name, pin);
      if (name === 'snapshot') checkAttachments(content);
      const path = join(data, name + '.json');
      run('cli', ['receipt','export',receiptId,'--config',mount,'--redact','--out',path]);
      outputs[name] = checkFile(data, name);
      console.log('OK', name, receiptId);
    }
    const unknown = await call('knolo_search',{query:'wombat astrometry'});
    assert.equal(unknown.hits.length, 0);
  });
  save(join(data, 'output.json'), outputs);
}

function checkPublished(pin) {
  assert.deepEqual(json(join(bundled, 'pin.json')), pin);
  for (const name of ['files.v5','policy.json'])
    assert.deepEqual(readFileSync(join(bundled, name)), readFileSync(join(data, name)));
  const privateDir = join(dir, 'local config');
  const create = () => spawnSync(process.execPath, [join(root,'mount.mjs'), privateDir],
    {cwd:dir, env, encoding:'utf8', timeout:10000});
  const setup = create();
  assert.equal(setup.status, 0, setup.stderr);
  const printed = setup.stdout.trim();
  assert.equal(printed, join(privateDir,'mount.json'));
  const config = json(printed);
  assert.deepEqual(config, configFor(bundled, join(privateDir,'audit')));
  assert.notEqual(create().status, 0, 'existing directory must be left alone');
  assert.deepEqual(json(printed),config);
  const saved = json(join(bundled, 'output.json'));
  for (const name of names) {
    assert.deepEqual(checkFile(bundled, name), saved[name]);
    const recorded = json(join(bundled, name + '.json')).receipt;
    const fresh = json(join(data, name + '.json')).receipt;
    assert.deepEqual(recorded.returned, fresh.returned);
    assert.deepEqual(recorded.queryResult.plan, fresh.queryResult.plan);
    assert.equal(recorded.match, 'all');
  }
  const badBundle = join(dir, 'mismatch.json');
  const wrong = json(join(bundled,'snapshot.json'));
  wrong.pack.stateRoot = 'sha256-' + '0'.repeat(64);
  save(badBundle,wrong);
  for (const action of ['verify','cite'])
    run('cli', ['receipt',action,badBundle,'--pack',join(bundled,'files.v5')], false);
  console.log('All published receipts replayed. An incorrect root was rejected by verify and cite.');
}

async function replay() {
  const pin = build();
  console.log('Image', pin);
  await capture(pin);
  if (process.argv[2] === '--record') {
    const dest = process.argv[3] ? join(root,process.argv[3]) : bundled;
    if (existsSync(dest)) throw new Error('Choose an unused output folder.');
    mkdirSync(dest);
    for (const name of readdirSync(data)) copyFileSync(join(data, name), join(dest, name));
  } else {
    checkPublished(pin);
  }
}

try {
  if (process.argv[2] === '--evidence') {
    console.log(JSON.stringify(await evidence()));
  } else {
    await replay();
  }
} finally {
  rmSync(dir, {force:true, recursive:true});
}
