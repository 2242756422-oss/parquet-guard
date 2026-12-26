// Materialize local absolute paths outside the redistributable evidence.
import { createHash } from 'node:crypto'
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { strict as assert } from 'node:assert'

const script = fileURLToPath(import.meta.url)
const shipped = fileURLToPath(new URL('./evidence/', import.meta.url))

export function configFor(folder, auditDir) {
  const image = resolve(folder, 'files.v5')
  const { sha256, stateRoot } = JSON.parse(readFileSync(join(folder, 'pin.json'), 'utf8'))
  assert.match(stateRoot, /^sha256-[0-9a-f]{64}$/)
  assert.equal(createHash('sha256').update(readFileSync(image)).digest('hex'), sha256)
  const policyPath = resolve(folder, 'policy.json')
  const policy = JSON.parse(readFileSync(policyPath, 'utf8'))
  assert.equal(policy.default, 'deny')
  assert.deepEqual(policy.rules, ['query','read'].map(action => ({
    effect: 'allow', action, principal: 'box:reader', kind: 'chunk'
  })))
  return { agentId: 'framecheck', auditDir: resolve(auditDir),
    mounts: [{ id: 'catalog', path: image, sha256, stateRoot, principal: 'box:reader',
      agents: ['framecheck'], policyPath }] }
}

if (process.argv[1] && resolve(process.argv[1]) === script) {
  if (process.argv.length !== 3) throw new Error('Usage: node mount.mjs <new-private-directory>')
  const dir = resolve(process.argv[2])
  const data = configFor(shipped, join(dir,'audit'))
  mkdirSync(dir, {mode:0o700})
  const file = join(dir, 'mount.json')
  writeFileSync(file, JSON.stringify(data,null,2) + '\n', {mode:0o600, flag:'wx'})
  console.log(file)
}
