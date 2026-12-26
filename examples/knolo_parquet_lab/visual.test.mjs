import test from 'node:test'
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import './lab.js'
import { fileURLToPath } from 'node:url'

const read = name => readFileSync(fileURLToPath(new URL(name, import.meta.url)))
const {fact, report} = JSON.parse(read('index.html').toString()
  .split('<script id="data" type="application/json">')[1].split('</script>')[0])
const { choices, describe, last } = FrameLab.lab(report)

test('the two real files are the first and last of 720 distinct permutations', () => {
  assert.equal(choices.length, 720)
  assert.equal(new Set(choices.map(x => x.join(','))).size,720)
  const plan = describe(...report.thresholds)
  for (const [name, i] of [['paired',0],['reversed',last]]) {
    const snapshot = report.files[name]
    const row = plan.sample(i)
    assert.equal(row.file,name)
    assert.deepEqual(row.trace.map(r => [r.x,r.y]), snapshot.rows[1])
    assert.deepEqual(row.groups.map(p => p.matches), snapshot.counts)
    assert.equal(row.matches,snapshot.matches)
    const key = createHash('sha256').update(read('fixtures/'+name+'.parquet')).digest('hex')
    assert.equal(FrameLab.cached(fact,key,...report.thresholds),snapshot.matches)
    assert.equal(FrameLab.cached(fact,key,3840,2161),'READ')
    assert.equal(FrameLab.cached(fact,key,3840,2160,'points'),'READ')
  }
  for (const key of [report.trailer_sha256, 'unknown', '__proto__', null]) {
    assert.equal(FrameLab.cached(fact,key,3840,2160),'READ')
  }
  assert.deepEqual(plan.histogram,[...report.counts_by_alignment,0,0,0])
  assert.deepEqual(plan.reads,[1])
  assert.equal(plan.bytes,150)
  assert.equal(plan.lower,4)
  assert.equal(plan.upper,10)
  for (const [i,g] of report.plan.groups.entries()) {
    assert.deepEqual(plan.plans[i], {lower:g.lower, upper:g.upper, action:g.action})
  }
})

test('all orders at each distinct threshold transition agree with full row scans', () => {
  const rows = report.files.paired.rows
  const cutoffs = k => [...new Set([0, ...rows.flat().map(row => row[k])
    .filter(x => x !== null).flatMap(x => [x, x+1])])]
  for (const w of cutoffs(0)) for (const h of cutoffs(1)) {
    const plan = describe(w,h)
    const observed = Array(7).fill(0)
    for (const [index, order] of choices.entries()) {
      const {matches,groups,file} = plan.sample(index)
      if (index && index < last) assert.equal(file,null)
      let total = 0
      for (const [group,entries] of rows.entries()) {
        let n = 0
        for (const [i,[x]] of entries.entries()) {
          const y = entries[group === 1 ? order[i] : i][1]
          if (x !== null && y !== null && x >= w && y >= h) n++
        }
        total += n
        const g = groups[group]
        if (group === 1) observed[n]++
        assert.equal(n,g.matches)
        assert(g.lower <= n && n <= g.upper)
        if (g.action !== 'read') assert.equal(g.upper,g.lower)
      }
      assert.equal(total,matches)
      assert(plan.lower <= total && total <= plan.upper)
    }
    assert.deepEqual(observed, plan.histogram)
  }
})

test('absent null counts, all-null columns and invalid input', () => {
  assert.deepEqual(FrameLab.bound(6,{low:9,high:10,nulls:null},9),[0,6])
  assert.deepEqual(FrameLab.bound(6,{low:9,high:10,nulls:0},9),[6,6])
  assert.deepEqual(FrameLab.bound(6,{low:null,high:null,nulls:6},0),[0,0])
  assert.deepEqual(FrameLab.bound(6,{},0),[0,6])
  assert.throws(() => describe(1.5,0))
  assert.throws(() => describe(0,-1))
  assert.throws(() => describe(0,2**31))
  assert.throws(() => describe(0,0).sample(720))
})
