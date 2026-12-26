// Keep the interactive demo usable from file://, without a local server or fetch.
import { readFileSync, writeFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { join } from 'node:path'
import { strict as assert } from 'node:assert'
const root = fileURLToPath(new URL('.',import.meta.url))
const read = name => readFileSync(join(root,name), 'utf8')
const report = JSON.parse(read('fixtures/report.json'))
const fact = JSON.parse(read('cards/snapshot.md').split('```json\n')[1].split('\n```')[0])
const tag = '<script id="data" type="application/json">'
const html = read('index.html')
const i = html.indexOf(tag)
const j = html.indexOf('</script>', i)
assert(i !== -1 && j > i && html.lastIndexOf(tag) === i)
const data = JSON.stringify({report, fact}).replaceAll('<','\\u003c')
const updated = html.slice(0, i + tag.length) + data + html.slice(j)
if (process.argv.includes('--check')) assert.equal(updated, html, 'Run npm run preview to sync index.html')
else writeFileSync(join(root, 'index.html'), updated)

// GitHub can show the alignment directly, even without running JavaScript.
function alignment({ files, thresholds }) {
  const [w, h] = thresholds
  const { paired, reversed } = files
  const widths = paired.rows[1].map(([x]) => x)
  assert.deepEqual(widths, reversed.rows[1].map(([x]) => x))
  const fixed = paired.matches - paired.counts[1]
  assert.equal(fixed, reversed.matches - reversed.counts[1])
  assert.ok([...widths, w, h, fixed].every(Number.isSafeInteger))
  const ink = '#132e42', sea = '#006f62', muted = '#496172'
  const text = (x,y,s,size=18,color=ink,weight=500,align='middle') =>
    `<text x="${x}" y="${y}" font-size="${size}" font-weight="${weight}" fill="${color}" text-anchor="${align}">${s}</text>`
  const rect = (x,y,width,height,color) =>
    `<rect x="${x}" y="${y}" width="${width}" height="${height}" rx="6" fill="${color}"/>`
  const a = [
    '<svg xmlns="http://www.w3.org/2000/svg" width="760" height="230.4" viewBox="0 0 950 288" role="img" aria-labelledby="title">',
    '<title id="title">Widths stay in the same order. Reverse the heights and all three matches in row group 1 disappear.</title>',
    rect(0,0,950,288,'#f7f6f0'),
    '<g font-family="Helvetica,Arial,sans-serif">',
    text(26,37,'Row group 1',24,ink,700,'start'),
    text(923,36,`Width ≥ ${w} px   and   height ≥ ${h} px`,18,muted,500,'end'),
    text(26,82,'WIDTH',14,muted,700,'start'),
    text(785,82,'BOTH',14,muted,700),
    text(882,82,'ALL ROWS',14,muted,700)
  ]
  widths.forEach((x,i) => {
    const cx = 195+i*98
    a.push(text(cx,82,x,20,x >= w ? ink : muted,x >= w ? 700 : 400))
    if (x >= w) a.push(rect(cx-26,90,52,3,ink))
  })
  for (const [r, file, name] of [[0,paired,'Paired'],[1,reversed,'Reversed']]) {
    const y=104+r*59
    a.push(text(26,y+31,name,19,ink,700,'start'))
    let count = 0
    file.rows[1].forEach(([x,v],i) => {
      assert.ok(Number.isSafeInteger(v))
      const pass = x >= w && v >= h
      const cx = 195+i*98
      count += Number(pass)
      a.push(rect(cx-45,y,90,48,pass ? sea : v >= h ? '#d1e9df' : '#e6e9e7'))
      a.push(text(cx,y+31,v,20,pass ? 'white' : ink,v >= h ? 700 : 400))
    })
    assert.equal(count,file.counts[1])
    a.push(text(785,y+32,'+'+count,22,sea,700), text(882,y+33,fixed+count,28,ink,700))
  }
  a.push('<path d="M26 230 H924" stroke="#bdccc9"/>',
    rect(26,248,16,16,'#d1e9df'), text(51,262,'Height passes',16,muted,500,'start'),
    rect(186,248,16,16,sea), text(211,262,'Both pass',16,ink,500,'start'),
    text(923,262,`The other groups always contribute ${fixed} matches.`,17,ink,500,'end'),'</g></svg>')
  return a.join('\n') + '\n'
}
const diagram = alignment(report)
if (process.argv.includes('--check')) assert.equal(read('alignment.svg'), diagram, 'Run npm run preview to sync alignment.svg')
else writeFileSync(join(root, 'alignment.svg'), diagram)
