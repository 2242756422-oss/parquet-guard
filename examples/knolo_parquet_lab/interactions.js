(() => {
  const el = id => document.getElementById(id)
  const { report, fact } = JSON.parse(el('data').textContent)
  const { describe, choices, heights, widths, last } = FrameLab.lab(report)
  const bounds = ({ lower, upper }) => lower === upper ? String(lower) : lower + '–' + upper
  const put = (id, text) => { el(id).textContent = text }
  let idx = 0, plan, w, h, digest, sequence = 0
  const pageBytes = report.plan.groups.reduce((n,g) => n + g.chunk_bytes, 0)

  function diagram(trace) {
    const svg = el('links')
    svg.replaceChildren()
    function shape(tag, attrs, label) {
      const node = document.createElementNS('http://www.w3.org/2000/svg', tag)
      for (const [k,v] of Object.entries(attrs)) node.setAttribute(k,String(v))
      if (label != null) node.textContent = label
      svg.appendChild(node)
    }
    const label = (x,y,text,anchor='start',cls='') =>
      shape('text',{x,y,'text-anchor':anchor,class:cls},text)
    shape('title',{id:'diagram-title'}, 'Pairing of six widths and heights, in pixels')
    shape('desc',{id:'diagram-desc'},trace.map(r => r.x + ' by ' + r.y +
      (r.ok ? ' passes' : ' fails')).join('. '))
    label(5,18,'WIDTH / PX','start','hint')
    label(460,18,'HEIGHT / PX','end','hint')
    const y = i => 47 + 42 * i
    for (const {i,j,ok} of [...trace].sort((a,b) => Number(a.ok)-Number(b.ok))) {
      const path = 'M 133 ' + y(i) + ' C 216 ' + y(i) + ' 250 ' + y(j) + ' 332 ' + y(j)
      for (const [stroke,size] of [['white',ok?9:6],[ok?'#007563':'#acbdc6',ok?4:2]]) {
        shape('path',{d:path,stroke,'stroke-width':size,fill:'none'})
      }
    }
    function edge(x,pos,n,yes,ok,right) {
      const len = 62 * n / (right ? 2880 : 5120)
      const color = ok ? '#007563' : '#879ca8'
      const offset = right ? 1 : -1
      shape('rect',{x:right ? x+9 : x-9-len,y:pos-5,width:len,height:10,rx:2,
        fill:yes ? '#88d0be' : '#dbe4e9'})
      shape('circle',{cx:x,cy:pos,r:ok?5:3.5,fill:color})
      label(x + offset*79,pos+5,n,right?'start':'end',ok?'ok':'')
    }
    for (const {i,j,x,y:height,ok} of trace) {
      edge(133,y(i),x,x>=w,ok,false)
      edge(332,y(j),height,height>=h,ok,true)
    }
  }

  function histogram(current) {
    const bars = el('bars')
    bars.replaceChildren()
    const max = Math.max(...plan.histogram)
    const totals = []
    for (const [count, n] of plan.histogram.entries()) {
      if (!n) continue
      const total = count + plan.fixed
      totals.push(total)
      const row = document.createElement('div')
      row.className = 'bar' + (current === total ? ' current' : '')
      if (current === total) row.setAttribute('aria-current','true')
      const name = document.createElement('span')
      name.textContent = total + (total === 1 ? ' row' : ' rows')
      const rail = document.createElement('div')
      rail.className = 'rail'
      const fill = document.createElement('div')
      fill.className = 'fill'
      fill.style.width = (100*n/max) + '%'
      rail.append(fill)
      row.append(name,rail, String(n))
      bars.append(row)
    }
    put('range', totals.length === 1
      ? 'Every alignment gives the same total at these thresholds.'
      : 'Keeping each column’s values fixed, the total ranges from ' + totals[0] +
        ' to ' + totals[totals.length-1] + '.')
  }

  function checkDigest() {
    if (!digest) return
    const result = FrameLab.cached(fact,digest,w,h)
    put('check', (result === 'READ' ? 'READ · No matching record' :
      'HIT · ' + result + ' matching rows') + ' · SHA-256 ' + digest)
  }
  el('browse').addEventListener('change', async e => {
    const file = e.target.files[0]
    const current = ++sequence
    digest = undefined
    if (!file) return put('check','Waiting for a file · 4 MiB limit')
    if (file.size > 4*1024*1024) return put('check','File too large · Try a fixture under 4 MiB')
    if (!globalThis.crypto?.subtle) return put('check','Web Crypto unavailable. Run npm test locally.')
    put('check','Checking file…')
    try {
      const bytes = await file.arrayBuffer()
      const hash = await crypto.subtle.digest('SHA-256',bytes)
      if (current !== sequence) return
      digest = Array.from(new Uint8Array(hash),b => b.toString(16).padStart(2,'0')).join('')
      checkDigest()
    } catch {
      if (current === sequence) put('check','Cannot read this file. Choose it again.')
    }
  })

  function show(number) {
    idx = (number + choices.length) % choices.length
    const row = plan.sample(idx)
    el('slide').value = idx
    el('slide').setAttribute('aria-valuetext', 'Order ' + (idx+1) + ' of ' + choices.length)
    for (const file of ['paired','reversed']) {
      el(file).setAttribute('aria-pressed', String(row.file === file))
    }
    put('file', row.file ? row.file + '.parquet' : 'Simulated')
    put('idx', String(idx+1).padStart(3,'0') + ' / ' + choices.length)
    put('local', row.groups[1].matches + ' of ' + widths.length + ' match')
    put('bounds', bounds(plan))
    put('actual', row.matches)
    el('rows').replaceChildren()
    row.groups.forEach((group,i) => {
      const tr = el('rows').insertRow()
      const action = group.action
      for (const value of [i,bounds(group),action.toUpperCase(),group.matches]) {
        tr.insertCell().textContent = value
      }
      tr.cells[2].className = action
    })
    put('reads', 'READ selects ' + plan.reads.length + ' of 4 groups, covering ' +
      plan.bytes + ' of ' + pageBytes + ' column chunk bytes. Physical I/O can differ.')
    const key = row.file ? report.files[row.file].sha256 : null
    const answer = FrameLab.cached(fact,key,w,h)
    put('cache', answer === 'READ' ? 'Snapshot cache · READ' : 'Snapshot cache · HIT · ' + answer)
    diagram(row.trace)
    histogram(row.matches)
    checkDigest()
  }

  function refresh() {
    const valid = el('w').validity.valid && el('h').validity.valid
    el('error').hidden = valid
    el('results').hidden = !valid
    for (const id of ['paired','reversed','shuffle']) el(id).disabled = !valid
    if (!valid) return
    w = el('w').valueAsNumber
    h = el('h').valueAsNumber
    plan = describe(w,h)
    show(idx)
  }
  el('paired').onclick = () => show(0)
  el('reversed').onclick = () => show(last)
  el('shuffle').onclick = () => show(idx+1+Math.floor(Math.random()*last))
  el('slide').oninput = e => show(e.target.valueAsNumber)
  el('next').onclick = () => show(idx+1)
  el('prior').onclick = () => show(idx-1)
  el('reset').onclick = () => {
    el('w').value = report.thresholds[0]
    el('h').value = report.thresholds[1]
    idx = 0
    refresh()
  }
  el('w').oninput = el('h').oninput = refresh
  refresh()
})()
