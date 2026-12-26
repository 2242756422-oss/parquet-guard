// Shared by the local HTML page and the Node regression suite.
globalThis.FrameLab = (() => {
  function orders(values) {
    if (!values.length) return [[]]
    return values.flatMap((v, i) =>
      orders(values.filter((_, j) => j !== i)).map(rest => [v, ...rest]))
  }

  function bound(n, { low, high, nulls }, min) {
    const possible = n - (nulls ?? 0)
    if (!possible || (high != null && high < min)) return [0, 0]
    if (low != null && low >= min && nulls != null) return [possible, possible]
    return [0, possible]
  }

  function plan(group, w, h) {
    const {rows, left, right} = group
    const a = bound(rows, left, w)
    const b = bound(rows, right, h)
    const lower = Math.max(0, a[0] + b[0] - rows)
    const upper = Math.min(a[1], b[1])
    return { lower, upper, action: upper === 0 ? 'skip' : lower === upper ? 'count' : 'read' }
  }

  function cached(fact, digest, w, h, unit = 'pixels') {
    if (fact.sql !== 'width_px >= ' + w + ' AND height_px >= ' + h ||
        fact.unit !== unit || !Object.hasOwn(fact.counts, digest)) return 'READ'
    return fact.counts[digest]
  }

  function lab(report) {
    const pairs = report.files.paired.rows
    const heights = pairs[1].map(row => row[1])
    const widths = pairs[1].map(row => row[0])
    const choices = orders(heights.map((_,i) => i))
    const last = choices.length - 1
    function describe(w, h) {
      if (![w,h].every(x => Number.isInteger(x) && x >= 0 && x <= 2147483647))
        throw new Error('Expected two nonnegative INT32 thresholds')
      const isMatch = (x,y) => x != null && y != null && x >= w && y >= h
      const plans = report.plan.groups.map(group => plan(group, w, h))
      const constant = pairs.map((group,i) =>
        i === 1 ? 0 : group.filter(([x,y]) => isMatch(x,y)).length)
      const fixed = constant.reduce((a,b) => a+b)
      const lower = plans.reduce((n,p) => n+p.lower, 0)
      const upper = plans.reduce((n,p) => n+p.upper, 0)
      const counts = choices.map(order => order.reduce((n,j,i) =>
        n + Number(isMatch(widths[i], heights[j])), 0))
      const histogram = Array(widths.length + 1).fill(0)
      for (const n of counts) histogram[n]++
      const reads = plans.flatMap((p, i) => p.action === 'read' ? [i] : [])
      const bytes = reads.reduce((n,i) => n + report.plan.groups[i].chunk_bytes, 0)
      function sample(idx) {
        if (!Number.isInteger(idx) || idx < 0 || idx > last) throw new RangeError('Unknown order')
        const trace = choices[idx].map((j,i) => ({
          i, j, x: widths[i], y: heights[j], ok: isMatch(widths[i], heights[j])
        }))
        const matches = fixed + counts[idx]
        const groups = plans.map((p,i) => ({...p, matches: i === 1 ? counts[idx] : constant[i]}))
        const file = idx === 0 ? 'paired' : idx === last ? 'reversed' : null
        return {trace, matches, groups, file}
      }
      return { plans, lower, upper, reads, bytes, histogram, sample, fixed }
    }
    return { heights, widths, choices, last, describe }
  }
  return { lab, cached, bound, plan }
})()

