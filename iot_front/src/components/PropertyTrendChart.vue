<script setup>
import { computed, ref } from 'vue'

const props = defineProps({
  chart: { type: Object, required: true },
  compact: { type: Boolean, default: false }
})

const hoveredIndex = ref(-1)

const chartView = computed(() => {
  const c = props.chart
  if (!c || !Array.isArray(c.points) || c.points.length < 2) return null
  const W = 560
  const H = props.compact ? 148 : 176
  const padL = 46
  const padR = 16
  const padT = 16
  const padB = 26
  const plotW = W - padL - padR
  const plotH = H - padT - padB
  const tsList = c.points.map(p => Number(p[0]))
  const valList = c.points.map(p => Number(p[1]))
  const minT = Math.min(...tsList)
  const maxT = Math.max(...tsList)
  const spanT = Math.max(1, maxT - minT)
  const rawMin = Math.min(...valList)
  const rawMax = Math.max(...valList)
  const padV = rawMax === rawMin ? Math.max(1, Math.abs(rawMax) * 0.1) : (rawMax - rawMin) * 0.12
  const lo = rawMin - padV
  const hi = rawMax + padV
  const spanV = Math.max(1e-6, hi - lo)
  const coords = c.points.map(([t, v], idx) => {
    const nt = Number(t)
    const nv = Number(v)
    const x = padL + ((nt - minT) / spanT) * plotW
    const y = padT + (1 - (nv - lo) / spanV) * plotH
    return { idx, t: nt, v: nv, x: Number(x.toFixed(1)), y: Number(y.toFixed(1)) }
  })
  const line = coords.map(p => `${p.x},${p.y}`).join(' ')
  const area = `${padL},${padT + plotH} ${line} ${coords[coords.length - 1].x},${padT + plotH}`
  const fmtTime = ts => {
    const d = new Date(Number(ts))
    if (Number.isNaN(d.getTime())) return ''
    const mm = String(d.getMonth() + 1).padStart(2, '0')
    const dd = String(d.getDate()).padStart(2, '0')
    const hh = String(d.getHours()).padStart(2, '0')
    const mi = String(d.getMinutes()).padStart(2, '0')
    return `${mm}-${dd} ${hh}:${mi}`
  }
  const fmtVal = n => (Number.isInteger(n) ? String(n) : Number(n.toFixed(2)).toString())
  const baseTitle = [c.deviceId, c.property].filter(Boolean).join(' · ')
  return {
    W,
    H,
    padL,
    padR,
    padT,
    padB,
    plotH,
    coords,
    line,
    area,
    title: baseTitle ? `${baseTitle} 趋势曲线` : '属性历史趋势曲线',
    count: c.count || c.points.length,
    firstLabel: fmtVal(c.first ?? valList[0]),
    minLabel: fmtVal(c.min ?? rawMin),
    maxLabel: fmtVal(c.max ?? rawMax),
    latestLabel: fmtVal(c.latest ?? valList[valList.length - 1]),
    yTop: fmtVal(hi),
    yMid: fmtVal((hi + lo) / 2),
    yBot: fmtVal(lo),
    xStart: fmtTime(minT),
    xMid: fmtTime(minT + spanT / 2),
    xEnd: fmtTime(maxT),
    fmtTime,
    fmtVal
  }
})

const hoveredPoint = computed(() => {
  const cv = chartView.value
  if (!cv || hoveredIndex.value < 0 || hoveredIndex.value >= cv.coords.length) return null
  return cv.coords[hoveredIndex.value]
})

function onChartMove(event) {
  const cv = chartView.value
  if (!cv) return
  const rect = event.currentTarget.getBoundingClientRect()
  if (!rect.width) return
  const svgX = ((event.clientX - rect.left) / rect.width) * cv.W
  let best = 0
  let bestDist = Infinity
  for (let i = 0; i < cv.coords.length; i++) {
    const dist = Math.abs(cv.coords[i].x - svgX)
    if (dist < bestDist) {
      bestDist = dist
      best = i
    }
  }
  hoveredIndex.value = best
}
</script>

<template>
  <div v-if="chartView" class="trend-chart" :class="{ 'is-compact': compact }" aria-label="属性历史趋势曲线">
    <div class="trend-chart__head">
      <strong>{{ chartView.title }}</strong>
      <span class="trend-chart__stats">
        <span>{{ chartView.count }} 点</span>
        <span>起值 {{ chartView.firstLabel }}</span>
        <span>最低 {{ chartView.minLabel }}</span>
        <span>最高 {{ chartView.maxLabel }}</span>
        <span>最新 {{ chartView.latestLabel }}</span>
      </span>
    </div>
    <div class="trend-chart__canvas">
      <svg
        :viewBox="`0 0 ${chartView.W} ${chartView.H}`"
        preserveAspectRatio="none"
        @mousemove="onChartMove"
        @mouseleave="hoveredIndex = -1"
      >
        <line :x1="chartView.padL" :y1="chartView.padT" :x2="chartView.W - chartView.padR" :y2="chartView.padT" class="chart-grid" />
        <line
          :x1="chartView.padL"
          :y1="chartView.padT + chartView.plotH / 2"
          :x2="chartView.W - chartView.padR"
          :y2="chartView.padT + chartView.plotH / 2"
          class="chart-grid"
        />
        <line
          :x1="chartView.padL"
          :y1="chartView.padT + chartView.plotH"
          :x2="chartView.W - chartView.padR"
          :y2="chartView.padT + chartView.plotH"
          class="chart-grid"
        />
        <polygon :points="chartView.area" class="chart-area" />
        <polyline :points="chartView.line" class="chart-line" />
        <template v-if="hoveredPoint">
          <line
            :x1="hoveredPoint.x"
            :y1="chartView.padT"
            :x2="hoveredPoint.x"
            :y2="chartView.padT + chartView.plotH"
            class="chart-cursor"
          />
          <circle :cx="hoveredPoint.x" :cy="hoveredPoint.y" r="3.5" class="chart-dot" />
        </template>
        <text :x="chartView.padL - 5" :y="chartView.padT + 4" text-anchor="end" class="chart-axis">{{ chartView.yTop }}</text>
        <text :x="chartView.padL - 5" :y="chartView.padT + chartView.plotH / 2 + 4" text-anchor="end" class="chart-axis">
          {{ chartView.yMid }}
        </text>
        <text :x="chartView.padL - 5" :y="chartView.padT + chartView.plotH + 3" text-anchor="end" class="chart-axis">
          {{ chartView.yBot }}
        </text>
        <text :x="chartView.padL" :y="chartView.H - 6" text-anchor="start" class="chart-axis">{{ chartView.xStart }}</text>
        <text :x="(chartView.padL + chartView.W - chartView.padR) / 2" :y="chartView.H - 6" text-anchor="middle" class="chart-axis">
          {{ chartView.xMid }}
        </text>
        <text :x="chartView.W - chartView.padR" :y="chartView.H - 6" text-anchor="end" class="chart-axis">{{ chartView.xEnd }}</text>
      </svg>
      <div v-if="hoveredPoint" class="trend-chart__tip">
        {{ chartView.fmtTime(hoveredPoint.t) }} · <strong>{{ chartView.fmtVal(hoveredPoint.v) }}</strong>
      </div>
    </div>
  </div>
</template>

<style scoped>
.trend-chart {
  min-width: 0;
  white-space: normal;
  margin: 12px 0 4px;
  padding: 12px 14px;
  background: var(--surface-inset);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  display: grid;
  grid-template-columns: minmax(0, 1fr);
  gap: 8px;
}
.trend-chart.is-compact {
  margin: 10px 0 2px;
  padding: 10px 11px;
}
.trend-chart__head {
  min-width: 0;
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 6px 10px;
  font-size: 12px;
}
.trend-chart__head strong {
  color: var(--text-strong);
  font-size: 13px;
  overflow-wrap: anywhere;
}
.trend-chart.is-compact .trend-chart__head strong {
  font-size: 12px;
}
.trend-chart__stats {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  color: var(--text-muted);
  font-variant-numeric: tabular-nums;
}
.trend-chart__canvas {
  position: relative;
  min-width: 0;
  width: 100%;
}
.trend-chart__canvas svg {
  display: block;
  width: 100%;
  height: 176px;
}
.trend-chart.is-compact .trend-chart__canvas svg {
  height: 148px;
}
.chart-grid {
  stroke: var(--border);
  stroke-width: 1;
  stroke-dasharray: 2 3;
}
.chart-area {
  fill: color-mix(in srgb, var(--primary) 14%, transparent);
}
.chart-line {
  fill: none;
  stroke: var(--primary);
  stroke-width: 2;
  stroke-linejoin: round;
  stroke-linecap: round;
}
.chart-cursor {
  stroke: var(--primary);
  stroke-width: 1;
  stroke-dasharray: 3 2;
  opacity: 0.7;
}
.chart-dot {
  fill: var(--primary);
  stroke: var(--surface);
  stroke-width: 1.5;
}
.chart-axis {
  fill: var(--text-muted);
  font-size: 10px;
  font-variant-numeric: tabular-nums;
}
.trend-chart__tip {
  position: absolute;
  top: 4px;
  right: 6px;
  padding: 2px 8px;
  background: var(--surface-elevated);
  border: 1px solid var(--border-strong);
  border-radius: var(--radius-sm);
  color: var(--text);
  font-size: 11px;
  font-variant-numeric: tabular-nums;
  pointer-events: none;
}
</style>
