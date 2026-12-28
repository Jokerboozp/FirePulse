<script setup>
import { toolName } from '../presentation'
import { computed, ref } from 'vue'

const props = defineProps({
  tool: { type: Object, required: true }
})

const expanded = ref(false)
const hoveredIndex = ref(-1)
const statusMeta = computed(
  () =>
    ({
      running: { label: '执行中', type: 'warning' },
      succeeded: { label: '已完成', type: 'success' },
      failed: { label: '失败', type: 'danger' },
      canceled: { label: '已停止', type: 'info' }
    })[props.tool.status] || { label: '等待中', type: 'info' }
)
const hasDetails = computed(() => Boolean(props.tool.inputSummary || props.tool.outputSummary || props.tool.error))

const chartView = computed(() => {
  const c = props.tool.chart
  if (!c || !Array.isArray(c.points) || c.points.length < 2) return null
  const W = 520
  const H = 148
  const padL = 44
  const padR = 14
  const padT = 14
  const padB = 26
  const plotW = W - padL - padR
  const plotH = H - padT - padB
  const tsList = c.points.map(p => p[0])
  const valList = c.points.map(p => p[1])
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
    const x = padL + ((t - minT) / spanT) * plotW
    const y = padT + (1 - (v - lo) / spanV) * plotH
    return { idx, t, v, x: Number(x.toFixed(1)), y: Number(y.toFixed(1)) }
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
    title: [c.deviceId, c.property].filter(Boolean).join(' · ') || '属性趋势曲线',
    count: c.count || c.points.length,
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

function safeSummary(value) {
  if (value == null) return ''
  const text = typeof value === 'string' ? value : JSON.stringify(value, null, 2)
  return text.length > 1600 ? `${text.slice(0, 1600)}\n…` : text
}
</script>

<template>
  <article class="tool-card" :class="`is-${tool.status || 'pending'}`">
    <header>
      <span class="tool-icon">{{ tool.expert ? '专家' : '工具' }}</span>
      <div class="tool-title">
        <small>{{ tool.expert ? '协作分析' : '工具调用' }}</small>
        <strong>{{ toolName(tool.name) }}</strong>
      </div>
      <ui-tag :type="statusMeta.type" size="small" effect="light">{{ statusMeta.label }}</ui-tag>
    </header>
    <div class="tool-meta">
      <span v-if="tool.durationMs != null">{{ tool.durationMs }} 毫秒</span>
      <ui-button v-if="hasDetails" plain size="small" @click="expanded = !expanded">{{ expanded ? '收起详情' : '查看详情' }}</ui-button>
    </div>
    <div v-if="chartView" class="tool-chart" aria-label="属性历史趋势曲线">
      <div class="tool-chart__head">
        <strong>{{ chartView.title }}</strong>
        <span class="tool-chart__stats">
          <span>{{ chartView.count }} 点</span>
          <span>最低 {{ chartView.minLabel }}</span>
          <span>最高 {{ chartView.maxLabel }}</span>
          <span>最新 {{ chartView.latestLabel }}</span>
        </span>
      </div>
      <div class="tool-chart__canvas">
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
        <div v-if="hoveredPoint" class="tool-chart__tip">
          {{ chartView.fmtTime(hoveredPoint.t) }} · <strong>{{ chartView.fmtVal(hoveredPoint.v) }}</strong>
        </div>
      </div>
    </div>
    <ol v-if="tool.sources?.length" class="tool-sources" aria-label="引用来源">
      <li v-for="(source, index) in tool.sources" :key="index">
        <span>{{ source.filename }}</span
        ><small
          >{{ source.chunkIndex != null ? `第 ${source.chunkIndex + 1} 段` : ''
          }}{{ source.score != null ? ` · 相关度 ${source.score}` : '' }}</small
        >
      </li>
    </ol>
    <div v-if="expanded" class="tool-details">
      <section v-if="tool.inputSummary">
        <strong>输入摘要</strong>
        <pre>{{ safeSummary(tool.inputSummary) }}</pre>
      </section>
      <section v-if="tool.outputSummary">
        <strong>输出摘要</strong>
        <pre>{{ safeSummary(tool.outputSummary) }}</pre>
      </section>
      <ui-alert v-if="tool.error" :title="safeSummary(tool.error)" type="error" :closable="false" />
    </div>
  </article>
</template>

<style scoped>
.tool-sources {
  min-width: 0;
  display: grid;
  grid-template-columns: minmax(0, 1fr);
  gap: 2px;
  margin: 8px 0 0;
  padding-left: 20px;
  color: var(--text-secondary);
  font-size: var(--font-size-sm);
}
.tool-sources li {
  min-width: 0;
  overflow-wrap: anywhere;
  word-break: break-word;
}
.tool-sources small {
  margin-left: var(--space-2);
  color: var(--text-muted);
}
.tool-card {
  min-width: 0;
  max-width: 100%;
  box-sizing: border-box;
  white-space: normal;
  margin-top: 10px;
  padding: 10px 11px;
  background: var(--surface);
  border: 1px solid var(--border);
  border-left: 3px solid var(--border-strong);
  border-radius: 4px;
}
.tool-card.is-running {
  border-left-color: var(--warning);
}
.tool-card.is-succeeded {
  border-left-color: var(--success);
}
.tool-card.is-failed {
  border-left-color: var(--danger);
}
.tool-card header {
  display: flex;
  align-items: center;
  gap: 9px;
}
.tool-icon {
  width: 25px;
  height: 25px;
  flex: 0 0 25px;
  display: grid;
  place-items: center;
  color: var(--primary-text);
  background: var(--surface-muted);
  border-radius: 4px;
  font-size: 12px;
  font-weight: 800;
}
.tool-title {
  min-width: 0;
  flex: 1;
  display: grid;
  gap: 1px;
}
.tool-title small {
  color: var(--text-muted);
  font-size: 12px;
  letter-spacing: 0.08em;
}
.tool-title strong {
  overflow: hidden;
  font-size: 13px;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.tool-meta {
  min-height: 20px;
  margin-top: 7px;
  padding-left: 34px;
  display: flex;
  align-items: center;
  gap: 10px;
  color: var(--text-muted);
  font-size: 12px;
}
.tool-meta .ui-button {
  margin-left: auto;
  padding: 0;
  font-size: 12px;
}
.tool-details {
  min-width: 0;
  margin: 7px 0 0 34px;
  display: grid;
  grid-template-columns: minmax(0, 1fr);
  gap: 8px;
}
.tool-details section {
  min-width: 0;
  display: grid;
  grid-template-columns: minmax(0, 1fr);
  gap: 4px;
}
.tool-details strong {
  color: var(--text);
  font-size: 12px;
}
.tool-details pre {
  min-width: 0;
  max-height: 180px;
  margin: 0;
  padding: 8px;
  overflow: auto;
  color: var(--text);
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 3px;
  font:
    12px/1.6 ui-monospace,
    SFMono-Regular,
    Menlo,
    monospace;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  word-break: break-word;
}
.tool-meta .ui-button {
  min-height: 24px;
  height: 24px;
  padding: 0 8px;
}
.tool-chart {
  min-width: 0;
  margin: 10px 0 2px;
  padding: 10px 11px;
  background: var(--surface-inset);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  display: grid;
  grid-template-columns: minmax(0, 1fr);
  gap: 8px;
}
.tool-chart__head {
  min-width: 0;
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 6px 10px;
  font-size: 12px;
}
.tool-chart__head strong {
  color: var(--text-strong);
  overflow-wrap: anywhere;
}
.tool-chart__stats {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  color: var(--text-muted);
  font-variant-numeric: tabular-nums;
}
.tool-chart__canvas {
  position: relative;
  min-width: 0;
  width: 100%;
}
.tool-chart__canvas svg {
  display: block;
  width: 100%;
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
.tool-chart__tip {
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
