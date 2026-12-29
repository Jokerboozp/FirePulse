<script setup>
import { computed, reactive, ref } from 'vue'
import { ChevronRight } from '@lucide/vue'
import { formatTime } from '../api'
import { formatEvidenceItem } from '../alarmAnalysisFormat'
import { alarmLevel, isCritical, rootCauseCategories, tagType } from '../labels'
import PropertyTrendChart from './PropertyTrendChart.vue'

const props = defineProps({
  analysis: { type: Object, required: true },
  visionThumbs: { type: Array, default: () => [] },
  visionCount: { type: Number, default: 0 }
})

const highlightedKey = ref('')
const expandedLists = reactive({})
const evidenceGroupEl = ref(null)
let highlightTimer = 0

const evidenceView = computed(() => (props.analysis?.evidence || []).map(formatEvidenceItem))

const evidenceTitleByKey = computed(() => new Map((props.analysis?.evidence || []).map(ev => [ev.key, ev.title || ev.key])))

const confidencePercent = computed(() => {
  if (props.analysis?.confidence == null) return null
  const val = Number(props.analysis.confidence)
  if (!Number.isFinite(val)) return null
  return Math.round(val <= 1 ? val * 100 : val)
})

const falseAlarmTitle = computed(() => {
  if (props.analysis?.suspectedFalseAlarm == null) return '误报证据不足'
  return props.analysis.suspectedFalseAlarm ? '疑似误报，仍须现场核实' : '未判为误报'
})

const falseAlarmTone = computed(() => {
  if (props.analysis?.suspectedFalseAlarm === true) return 'warning'
  if (props.analysis?.suspectedFalseAlarm === false) return 'info'
  return 'neutral'
})

const providerSummary = computed(() => {
  const list = props.analysis?.providers || []
  if (!list.length) return ''
  const ok = list.filter(p => !p.error && p.status === 'ok').length
  return `${ok}/${list.length} 采集器命中`
})

function causePercent(cause) {
  const n = Number(cause?.confidence)
  if (!Number.isFinite(n)) return 0
  return Math.max(0, Math.min(100, Math.round(n <= 1 ? n * 100 : n)))
}

function causeCategoryLabel(category) {
  if (!category) return ''
  return rootCauseCategories[String(category).trim().toUpperCase()] || ''
}

function showEvidence(key) {
  if (evidenceGroupEl.value) evidenceGroupEl.value.open = true
  const el = document.getElementById('analysis-evidence-' + key)
  if (!el) return
  el.open = true
  el.scrollIntoView({ behavior: 'smooth', block: 'nearest' })
  highlightedKey.value = key
  if (highlightTimer) window.clearTimeout(highlightTimer)
  highlightTimer = window.setTimeout(() => {
    if (highlightedKey.value === key) highlightedKey.value = ''
  }, 1800)
}

function listKey(evKey, sectionKey) {
  return `${evKey}:${sectionKey}`
}

function visibleCards(evKey, section) {
  const k = listKey(evKey, section.key)
  return expandedLists[k] ? section.items : section.items.slice(0, 5)
}

function analysisKnowledgeText(item) {
  if (item?.knowledgeScope === 'alarm-handler') {
    const count = item.knowledgeDocuments?.length || 0
    return count ? `告警研判知识库（引用 ${count} 篇）` : '告警研判知识库（未命中）'
  }
  if (item?.knowledgeScope === 'legacy-tenant-knowledge') return '早期结果（全租户知识库）'
  return '未引用知识库'
}
</script>

<template>
  <div class="analysis-panel">
    <div v-if="visionCount > 0" class="vision-review-banner">
      <div class="vision-review-banner__head">
        <ui-tag size="small" type="primary" round>已结合现场抓拍图复核（{{ visionCount }} 张）</ui-tag>
        <small class="subline">云端多模态辅助核实结果仅供参考，最终以人工现场确认为准</small>
      </div>
      <div v-if="visionThumbs.length" class="vision-thumbs">
        <figure v-for="thumb in visionThumbs" :key="thumb.id" class="vision-thumb">
          <img :src="thumb.url" :alt="thumb.name" />
          <figcaption>{{ thumb.name }}</figcaption>
        </figure>
      </div>
    </div>

    <!-- 研判结论（统一收口：结论标签 + 摘要 + 待核实 + 折叠判据明细） -->
    <section class="conclusion-card" :class="`conclusion-card--${falseAlarmTone}`">
      <div class="conclusion-card__head">
        <div class="conclusion-card__badges">
          <ui-tag :type="tagType(analysis.riskLevel)" :class="{ 'tag-critical': isCritical(analysis.riskLevel) }" size="small" round>
            风险：{{ alarmLevel(analysis.riskLevel) }}
          </ui-tag>
          <ui-tag
            v-if="analysis.suspectedFalseAlarm != null"
            :type="analysis.suspectedFalseAlarm ? 'warning' : 'info'"
            size="small"
            round
          >
            {{ falseAlarmTitle }}
          </ui-tag>
        </div>
        <span v-if="confidencePercent != null" class="conclusion-card__confidence">
          置信度 <strong>{{ confidencePercent }}%</strong>
        </span>
      </div>

      <p class="conclusion-card__summary">{{ analysis.summary || '智能未返回摘要' }}</p>

      <div v-if="analysis.uncertainty" class="uncertainty-box">
        <span class="uncertainty-box__tag">待核实</span>
        <span>{{ analysis.uncertainty }}</span>
      </div>

      <details v-if="analysis.falseAlarmBasis || analysis.providers?.length" class="conclusion-extra">
        <summary class="conclusion-extra__summary">
          <ChevronRight class="evidence-card__chevron" :size="14" aria-hidden="true" />
          <span>查看研判依据与采集状态</span>
          <small v-if="providerSummary">{{ providerSummary }}</small>
        </summary>
        <div class="conclusion-extra__body">
          <p v-if="analysis.falseAlarmBasis" class="callout-card__text">{{ analysis.falseAlarmBasis }}</p>
          <div v-if="analysis.providers?.length" class="provider-strip">
            <span
              v-for="p in analysis.providers"
              :key="p.id"
              class="provider-pill"
              :class="p.error ? 'is-error' : p.status === 'ok' ? 'is-ok' : 'is-empty'"
            >
              <span class="provider-pill__dot" aria-hidden="true" />
              <span>{{ p.name }}</span>
              <small>{{ p.error || (p.status === 'ok' ? '已采集' : '暂无证据') }}</small>
            </span>
          </div>
        </div>
      </details>
    </section>

    <!-- 可能原因 -->
    <section v-if="analysis.causes?.length" class="analysis-section">
      <div class="analysis-section__head">
        <strong>可能原因 · 按置信度排序</strong>
        <span class="section-count">{{ analysis.causes.length }} 项</span>
      </div>
      <ol class="cause-list">
        <li v-for="(cause, index) in analysis.causes" :key="index" class="cause-card">
          <div class="cause-card__top">
            <div class="cause-card__title">
              <span class="rank-badge">{{ index + 1 }}</span>
              <ui-tag v-if="causeCategoryLabel(cause.category)" size="small" type="neutral" round>
                {{ causeCategoryLabel(cause.category) }}
              </ui-tag>
            </div>
            <div class="cause-card__confidence" :title="`置信度 ${causePercent(cause)}%`">
              <span class="confidence-track" aria-hidden="true">
                <span class="confidence-fill" :style="{ width: `${causePercent(cause)}%` }" />
              </span>
              <strong>{{ causePercent(cause) }}%</strong>
            </div>
          </div>
          <p class="cause-card__reason">{{ cause.reason }}</p>
          <div v-if="cause.evidenceKeys?.length" class="cause-card__evidence">
            <span class="cause-card__evidence-label">依据</span>
            <div class="cause-evidence-chips">
              <button
                v-for="key in cause.evidenceKeys"
                :key="key"
                type="button"
                class="evidence-chip"
                @click="showEvidence(key)"
              >
                {{ evidenceTitleByKey.get(key) || key }}
              </button>
            </div>
          </div>
        </li>
      </ol>
    </section>
    <section v-else-if="analysis.possibleReasons?.length" class="analysis-section">
      <div class="analysis-section__head">
        <strong>可能原因</strong>
        <span class="section-count">{{ analysis.possibleReasons.length }} 项</span>
      </div>
      <ol class="suggestion-list">
        <li v-for="(item, idx) in analysis.possibleReasons" :key="idx" class="suggestion-item">
          <span class="step-num">{{ idx + 1 }}</span>
          <span>{{ item }}</span>
        </li>
      </ol>
    </section>

    <!-- 建议处置 -->
    <section v-if="analysis.suggestions?.length" class="analysis-section">
      <div class="analysis-section__head">
        <strong>建议处置</strong>
        <span class="section-count">{{ analysis.suggestions.length }} 步</span>
      </div>
      <ol class="suggestion-list">
        <li v-for="(item, idx) in analysis.suggestions" :key="idx" class="suggestion-item">
          <span class="step-num">{{ idx + 1 }}</span>
          <span>{{ item }}</span>
        </li>
      </ol>
    </section>

    <!-- 归因证据（默认收起，点击原因中的“依据”标签可一键展开并定位） -->
    <details v-if="evidenceView.length" ref="evidenceGroupEl" class="evidence-group">
      <summary class="evidence-group__summary">
        <span class="evidence-card__title">
          <ChevronRight class="evidence-card__chevron" :size="15" aria-hidden="true" />
          <span>归因证据明细</span>
        </span>
        <span class="section-count">{{ evidenceView.length }} 项</span>
      </summary>
      <div class="evidence-list">
        <details
          v-for="ev in evidenceView"
          :id="'analysis-evidence-' + ev.key"
          :key="ev.key"
          class="evidence-card"
          :class="{ 'is-highlighted': highlightedKey === ev.key }"
        >
          <summary class="evidence-card__summary">
            <span class="evidence-card__title">
              <ChevronRight class="evidence-card__chevron" :size="15" aria-hidden="true" />
              <span>{{ ev.title || ev.key }}</span>
            </span>
            <span v-if="ev.badge" class="evidence-card__badge">{{ ev.badge }}</span>
          </summary>

          <div class="evidence-card__body">
            <!-- 属性历史专用展示：测点统计卡片 + 交互式趋势曲线 -->
            <div v-if="ev.structured.kind === 'propertyHistory'" class="metric-list">
              <div v-for="m in ev.structured.metrics" :key="m.key" class="metric-card">
                <div class="metric-card__head">
                  <div class="metric-card__name">
                    <strong>{{ m.title }}</strong>
                    <code v-if="m.code && m.code !== m.title">{{ m.code }}</code>
                  </div>
                  <div class="metric-card__latest">
                    <span class="metric-latest-val">{{ m.latestValue }}</span>
                    <small v-if="m.latestTime">{{ m.latestTime }}</small>
                  </div>
                </div>
                <div v-if="m.stats1h || m.stats24h" class="metric-stats-grid">
                  <div v-if="m.stats1h" class="metric-stat">
                    <span>近 1 小时（{{ m.stats1h.count }} 点）</span>
                    <strong>均值 {{ m.stats1h.mean }} · 范围 {{ m.stats1h.range }}</strong>
                  </div>
                  <div v-if="m.stats24h" class="metric-stat">
                    <span>近 24 小时（{{ m.stats24h.count }} 点）</span>
                    <strong>均值 {{ m.stats24h.mean }} · 范围 {{ m.stats24h.range }}</strong>
                  </div>
                </div>
                <PropertyTrendChart v-if="m.chart" :chart="m.chart" compact />
              </div>
            </div>

            <!-- 通用结构化对象展示 -->
            <template v-else>
              <PropertyTrendChart v-if="ev.structured.chart" :chart="ev.structured.chart" compact />

              <div v-if="ev.structured.scalars.length" class="kv-grid">
                <div
                  v-for="(item, idx) in ev.structured.scalars"
                  :key="idx"
                  class="kv-item"
                  :class="{ 'kv-item--wide': item.wide }"
                >
                  <span class="kv-item__label">{{ item.label }}</span>
                  <span class="kv-item__value">{{ item.value }}</span>
                </div>
              </div>

              <div v-for="(hint, idx) in ev.structured.hints" :key="'h-' + idx" class="evidence-hint">
                {{ hint }}
              </div>

              <div v-for="table in ev.structured.tables" :key="table.key" class="evidence-subblock">
                <div class="evidence-subblock__title">
                  <span>{{ table.title }}</span>
                  <small>{{ table.rows.length }} 项</small>
                </div>
                <div class="evidence-table-wrap">
                  <table class="evidence-table">
                    <thead>
                      <tr>
                        <th v-for="col in table.columns" :key="col.key">{{ col.label }}</th>
                      </tr>
                    </thead>
                    <tbody>
                      <tr v-for="(row, rIdx) in table.rows" :key="rIdx">
                        <td v-for="col in table.columns" :key="col.key">{{ row[col.key] }}</td>
                      </tr>
                    </tbody>
                  </table>
                </div>
              </div>

              <div v-for="group in ev.structured.cards" :key="group.key" class="evidence-subblock">
                <div class="evidence-subblock__title">
                  <span>{{ group.title }}</span>
                  <small>{{ group.items.length }} 条</small>
                </div>
                <div class="case-list">
                  <div v-for="(item, cIdx) in visibleCards(ev.key, group)" :key="cIdx" class="case-card">
                    <div class="case-card__head">
                      <strong>{{ item.title }}</strong>
                      <ui-tag v-if="item.badge" :type="item.badgeType" size="small" round>{{ item.badge }}</ui-tag>
                    </div>
                    <div v-if="item.meta" class="case-card__meta">{{ item.meta }}</div>
                    <p v-if="item.detail" class="case-card__detail">{{ item.detail }}</p>
                  </div>
                </div>
                <button
                  v-if="group.items.length > 5"
                  type="button"
                  class="case-toggle-btn"
                  @click="expandedLists[listKey(ev.key, group.key)] = !expandedLists[listKey(ev.key, group.key)]"
                >
                  {{ expandedLists[listKey(ev.key, group.key)] ? '收起记录' : `展开其余 ${group.items.length - 5} 条记录` }}
                </button>
              </div>

              <p
                v-if="
                  !ev.structured.chart &&
                  !ev.structured.scalars.length &&
                  !ev.structured.hints.length &&
                  !ev.structured.tables.length &&
                  !ev.structured.cards.length
                "
                class="evidence-empty"
              >
                暂无可展示的明细数据
              </p>
            </template>
          </div>
        </details>
      </div>
    </details>

    <!-- 底部元信息 -->
    <footer class="analysis-footer">
      <span>知识依据：{{ analysisKnowledgeText(analysis) }}</span>
      <span>模型：{{ analysis.model || '—' }}</span>
      <span>生成时间：{{ formatTime(analysis.createdAt) }}</span>
    </footer>
  </div>
</template>

<style scoped>
.analysis-panel {
  display: grid;
  gap: 14px;
  line-height: 1.6;
  color: var(--text);
}

.vision-review-banner {
  display: grid;
  gap: 8px;
  padding: 10px 12px;
  border: 1px solid var(--primary-border);
  border-radius: var(--radius-md);
  background: var(--primary-soft);
}
.vision-review-banner__head {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}
.vision-thumbs {
  display: flex;
  flex-wrap: wrap;
  gap: 10px;
}
.vision-thumb {
  margin: 0;
  width: 140px;
  display: grid;
  gap: 4px;
}
.vision-thumb img {
  width: 140px;
  height: 88px;
  object-fit: cover;
  border-radius: var(--radius-sm);
  border: 1px solid var(--border);
  background: var(--surface);
}
.vision-thumb figcaption {
  font-size: 11px;
  color: var(--text-secondary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

/* 研判结论卡 */
.conclusion-card {
  display: grid;
  gap: 10px;
  padding: 12px 14px;
  border-radius: var(--radius-md);
  border: 1px solid var(--border);
  border-left-width: 3px;
  background: var(--surface-inset);
}
.conclusion-card--warning {
  border-left-color: var(--warning);
}
.conclusion-card--info {
  border-left-color: var(--info);
}
.conclusion-card--neutral {
  border-left-color: var(--neutral-dot);
}
.conclusion-card__head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
}
.conclusion-card__badges {
  display: inline-flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
}
.conclusion-card__confidence {
  font-size: 12.5px;
  color: var(--text-muted);
  font-variant-numeric: tabular-nums;
}
.conclusion-card__confidence strong {
  color: var(--text-strong);
}
.conclusion-card__summary {
  margin: 0;
  font-size: 13.5px;
  line-height: 1.65;
  color: var(--text-strong);
}
.conclusion-extra {
  border-top: 1px dashed var(--border);
  padding-top: 8px;
}
.conclusion-extra__summary {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  color: var(--text-secondary);
  cursor: pointer;
  list-style: none;
  user-select: none;
}
.conclusion-extra__summary::-webkit-details-marker {
  display: none;
}
.conclusion-extra__summary:hover {
  color: var(--primary-text);
}
.conclusion-extra__summary small {
  color: var(--text-muted);
}
.conclusion-extra[open] .evidence-card__chevron {
  transform: rotate(90deg);
  color: var(--primary-text);
}
.conclusion-extra__body {
  display: grid;
  gap: 8px;
  margin-top: 8px;
}

.analysis-section {
  display: grid;
  gap: 8px;
  min-width: 0;
}
.analysis-section__head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  color: var(--text-strong);
  font-size: 13.5px;
}
.section-count {
  padding: 1px 8px;
  border-radius: 999px;
  background: var(--surface-inset);
  border: 1px solid var(--border);
  color: var(--text-muted);
  font-size: 11px;
  font-weight: 500;
}

/* 可能原因卡片 */
.cause-list {
  display: grid;
  gap: 8px;
  margin: 0;
  padding: 0;
  list-style: none;
}
.cause-card {
  display: grid;
  gap: 6px;
  padding: 10px 12px;
  background: var(--surface-inset);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
}
.cause-card__top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
}
.cause-card__title {
  display: inline-flex;
  align-items: center;
  gap: 8px;
}
.rank-badge {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 20px;
  height: 20px;
  border-radius: 50%;
  background: var(--primary-soft);
  border: 1px solid var(--primary-border);
  color: var(--primary-text);
  font-size: 11.5px;
  font-weight: 700;
  font-variant-numeric: tabular-nums;
}
.cause-card__confidence {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-size: 12px;
  color: var(--text-strong);
  font-variant-numeric: tabular-nums;
}
.confidence-track {
  width: 56px;
  height: 5px;
  border-radius: 999px;
  background: var(--track-bg);
  overflow: hidden;
}
.confidence-fill {
  display: block;
  height: 100%;
  border-radius: 999px;
  background: var(--primary);
}
.cause-card__reason {
  margin: 0;
  font-size: 13px;
  line-height: 1.6;
  color: var(--text);
}
.cause-card__evidence {
  display: flex;
  align-items: flex-start;
  gap: 6px;
  margin-top: 2px;
}
.cause-card__evidence-label {
  flex: 0 0 auto;
  padding-top: 2px;
  font-size: 11.5px;
  color: var(--text-muted);
}
.cause-evidence-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 5px;
  min-width: 0;
}
.evidence-chip {
  display: inline-flex;
  align-items: center;
  padding: 2px 8px;
  border-radius: 999px;
  border: 1px solid var(--primary-border);
  background: var(--primary-soft);
  color: var(--primary-text);
  font-size: 11.5px;
  line-height: 1.4;
  cursor: pointer;
  transition: background 0.15s ease, border-color 0.15s ease;
}
.evidence-chip:hover {
  background: var(--primary-soft-hover);
  border-color: var(--primary);
}

.callout-card__text {
  margin: 0;
  font-size: 12.5px;
  line-height: 1.6;
  color: var(--text-secondary);
}
.uncertainty-box {
  display: flex;
  align-items: flex-start;
  gap: 8px;
  padding: 7px 10px;
  border-radius: var(--radius-sm);
  background: var(--warning-soft);
  border: 1px solid var(--warning-border);
  font-size: 12.5px;
  line-height: 1.55;
  color: var(--text);
}
.uncertainty-box__tag {
  flex: 0 0 auto;
  padding: 1px 6px;
  border-radius: var(--radius-sm);
  background: var(--surface);
  border: 1px solid var(--warning-border);
  color: var(--warning-text);
  font-size: 11px;
  font-weight: 600;
}
.provider-strip {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.provider-pill {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 2px 8px;
  border-radius: 999px;
  border: 1px solid var(--border);
  background: var(--surface);
  font-size: 11.5px;
  color: var(--text-secondary);
}
.provider-pill small {
  color: var(--text-muted);
  font-size: 11px;
}
.provider-pill__dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--neutral-dot);
}
.provider-pill.is-ok .provider-pill__dot {
  background: var(--success);
}
.provider-pill.is-ok small {
  color: var(--success-text);
}
.provider-pill.is-error .provider-pill__dot {
  background: var(--danger);
}
.provider-pill.is-error small {
  color: var(--danger-text);
}

/* 建议处置步骤列表 */
.suggestion-list {
  display: grid;
  gap: 6px;
  margin: 0;
  padding: 0;
  list-style: none;
}
.suggestion-item {
  display: grid;
  grid-template-columns: 20px minmax(0, 1fr);
  align-items: start;
  gap: 8px;
  padding: 7px 10px;
  border-radius: var(--radius-md);
  background: var(--surface-inset);
  border: 1px solid var(--border);
  font-size: 13px;
  line-height: 1.55;
}
.step-num {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 19px;
  height: 19px;
  margin-top: 1px;
  border-radius: 50%;
  background: var(--surface);
  border: 1px solid var(--border-strong);
  color: var(--text-secondary);
  font-size: 11px;
  font-weight: 600;
  font-variant-numeric: tabular-nums;
}

/* 归因证据分组与折叠卡片 */
.evidence-group {
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface-inset);
}
.evidence-group__summary {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 9px 12px;
  cursor: pointer;
  list-style: none;
  user-select: none;
}
.evidence-group__summary::-webkit-details-marker {
  display: none;
}
.evidence-group__summary:hover {
  background: var(--surface-hover);
}
.evidence-group[open] > .evidence-group__summary .evidence-card__chevron {
  transform: rotate(90deg);
  color: var(--primary-text);
}
.evidence-group > .evidence-list {
  padding: 0 10px 10px;
}
.evidence-list {
  display: grid;
  gap: 6px;
}
.evidence-card {
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  overflow: hidden;
  transition: border-color 0.2s ease, box-shadow 0.2s ease;
}
.evidence-card[open] {
  border-color: var(--border-strong);
}
.evidence-card.is-highlighted {
  border-color: var(--primary);
  box-shadow: 0 0 0 2px var(--primary-soft);
}
.evidence-card__summary {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 8px 11px;
  background: var(--surface-inset);
  cursor: pointer;
  list-style: none;
  user-select: none;
  transition: background 0.15s ease;
}
.evidence-card__summary::-webkit-details-marker {
  display: none;
}
.evidence-card__summary:hover {
  background: var(--surface-hover);
}
.evidence-card__title {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  color: var(--text-strong);
  font-size: 13px;
  font-weight: 600;
  min-width: 0;
}
.evidence-card__chevron {
  flex: 0 0 auto;
  color: var(--text-muted);
  transition: transform 0.16s ease;
}
.evidence-card[open] .evidence-card__chevron {
  transform: rotate(90deg);
  color: var(--primary-text);
}
.evidence-card__badge {
  flex: 0 0 auto;
  padding: 1px 8px;
  border-radius: 999px;
  background: var(--surface);
  border: 1px solid var(--border);
  color: var(--text-secondary);
  font-size: 11px;
  white-space: nowrap;
}
.evidence-card__body {
  display: grid;
  gap: 12px;
  padding: 12px 14px;
  border-top: 1px solid var(--border);
  min-width: 0;
}

/* 键值对网格 */
.kv-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 8px 16px;
}
.kv-item {
  display: grid;
  gap: 2px;
  padding: 6px 8px;
  border-radius: var(--radius-sm);
  background: var(--surface-inset);
  min-width: 0;
}
.kv-item--wide {
  grid-column: 1 / -1;
}
.kv-item__label {
  font-size: 11px;
  color: var(--text-muted);
}
.kv-item__value {
  font-size: 13px;
  color: var(--text-strong);
  overflow-wrap: anywhere;
}

.evidence-hint {
  padding: 8px 10px;
  border-radius: var(--radius-sm);
  background: var(--info-soft);
  border: 1px solid var(--info-border);
  color: var(--text);
  font-size: 12.5px;
  line-height: 1.55;
}

/* 测点历史统计卡片 */
.metric-list {
  display: grid;
  gap: 10px;
}
.metric-card {
  display: grid;
  gap: 8px;
  padding: 10px 12px;
  border-radius: var(--radius-md);
  background: var(--surface-inset);
  border: 1px solid var(--border);
  min-width: 0;
}
.metric-card__head {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
}
.metric-card__name {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  color: var(--text-strong);
  font-size: 13px;
}
.metric-card__name code {
  padding: 1px 6px;
  border-radius: var(--radius-sm);
  background: var(--code-inline-bg);
  color: var(--code-inline-text);
  font-size: 11px;
}
.metric-card__latest {
  display: inline-flex;
  align-items: baseline;
  gap: 8px;
}
.metric-latest-val {
  color: var(--primary-text);
  font-size: 14px;
  font-weight: 700;
  font-variant-numeric: tabular-nums;
}
.metric-card__latest small {
  color: var(--text-muted);
  font-size: 11px;
}
.metric-stats-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 8px;
}
.metric-stat {
  display: grid;
  gap: 2px;
  padding: 6px 8px;
  border-radius: var(--radius-sm);
  background: var(--surface);
  border: 1px solid var(--border);
  font-size: 12px;
}
.metric-stat span {
  color: var(--text-muted);
  font-size: 11px;
}
.metric-stat strong {
  color: var(--text);
  font-weight: 500;
  font-variant-numeric: tabular-nums;
}

/* 证据子表格 & 案例卡片 */
.evidence-subblock {
  display: grid;
  gap: 8px;
  min-width: 0;
}
.evidence-subblock__title {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-size: 12.5px;
  font-weight: 600;
  color: var(--text-secondary);
}
.evidence-subblock__title small {
  font-weight: 400;
  color: var(--text-muted);
}
.evidence-table-wrap {
  width: 100%;
  overflow-x: auto;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
}
.evidence-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12.5px;
  text-align: left;
}
.evidence-table th,
.evidence-table td {
  padding: 6px 10px;
  border-bottom: 1px solid var(--border);
  overflow-wrap: anywhere;
}
.evidence-table th {
  background: var(--surface-inset);
  color: var(--text-muted);
  font-size: 11.5px;
  font-weight: 600;
  white-space: nowrap;
}
.evidence-table tbody tr:last-child td {
  border-bottom: 0;
}

.case-list {
  display: grid;
  gap: 6px;
}
.case-card {
  display: grid;
  gap: 3px;
  padding: 8px 10px;
  border-radius: var(--radius-sm);
  background: var(--surface-inset);
  border: 1px solid var(--border);
}
.case-card__head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-size: 12.5px;
  color: var(--text-strong);
}
.case-card__meta {
  font-size: 11.5px;
  color: var(--text-muted);
}
.case-card__detail {
  margin: 2px 0 0;
  font-size: 12.5px;
  color: var(--text);
  line-height: 1.5;
}
.case-toggle-btn {
  justify-self: start;
  padding: 2px 8px;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: var(--surface-inset);
  color: var(--primary-text);
  font-size: 12px;
  cursor: pointer;
}
.case-toggle-btn:hover {
  background: var(--surface-hover);
}

.evidence-empty {
  margin: 0;
  font-size: 12.5px;
  color: var(--text-muted);
}

/* 底部元信息 */
.analysis-footer {
  display: flex;
  flex-wrap: wrap;
  gap: 6px 16px;
  padding-top: 10px;
  border-top: 1px solid var(--border);
  color: var(--text-muted);
  font-size: 12px;
}

@media (max-width: 600px) {
  .kv-grid,
  .metric-stats-grid {
    grid-template-columns: minmax(0, 1fr);
  }
}
</style>
