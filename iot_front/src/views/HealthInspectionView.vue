<script setup>
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { Trash2 } from '@lucide/vue'
import { UiMessage } from '../ui/feedback.js'
import { api, download, formatTime, isAbort, notifyError, session } from '../api'
import { confirmDelete } from '../deleteAction'
import { useListLoader } from '../composables/useListLoader'
import { businessStatuses, categories, label } from '../labels'
import MarkdownContent from '../components/MarkdownContent.vue'
import RowActions from '../components/layout/RowActions.vue'
import { can, permissionState } from '../permissions'
import { useSessionStore } from '../stores/session'
import { clearHealthInspection, loadHealthInspection, saveHealthInspection } from '../healthInspectionState'

const emit = defineEmits(['navigate'])

const sessionStore = useSessionStore()
const inspectionSchedule = computed(() => sessionStore.capabilities?.inspectionSchedule || null)
function formatScheduleInterval(raw) {
  const text = String(raw || '').trim()
  if (!text) return ''
  const h = text.match(/^(\d+)h(?:0m(?:0s)?)?$/)
  if (h) return `${h[1]} 小时`
  const m = text.match(/^(\d+)m(?:0s)?$/)
  if (m) return `${m[1]} 分钟`
  return text
}
const scheduleSummary = computed(() => {
  const sched = inspectionSchedule.value
  if (!sched?.enabled) return ''
  if (sched.dailyAt) return `每日 ${sched.dailyAt} 自动巡检（CST）`
  if (sched.interval) return `每 ${formatScheduleInterval(sched.interval)} 自动巡检`
  return '已开启定时自动巡检'
})
const inspectionStorage = typeof window !== 'undefined' ? window.sessionStorage : null
const inspectionIdentity = () => ({ tenant: session.tenant, user: session.user, accessVersion: permissionState.accessVersion })
const report = ref(loadHealthInspection(inspectionStorage, inspectionIdentity()))
const progress = ref(null)
const loading = ref(false)
const downloading = ref(false)
const scope = ref({ siteId: '', buildingId: '', deviceCategory: '', checkers: [] })
const sites = ref({ units: [], buildings: [] })
const buildings = computed(() => (sites.value.buildings || []).filter(b => !scope.value.siteId || b.unitId === scope.value.siteId))
const categoryOptions = Object.entries(categories).map(([value, label]) => ({ value, label }))
const checkerOptions = computed(() => {
  const list = sessionStore.capabilities?.inspectionCheckers
  if (!Array.isArray(list)) return []
  return list.filter(item => item && item.enabled !== false && item.id)
})
const history = ref([])
const historyLoading = ref(false)
const unitNameById = computed(() => new Map((sites.value.units || []).map(u => [u.id, u.name])))
const buildingNameById = computed(() => new Map((sites.value.buildings || []).map(b => [b.id, b.name])))
function scopeLabel(s) {
  const unit = unitNameById.value.get(s?.siteId) || s?.siteId
  const building = buildingNameById.value.get(s?.buildingId) || s?.buildingId
  return [unit, building, categories[s?.deviceCategory] || s?.deviceCategory].filter(Boolean).join(' / ') || '全部设备'
}
async function loadHistory() {
  if (historyLoading.value) return
  historyLoading.value = true
  try {
    const res = await api('/api/v1/ai/health-inspection/reports?page=1&pageSize=10')
    history.value = res.items || []
  } catch (e) {
    notifyError(e)
  } finally {
    historyLoading.value = false
  }
}
const pageLoader = useListLoader()
const itemsLoader = useListLoader()
const error = ref('')
const itemsLoading = ref(false)
const itemPage = ref(1)
const itemPageSize = ref(20)
const severityFilter = ref('')
const reportItems = ref(Array.isArray(report.value?.items) ? report.value.items : [])
const reportTotalItems = ref(Number(report.value?.totalItems ?? reportItems.value.length))

const filteredReportItems = computed(() => {
  if (!severityFilter.value) return reportItems.value
  return reportItems.value.filter(item => String(item.severity || '').toUpperCase() === severityFilter.value)
})

function severityLabel(sev) {
  const code = String(sev || '').toUpperCase()
  if (code === 'CRITICAL') return '高风险'
  if (code === 'ATTENTION' || code === 'WARNING') return '需关注'
  if (code === 'OFFLINE') return '离线'
  return '正常'
}
function severityTagType(sev) {
  const code = String(sev || '').toUpperCase()
  if (code === 'CRITICAL') return 'danger'
  if (code === 'ATTENTION' || code === 'WARNING') return 'warning'
  if (code === 'OFFLINE') return 'info'
  return 'success'
}

async function fetchReportItemsPage(id, page = itemPage.value) {
  if (!id) return
  const view = viewToken
  itemsLoading.value = true
  try {
    const offset = Math.max(0, (page - 1) * itemPageSize.value)
    const value = await itemsLoader.run(signal =>
      api(`/api/v1/ai/health-inspection/reports/${encodeURIComponent(id)}?limit=${itemPageSize.value}&offset=${offset}`, { signal })
    )
    if (view !== viewToken) return
    reportItems.value = Array.isArray(value?.items) ? value.items : []
    reportTotalItems.value = Number(value?.totalItems ?? reportItems.value.length)
  } catch (exception) {
    if (!isAbort(exception) && view === viewToken) notifyError(exception)
  } finally {
    if (view === viewToken) itemsLoading.value = false
  }
}

watch([itemPage, itemPageSize], () => {
  if (report.value?.reportId) void fetchReportItemsPage(report.value.reportId, itemPage.value)
})
const trendHistory = computed(() =>
  history.value
    .slice(0, 10)
    .reverse()
    .map(h => {
      const total = h.counts?.total || 0
      const healthy = h.counts?.healthy || 0
      const critical = h.counts?.critical || 0
      const formattedTime = formatTime(h.generatedAt)
      return {
        ...h,
        formattedTime,
        shortDate: formattedTime.slice(5, 10),
        healthyPct: total ? Math.round((healthy / total) * 100) : 0,
        riskPct: critical > 0 ? Math.min(100, Math.round((critical / (total || 1)) * 100)) : 0
      }
    })
)
const progressPercentage = computed(() => Math.max(0, Math.min(100, Number(progress.value?.progress || 0))))
const progressStatus = computed(() =>
  progress.value?.status === 'failed' ? 'exception' : progress.value?.status === 'succeeded' ? 'success' : undefined
)
const inspectionRunning = computed(() => loading.value || progress.value?.status === 'running')
const counts = computed(() => report.value?.counts || {})
let progressTimer = 0
let viewToken = 0

function stopProgressPolling() {
  if (progressTimer) clearTimeout(progressTimer)
  progressTimer = 0
}

function scheduleProgressPolling(token) {
  stopProgressPolling()
  progressTimer = setTimeout(() => pollProgress(token, true), 1000)
}

function formatRemaining(value) {
  const milliseconds = Number(value || 0)
  if (milliseconds <= 0) return '即将完成'
  const seconds = Math.ceil(milliseconds / 1000)
  if (seconds < 60) return `约 ${seconds} 秒`
  const minutes = Math.floor(seconds / 60)
  const remainder = seconds % 60
  return remainder ? `约 ${minutes} 分 ${remainder} 秒` : `约 ${minutes} 分钟`
}

function handleProgress(value, token, announce = false) {
  if (token !== viewToken || !value) return
  const previous = progress.value
  progress.value = value.status === 'idle' ? null : value
  if (value.status === 'running') {
    error.value = ''
    loading.value = true
    scheduleProgressPolling(token)
    return
  }
  loading.value = false
  stopProgressPolling()
  if (value.status === 'succeeded' && value.report) {
    pageLoader.cancel()
    report.value = value.report
    itemPage.value = 1
    if (Array.isArray(value.report.items) && value.report.items.length) {
      reportItems.value = value.report.items.slice(0, itemPageSize.value)
      reportTotalItems.value = Number(value.report.totalItems ?? value.report.items.length)
    } else if (value.report.reportId) {
      void fetchReportItemsPage(value.report.reportId, 1)
    }
    saveHealthInspection(inspectionStorage, inspectionIdentity(), { ...value.report, items: [] })
    if (announce && previous?.status === 'running') {
      void loadHistory()
      UiMessage.success('设备健康巡检已完成')
    }
  }
  if (value.status === 'failed') {
    error.value = value.error || '智能巡检失败，请稍后重试'
    if (announce) notifyError(new Error(error.value))
  }
}

async function pollProgress(token = viewToken, announce = true) {
  if (token !== viewToken) return
  try {
    const value = await api('/api/v1/ai/health-inspection/progress')
    handleProgress(value, token, announce)
  } catch (exception) {
    if (token !== viewToken) return
    stopProgressPolling()
    loading.value = false
    if (exception?.status === 404) {
      progress.value = null
      return
    }
    error.value = exception.message || '智能巡检进度读取失败'
    if (progress.value?.status === 'running') {
      loading.value = true
      scheduleProgressPolling(token)
    }
  }
}

async function loadProgress() {
  error.value = ''
  await pollProgress(viewToken, false)
}

async function run() {
  if (inspectionRunning.value) return
  error.value = ''
  const resume = progress.value?.status === 'interrupted' ? progress.value.jobId : ''
  loading.value = true
  stopProgressPolling()
  const token = viewToken
  try {
    const payload = resume
      ? {}
      : {
          ...(scope.value.siteId ? { siteId: scope.value.siteId } : {}),
          ...(scope.value.buildingId ? { buildingId: scope.value.buildingId } : {}),
          ...(scope.value.deviceCategory ? { deviceCategory: scope.value.deviceCategory } : {}),
          ...(scope.value.checkers?.length ? { checkers: scope.value.checkers } : {})
        }
    const job = await api('/api/v1/ai/health-inspection/run' + (resume ? '?resumeJobId=' + encodeURIComponent(resume) : ''), {
      method: 'POST',
      body: JSON.stringify(payload)
    })
    handleProgress(job, token)
  } catch (exception) {
    if (token !== viewToken) return
    loading.value = false
    error.value = exception.message || '智能巡检启动失败'
    notifyError(exception)
  }
}

async function loadReportSummary(id) {
  if (!id) return
  const view = viewToken
  itemPage.value = 1
  itemsLoading.value = true
  try {
    const value = await pageLoader.run(signal =>
      api(`/api/v1/ai/health-inspection/reports/${encodeURIComponent(id)}?limit=${itemPageSize.value}&offset=0`, { signal })
    )
    if (view !== viewToken) return
    report.value = value
    reportItems.value = Array.isArray(value?.items) ? value.items : []
    reportTotalItems.value = Number(value?.totalItems ?? reportItems.value.length)
    saveHealthInspection(inspectionStorage, inspectionIdentity(), { ...value, items: [] })
  } catch (exception) {
    if (!isAbort(exception) && view === viewToken) error.value = exception.message || '巡检报告读取失败'
  } finally {
    if (view === viewToken) itemsLoading.value = false
  }
}

async function removeCurrentReport() {
  const id = report.value?.reportId
  if (!id || inspectionRunning.value) return
  await confirmDelete({
    label: `${formatTime(report.value.generatedAt)} 巡检记录`,
    path: `/api/v1/ai/health-inspection/reports/${encodeURIComponent(id)}`,
    warning: '删除后该次巡检报告及设备巡检明细将一并清除，不可恢复。',
    onDeleted: async () => {
      await loadHistory()
      const next = history.value.find(h => h.reportId !== id)
      if (next?.reportId) {
        await loadReportSummary(next.reportId)
      } else {
        report.value = null
        clearHealthInspection(inspectionStorage, inspectionIdentity())
      }
    }
  })
}

async function downloadPDF() {
  if (!report.value || downloading.value || inspectionRunning.value) return
  downloading.value = true
  try {
    const stamp = new Date(Number(report.value.generatedAt || Date.now())).toISOString().replace(/[:.]/g, '-')
    await download(
      `/api/v1/ai/health-inspection/pdf?jobId=${encodeURIComponent(report.value.reportId || progress.value?.jobId || '')}`,
      `智能巡检结果_${stamp}.pdf`,
      { method: 'POST', body: '{}' }
    )
    UiMessage.success('巡检结果文档已下载')
  } catch (exception) {
    notifyError(exception)
  } finally {
    downloading.value = false
  }
}

onMounted(async () => {
  const tasks = [loadProgress(), loadHistory()]
  if (sessionStore.can('menu:sites')) {
    tasks.push(
      api('/api/v1/sites')
        .then(data => {
          sites.value = data
        })
        .catch(notifyError)
    )
  }
  await Promise.all(tasks)
  if (!inspectionRunning.value && report.value?.reportId && !reportItems.value.length) {
    void fetchReportItemsPage(report.value.reportId, 1)
  }
})
onBeforeUnmount(() => {
  viewToken += 1
  stopProgressPolling()
})
</script>

<template>
  <div class="inspection-page">
    <section class="filter-panel" aria-label="巡检范围与操作">
      <div class="inspection-toolbar-row">
        <div class="inspection-filters">
          <template v-if="sessionStore.can('menu:sites')">
            <ui-select v-model="scope.siteId" clearable filterable placeholder="全部单位" @change="scope.buildingId = ''">
              <ui-option v-for="u in sites.units" :key="u.id" :label="u.name" :value="u.id" />
            </ui-select>
            <ui-select v-model="scope.buildingId" clearable filterable placeholder="全部建筑">
              <ui-option v-for="b in buildings" :key="b.id" :label="b.name" :value="b.id" />
            </ui-select>
          </template>
          <ui-select v-model="scope.deviceCategory" clearable filterable placeholder="全部消防品类">
            <ui-option v-for="item in categoryOptions" :key="item.value" :label="item.label" :value="item.value" />
          </ui-select>
          <ui-select
            v-if="checkerOptions.length"
            v-model="scope.checkers"
            multiple
            clearable
            collapse-tags
            placeholder="全部巡检项"
          >
            <ui-option v-for="item in checkerOptions" :key="item.id" :label="item.name || item.id" :value="item.id" />
          </ui-select>
          <ui-tag v-if="scheduleSummary" type="info" size="small">{{ scheduleSummary }}</ui-tag>
        </div>
        <div class="inspection-toolbar-actions">
          <ui-button
            v-permission="'POST /api/v1/ai/health-inspection/pdf'"
            v-if="report"
            :disabled="inspectionRunning"
            :loading="downloading"
            @click="downloadPDF"
            >下载文档</ui-button
          ><ui-button
            v-permission="'POST /api/v1/ai/health-inspection/run'"
            type="primary"
            :disabled="inspectionRunning"
            :loading="loading"
            @click="run"
            >{{ inspectionRunning ? '巡检进行中' : progress?.status === 'interrupted' ? '恢复巡检' : '立即巡检' }}</ui-button
          >
        </div>
      </div>
    </section>
    <ui-alert v-if="error" class="top-gap" :title="error" type="error" :closable="false" />

    <ui-card
      v-if="progress && (progress.status === 'running' || progress.status === 'failed' || progress.status === 'interrupted')"
      class="surface-card inspection-progress top-gap"
    >
      <div class="inspection-progress-heading">
        <div>
          <strong>{{ progress.message }}</strong
          ><small v-if="progress.status === 'running'">任务在后台继续执行，切换页面后会自动恢复</small>
        </div>
        <strong>{{ progress.status === 'running' ? '预计 ' : '' }}{{ progressPercentage }}%</strong>
      </div>
      <ui-progress :percentage="progressPercentage" :status="progressStatus" :stroke-width="10" :show-text="false" />
      <div class="inspection-progress-meta">
        <span v-if="progress.status === 'running'">预计剩余 {{ formatRemaining(progress.estimatedRemainingMs) }}</span
        ><span v-else-if="progress.status === 'failed'">请检查模型服务和设备数据后重试</span
        ><span v-else-if="progress.status === 'interrupted'">恢复后继续原巡检任务</span>
        <span v-if="progress.updatedAt">更新时间：{{ formatTime(progress.updatedAt) }}</span>
      </div>
    </ui-card>

    <ui-card class="surface-card top-gap">
      <ui-skeleton v-if="loading && !report" :rows="5" animated />
      <template v-else-if="report">
        <div class="inspection-report-head">
          <div class="inspection-report-meta">
            <ui-tag :type="report.triggerSource === 'scheduled' ? 'info' : 'default'" size="small">{{
              report.triggerSource === 'scheduled' ? '定时巡检' : '手动巡检'
            }}</ui-tag>
            <strong>{{ formatTime(report.generatedAt) }}</strong>
            <span>{{ scopeLabel(report.scope) }}</span>
            <ui-button
              v-permission="'DELETE /api/v1/ai/health-inspection/reports/:jobId'"
              size="small"
              plain
              type="danger"
              :disabled="inspectionRunning"
              @click="removeCurrentReport"
              ><Trash2 />删除记录</ui-button
            >
          </div>
          <div class="inspection-scope">
            <span
              v-for="c in report.checks"
              :key="c.id"
              :class="{ 'is-hit': c.status === 'failed' || c.count > 0 }"
              >{{ c.name }} · {{ c.status === 'failed' ? c.error : c.count + ' 项' }}</span
            >
          </div>
        </div>
        <div v-if="history.length >= 2" class="inspection-trend top-gap" aria-label="巡检健康趋势">
          <div class="inspection-trend-head">
            <strong>巡检健康趋势（近 {{ Math.min(history.length, 10) }} 次）</strong>
            <small>点击任意柱条可切换查看对应历史报告</small>
          </div>
          <div class="inspection-trend-bars">
            <button
              v-for="h in trendHistory"
              :key="h.reportId"
              type="button"
              class="trend-col"
              :class="{ active: h.reportId === report?.reportId }"
              :title="`${h.formattedTime} · 正常 ${h.counts?.healthy || 0} / 关注 ${h.counts?.attention || 0} / 高风险 ${h.counts?.critical || 0} / 离线 ${h.counts?.offline || 0}`"
              @click="loadReportSummary(h.reportId)"
            >
              <span class="trend-bar-track">
                <span class="trend-bar-healthy" :style="{ height: `${h.healthyPct}%` }" />
                <span v-if="h.riskPct > 0" class="trend-bar-risk" :style="{ height: `${h.riskPct}%` }" />
              </span>
              <small class="trend-pct">{{ h.healthyPct }}%</small>
              <small class="trend-date">{{ h.shortDate }}</small>
            </button>
          </div>
        </div>
        <div class="inspection-counts top-gap">
          <div class="count-tile">
            <span>设备总数</span><strong>{{ counts.total || 0 }}</strong>
          </div>
          <div class="count-tile healthy">
            <span>状态正常</span><strong>{{ counts.healthy || 0 }}</strong>
          </div>
          <div class="count-tile attention">
            <span>需关注</span><strong>{{ counts.attention || 0 }}</strong>
          </div>
          <div class="count-tile critical">
            <span>高风险</span><strong>{{ counts.critical || 0 }}</strong>
          </div>
          <div class="count-tile offline">
            <span>离线/疑似离线</span><strong>{{ counts.offline || 0 }}</strong>
          </div>
          <div class="count-tile" :class="{ alarm: (counts.activeAlarms || 0) > 0 }">
            <span>活动告警</span><strong>{{ counts.activeAlarms || 0 }}</strong>
          </div>
        </div>
        <ui-card v-if="report.aiAdvice" class="inner-card top-gap"
          ><template #header><strong>智能巡检建议</strong></template
          ><MarkdownContent class="report-text" :source="report.aiAdvice"
        /></ui-card>

        <ui-card class="inner-card top-gap">
          <template #header>
            <div class="findings-table-head">
              <strong>设备隐患明细（共 {{ reportTotalItems }} 台异常设备）</strong>
              <ui-select v-model="severityFilter" clearable size="small" style="width: 150px" placeholder="全部风险等级">
                <ui-option value="CRITICAL" label="高风险" />
                <ui-option value="ATTENTION" label="需关注" />
                <ui-option value="OFFLINE" label="离线/疑似离线" />
              </ui-select>
            </div>
          </template>
          <ui-table v-loading="itemsLoading" :data="filteredReportItems" empty-text="本次巡检未发现异常设备，运行状态良好">
            <ui-table-column label="设备" min-width="180">
              <template #default="{ row }">
                <b>{{ row.deviceName || row.deviceId }}</b>
                <small class="subline">{{ row.deviceId }} · {{ label(categories, row.deviceCategory, row.productId) }}</small>
              </template>
            </ui-table-column>
            <ui-table-column label="风险等级" width="108" align="center">
              <template #default="{ row }">
                <ui-tag :type="severityTagType(row.severity)" round>{{ severityLabel(row.severity) }}</ui-tag>
              </template>
            </ui-table-column>
            <ui-table-column label="在线与活动告警" width="160">
              <template #default="{ row }">
                <span>{{ label(businessStatuses, row.businessStatus, row.businessStatus || '未知') }}</span>
                <small class="subline">
                  {{ row.activeAlarmCount > 0 ? `活动告警 ${row.activeAlarmCount} 条` : row.lastSeenAt ? `上报 ${formatTime(row.lastSeenAt)}` : '无上报记录' }}
                </small>
              </template>
            </ui-table-column>
            <ui-table-column label="确定性巡检隐患项" min-width="280">
              <template #default="{ row }">
                <ul class="finding-bullets">
                  <li v-for="(f, idx) in row.findings || []" :key="idx">
                    <ui-tag
                      v-if="(row.repeatedFindings || []).includes(f)"
                      type="danger"
                      size="small"
                      class="repeat-badge"
                      >连续复发</ui-tag
                    >
                    <span>{{ f }}</span>
                  </li>
                </ul>
              </template>
            </ui-table-column>
            <ui-table-column label="联动排查" width="160" align="right">
              <template #default="{ row }">
                <RowActions
                  :actions="[
                    {
                      key: 'device',
                      label: '设备详情',
                      hidden: !can('menu:devices'),
                      onClick: () => emit('navigate', 'devices', { deviceId: row.deviceId })
                    },
                    {
                      key: 'alarms',
                      label: '关联告警',
                      hidden: !can('menu:alarms'),
                      onClick: () => emit('navigate', 'alarms', { deviceId: row.deviceId })
                    }
                  ]"
                />
              </template>
            </ui-table-column>
          </ui-table>
          <div v-if="reportTotalItems > itemPageSize" class="findings-pagination">
            <ui-pagination
              :current-page="itemPage"
              :page-size="itemPageSize"
              :total="reportTotalItems"
              :page-sizes="[20, 50, 100]"
              layout="total, sizes, prev, pager, next"
              @update:current-page="val => (itemPage = val)"
              @update:page-size="
                val => {
                  itemPageSize = val
                  itemPage = 1
                }
              "
            />
          </div>
        </ui-card>
        <ui-alert
          v-for="warning in report.warnings || []"
          :key="warning"
          class="top-gap"
          :title="warning"
          type="warning"
          :closable="false"
        />
      </template>
      <div v-else class="inspection-empty">
        <strong>尚无巡检结果</strong>
        <p>点击上方“立即巡检”开始检查，结果会显示在这里。</p>
      </div>
    </ui-card>
  </div>
</template>

<style scoped>
.inspection-toolbar-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 10px 14px;
}
.findings-table-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}
.finding-bullets {
  margin: 0;
  padding-left: 16px;
  font-size: var(--font-size-xs);
  line-height: 1.6;
}
.repeat-badge {
  margin-right: 6px;
}
.findings-pagination {
  display: flex;
  justify-content: flex-end;
  margin-top: var(--space-3);
}
.subline {
  display: block;
  color: var(--text-muted);
  font-size: var(--font-size-xs);
}
.inspection-filters {
  flex: 1 1 560px;
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(170px, 100%), 1fr));
  gap: 10px;
  min-width: 0;
}
.inspection-filters > * {
  min-width: 0;
}
.inspection-toolbar-actions {
  display: flex;
  align-items: center;
  flex: none;
  gap: 8px;
  margin-left: auto;
}
.inspection-report-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 10px 16px;
}
.inspection-report-meta {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: var(--space-2);
  margin: 0 0 var(--space-3);
  color: var(--text-muted);
  font-size: var(--font-size-sm);
}
.inspection-report-meta strong {
  color: var(--text-strong);
}
.inspection-scope {
  display: flex;
  flex-wrap: wrap;
  gap: 7px;
}
.inspection-scope span {
  padding: 3px 9px;
  color: var(--text-secondary);
  background: var(--surface-inset);
  border: 1px solid var(--border);
  border-radius: 5px;
  font-size: 12px;
}
.inspection-scope .is-hit {
  color: var(--primary-text);
  background: var(--primary-soft);
  border-color: var(--primary-border);
}
.inspection-counts {
  display: grid;
  grid-template-columns: repeat(6, minmax(0, 1fr));
  gap: 10px;
}
.count-tile {
  display: grid;
  align-content: space-between;
  min-height: 82px;
  padding: 12px 14px;
  text-align: left;
  background: var(--surface-inset);
  border: 1px solid var(--border-strong);
  border-left: 3px solid var(--border-hover);
  border-radius: var(--radius-lg);
  color: var(--text);
}
.inspection-counts span {
  color: var(--text-secondary);
  font-size: var(--font-size-xs);
}
.inspection-counts strong {
  color: var(--text-strong);
  font-size: 25px;
  line-height: 1;
}
.inspection-counts .healthy {
  border-color: var(--success-border);
  border-left-color: var(--success);
}
.inspection-counts .healthy strong {
  color: var(--success-text);
}
.inspection-counts .attention {
  border-color: var(--warning-border);
  border-left-color: var(--warning);
}
.inspection-counts .attention strong {
  color: var(--warning-text);
}
.inspection-counts .critical {
  border-color: var(--danger-border);
  border-left-color: var(--danger);
}
.inspection-counts .critical strong {
  color: var(--danger-text);
}
.inspection-counts .offline {
  border-color: var(--offline-border);
  border-left-color: var(--offline);
}
.inspection-counts .offline strong {
  color: var(--offline-text);
}
.inspection-counts .alarm {
  border-color: var(--flame-border);
  border-left-color: var(--flame);
}
.inspection-counts .alarm strong {
  color: var(--flame-text);
}
.report-text {
  color: var(--text-secondary);
  font-size: var(--font-size-sm);
  line-height: 1.75;
  white-space: pre-wrap;
}
@media (max-width: 767px) {
  .inspection-counts {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}
.inspection-page {
  min-width: 0;
}
.inspection-empty {
  min-height: 122px;
  display: grid;
  align-content: center;
  justify-items: center;
  gap: 6px;
  text-align: center;
}
.inspection-empty strong {
  color: var(--text-strong);
  font-size: 14px;
}
.inspection-empty p {
  margin: 0;
  color: var(--text-muted);
  font-size: 13px;
  line-height: 1.5;
}
.inspection-progress {
  border-color: var(--info-border);
  background: var(--surface);
}
.inspection-progress-heading {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 16px;
  margin-bottom: 12px;
}
.inspection-progress-heading > div {
  display: grid;
  gap: 4px;
}
.inspection-progress-heading strong {
  color: var(--primary-text);
  font-size: 14px;
}
.inspection-progress-heading > strong {
  font-size: 20px;
}
.inspection-progress-heading small,
.inspection-progress-meta {
  color: var(--text-secondary);
  font-size: 12px;
  line-height: 1.5;
}
.inspection-progress-meta {
  display: flex;
  justify-content: space-between;
  gap: 12px;
  margin-top: 8px;
}
.inspection-trend {
  padding: var(--space-3);
  border: 1px solid var(--border);
  border-radius: var(--radius-lg);
  background: var(--surface-inset);
}
.inspection-trend-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
  margin-bottom: var(--space-2);
  font-size: var(--font-size-xs);
  color: var(--text-muted);
}
.inspection-trend-head strong {
  color: var(--text-strong);
  font-size: var(--font-size-sm);
}
.inspection-trend-bars {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(46px, 1fr));
  gap: 8px;
  align-items: end;
}
.trend-col {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 4px;
  padding: 6px 4px;
  border: 1px solid transparent;
  border-radius: var(--radius-md);
  background: transparent;
  cursor: pointer;
}
.trend-col.active,
.trend-col:hover {
  border-color: var(--primary);
  background: var(--surface);
}
.trend-bar-track {
  position: relative;
  width: 20px;
  height: 54px;
  border-radius: 4px;
  background: var(--track-bg);
  overflow: hidden;
  display: flex;
  align-items: flex-end;
}
.trend-bar-healthy {
  width: 100%;
  background: var(--success);
}
.trend-bar-risk {
  position: absolute;
  top: 0;
  left: 0;
  width: 100%;
  background: var(--danger);
}
.trend-pct,
.trend-date {
  font-size: 11px;
  color: var(--text-muted);
}
@media (max-width: 560px) {
  .inspection-progress-meta {
    display: grid;
    gap: 2px;
  }
}
</style>
