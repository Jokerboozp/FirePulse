<script setup>
import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'
import { ArrowLeft, BookOpen, FlaskConical, History, Maximize2, Minimize2, Sparkles } from '@lucide/vue'
import { api, formatTime, notifyError } from '../../api'
import { can } from '../../permissions'
import { useSessionStore } from '../../stores/session'
import { confirmed } from '../../deleteAction'
import { UiMessage } from '../../ui/feedback.js'
import DeviceFilterSelect from '../DeviceFilterSelect.vue'

const emit = defineEmits(['close'])
const session = useSessionStore()

const frameRef = ref(null)
const editorReady = ref(false)
const editorDirty = ref(false)
const activeWorkspace = ref('')
const fullscreen = ref(false)

const canEditFlows = computed(() => can('POST /api/v1/rule-flows'))
const canAIDraft = computed(
  () =>
    canEditFlows.value &&
    can('POST /api/v1/rule-flows/ai-draft') &&
    Boolean(session.capabilities?.modules?.some(m => m.id === 'ai-diagnosis' && m.enabled))
)

// 1. 典型消防场景模板库
const templateDialog = ref(false)
const loadingTemplates = ref(false)
const templates = ref([])

async function openTemplates() {
  templateDialog.value = true
  if (templates.value.length) return
  loadingTemplates.value = true
  try {
    const res = await api('/api/v1/rule-flows/nodered/templates')
    templates.value = res?.items || []
  } catch (err) {
    notifyError(err)
  } finally {
    loadingTemplates.value = false
  }
}

function importTemplate(tpl) {
  if (!tpl || !Array.isArray(tpl.nodes)) return
  postToNodeRED({
    type: 'firepulse:import-template',
    title: tpl.title,
    nodes: tpl.nodes
  })
  templateDialog.value = false
}

// 2. AI 自然语言生成联动流草稿
const aiDialog = ref(false)
const aiPrompt = ref('')
const aiLoading = ref(false)
const aiExamples = [
  '当烟感设备烟雾浓度 >= 0.35 时，复核同楼层 60 秒内是否有温感温度 >= 55℃，命中后触发紧急火灾告警并启动云端 AI 根因归因。',
  '消防管网水压低于 150 kPa 持续 30 秒后触发高危水压欠压告警并推送告警通知；水压恢复至 200 kPa 以上自动恢复消警。',
  '重点消防设备通信离线后延时等待 90 秒，随后触发高等级通信离线告警并推送告警通知。'
]

async function generateAIDraft() {
  const text = aiPrompt.value.trim()
  if (text.length < 6 || text.length > 500) {
    UiMessage.warning('请输入 6–500 字的消防联动需求描述')
    return
  }
  aiLoading.value = true
  try {
    const saved = await api('/api/v1/rule-flows/ai-draft', {
      method: 'POST',
      body: JSON.stringify({ text })
    })
    UiMessage.success(`已生成草稿流「${saved?.name || 'AI 联动草稿'}」（默认停用，检查无误后可在标签页启用并部署）`)
    aiDialog.value = false
    aiPrompt.value = ''
    postToNodeRED({ type: 'firepulse:reload-flows', focusFlowId: saved?.id || '' })
  } catch (err) {
    notifyError(err)
  } finally {
    aiLoading.value = false
  }
}

// 3. 自定义模拟报文试运行（联动画布实时角标 + Debug 侧边栏）
const dryRunDialog = ref(false)
const dryRunForm = reactive({
  deviceId: '',
  event: '',
  propertiesJson: JSON.stringify(
    {
      smoke_density: 0.46,
      temperature: 62.5,
      pressure: 132.0,
      battery: 16.0,
      residual_current: 540.0
    },
    null,
    2
  )
})
const lastDryRunTraces = ref([])

function submitCustomDryRun() {
  let props = {}
  try {
    props = JSON.parse(dryRunForm.propertiesJson || '{}')
    if (!props || typeof props !== 'object' || Array.isArray(props)) {
      throw new Error('属性报文须为 JSON 对象')
    }
  } catch (err) {
    UiMessage.warning(`模拟报文 JSON 格式有误：${err?.message || '请检查语法'}`)
    return
  }
  lastDryRunTraces.value = []
  postToNodeRED({
    type: 'firepulse:dry-run',
    deviceId: dryRunForm.deviceId || '',
    event: dryRunForm.event || '',
    message: {
      deviceId: dryRunForm.deviceId || '',
      messageType: 'PROPERTY_REPORT',
      properties: props
    }
  })
  dryRunDialog.value = false
}

// 4. 历史运行轨迹查看
const traceDialog = ref(false)
const loadingTraces = ref(false)
const traces = ref([])

async function openTraceHistory() {
  traceDialog.value = true
  loadingTraces.value = true
  try {
    const query = activeWorkspace.value ? `?id=${encodeURIComponent(activeWorkspace.value)}` : ''
    const rows = await api(`/api/v1/rule-flows/traces${query}`)
    traces.value = Array.isArray(rows) ? rows : rows?.items || []
  } catch (err) {
    notifyError(err)
  } finally {
    loadingTraces.value = false
  }
}

function postToNodeRED(payload) {
  const win = frameRef.value?.contentWindow
  if (!win) return
  win.postMessage(payload, window.location.origin)
}

function handleFrameMessage(ev) {
  if (ev.origin !== window.location.origin || !ev.data || typeof ev.data !== 'object') return
  const data = ev.data
  if (data.type === 'firepulse:ready') {
    editorReady.value = true
    editorDirty.value = Boolean(data.dirty)
    if (data.activeWorkspace) activeWorkspace.value = String(data.activeWorkspace)
  } else if (data.type === 'firepulse:dirty') {
    editorDirty.value = Boolean(data.dirty)
  } else if (data.type === 'firepulse:workspace') {
    if (data.activeWorkspace) activeWorkspace.value = String(data.activeWorkspace)
  } else if (data.type === 'firepulse:dry-run-result') {
    lastDryRunTraces.value = Array.isArray(data.traces) ? data.traces : []
  }
}

async function handleBack() {
  if (editorDirty.value) {
    const ok = await confirmed(
      '画布中存在尚未点击「部署生效」的节点改动，现在退出将丢失未部署修改，确认返回告警规则列表吗？',
      '未部署修改提醒',
      {
        type: 'warning',
        confirmButtonText: '放弃修改并返回',
        cancelButtonText: '继续编排'
      }
    )
    if (!ok) return
  }
  fullscreen.value = false
  emit('close')
}

function handleKeydown(ev) {
  if (ev.key === 'Escape' && fullscreen.value && !templateDialog.value && !aiDialog.value && !dryRunDialog.value && !traceDialog.value) {
    fullscreen.value = false
  }
}

onMounted(() => {
  window.addEventListener('message', handleFrameMessage)
  window.addEventListener('keydown', handleKeydown)
})

onBeforeUnmount(() => {
  window.removeEventListener('message', handleFrameMessage)
  window.removeEventListener('keydown', handleKeydown)
})
</script>

<template>
  <section class="nodered-studio" :class="{ 'is-fullscreen': fullscreen }">
    <header class="nodered-studio__bar">
      <div class="nodered-studio__left">
        <ui-button size="small" @click="handleBack"><ArrowLeft />返回规则列表</ui-button>
        <div class="nodered-studio__title">
          <strong>可视化规则编排工作台</strong>
          <span class="nodered-studio__badge" :class="{ 'is-ready': editorReady }">
            {{ editorReady ? (editorDirty ? 'Node-RED · 有未部署改动' : 'Node-RED · 已同步') : '正在加载 Node-RED 引擎…' }}
          </span>
        </div>
      </div>

      <div class="nodered-studio__actions">
        <ui-button v-if="canEditFlows" size="small" @click="openTemplates"><BookOpen />消防场景模板</ui-button>
        <ui-button v-if="canAIDraft" size="small" @click="aiDialog = true"><Sparkles />AI 生成联动流</ui-button>
        <ui-button v-if="canEditFlows" size="small" @click="dryRunDialog = true"><FlaskConical />模拟报文试运行</ui-button>
        <ui-button size="small" @click="openTraceHistory"><History />运行轨迹</ui-button>
        <ui-button size="small" @click="fullscreen = !fullscreen">
          <Minimize2 v-if="fullscreen" />
          <Maximize2 v-else />
          {{ fullscreen ? '退出全屏' : '全屏编排' }}
        </ui-button>
      </div>
    </header>

    <div class="nodered-studio__body">
      <div v-if="!editorReady" class="nodered-studio__skeleton">
        <span>正在初始化 Node-RED 可视化画布与消防业务节点库…</span>
      </div>
      <iframe
        ref="frameRef"
        class="nodered-studio__frame"
        src="/nodered/index.html"
        title="FirePulse Node-RED 可视化规则编排器"
      />
    </div>

    <!-- 消防典型场景模板弹窗 -->
    <ui-dialog v-model="templateDialog" title="消防物联网典型联动场景模板库" width="min(780px, 94vw)">
      <p class="studio-dialog-tip">
        选择一个消防标准场景一键导入为新的 Node-RED 工作区标签页（默认草稿态，可按现场阈值与设备调整后点击右上角「部署生效」）。
      </p>
      <div v-loading="loadingTemplates" class="tpl-grid">
        <article v-for="item in templates" :key="item.id" class="tpl-card">
          <div class="tpl-card__head">
            <ui-tag type="info" round>{{ item.category }}</ui-tag>
            <h4>{{ item.title }}</h4>
          </div>
          <p class="tpl-card__desc">{{ item.description }}</p>
          <div class="tpl-card__foot">
            <small>{{ (item.flow?.nodes || []).length }} 个节点 · {{ (item.flow?.edges || []).length }} 条连线</small>
            <ui-button type="primary" size="small" @click="importTemplate(item)">导入到画布</ui-button>
          </div>
        </article>
        <ui-empty v-if="!loadingTemplates && !templates.length" description="暂无可用场景模板" />
      </div>
      <template #footer>
        <ui-button @click="templateDialog = false">关闭</ui-button>
      </template>
    </ui-dialog>

    <!-- AI 自然语言生成联动流弹窗 -->
    <ui-dialog v-model="aiDialog" title="AI 智能生成消防联动流草稿" width="min(640px, 94vw)">
      <p class="studio-dialog-tip">
        描述触发设备/指标、空间复核或持续防抖条件以及后续告警/通知/AI 归因动作（6–500 字），生成后自动以停用草稿页载入 Node-RED 画布。
      </p>
      <div class="ai-example-list">
        <button
          v-for="(example, idx) in aiExamples"
          :key="idx"
          type="button"
          class="ai-example-chip"
          @click="aiPrompt = example"
        >
          示例 {{ idx + 1 }}：{{ example.slice(0, 26) }}…
        </button>
      </div>
      <ui-input
        v-model="aiPrompt"
        type="textarea"
        :rows="4"
        maxlength="500"
        placeholder="例如：烟感浓度 >= 0.35 且同楼层 60 秒内温感温度 >= 55℃ 时触发紧急火灾告警，并启动云端 AI 根因归因。"
      />
      <template #footer>
        <ui-button @click="aiDialog = false">取消</ui-button>
        <ui-button
          type="primary"
          :loading="aiLoading"
          :disabled="aiPrompt.trim().length < 6"
          @click="generateAIDraft"
        >
          生成并载入画布
        </ui-button>
      </template>
    </ui-dialog>

    <!-- 自定义模拟报文试运行弹窗 -->
    <ui-dialog v-model="dryRunDialog" title="自定义模拟报文试运行 (Dry-Run)" width="min(600px, 94vw)">
      <p class="studio-dialog-tip">
        提示：直接点击画布上任意「消防触发器」节点左侧的方形按钮即可用默认样例一键试运行；如需指定真实设备或自定义测点数值，可在此处注入：
      </p>
      <div class="dryrun-form">
        <div class="dryrun-field">
          <label>模拟关联设备（可选，自动带入所属产品与楼层点位）</label>
          <DeviceFilterSelect v-model="dryRunForm.deviceId" placeholder="不限设备（使用虚拟模拟设备）" />
        </div>
        <div class="dryrun-field">
          <label>状态/告警事件码（可选，用于在线状态或告警事件触发器）</label>
          <ui-input v-model="dryRunForm.event" placeholder="留空按触发器默认；如 OFFLINE / ACTIVE / ACKED" />
        </div>
        <div class="dryrun-field">
          <label>模拟遥测属性 JSON</label>
          <ui-input v-model="dryRunForm.propertiesJson" type="textarea" :rows="7" />
        </div>
      </div>
      <template #footer>
        <ui-button @click="dryRunDialog = false">取消</ui-button>
        <ui-button type="primary" @click="submitCustomDryRun">注入当前标签页试运行</ui-button>
      </template>
    </ui-dialog>

    <!-- 历史运行轨迹弹窗 -->
    <ui-dialog v-model="traceDialog" title="联动流节点执行轨迹" width="min(860px, 95vw)">
      <div class="trace-toolbar">
        <small>显示当前工作区或租户最近持久化的真实运行轨迹（试运行轨迹实时展示于 Node-RED 右侧「调试」边栏与节点下方状态角标）。</small>
        <ui-button size="small" :loading="loadingTraces" @click="openTraceHistory">刷新轨迹</ui-button>
      </div>
      <ui-table v-loading="loadingTraces" :data="traces" max-height="420">
        <ui-table-column label="时间" width="168">
          <template #default="{ row }">{{ formatTime(row.at) }}</template>
        </ui-table-column>
        <ui-table-column label="联动流 / 节点" min-width="180">
          <template #default="{ row }">
            <b>{{ row.nodeId }}</b>
            <small class="subline">{{ row.flowId }}</small>
          </template>
        </ui-table-column>
        <ui-table-column label="设备" min-width="130">
          <template #default="{ row }">{{ row.deviceId || '—' }}</template>
        </ui-table-column>
        <ui-table-column label="命中端口" width="120">
          <template #default="{ row }">
            <ui-tag :type="row.error ? 'danger' : row.port ? 'success' : 'info'" round>
              {{ row.error ? '异常' : row.port || '未放行' }}
            </ui-tag>
          </template>
        </ui-table-column>
        <ui-table-column label="耗时" width="96">
          <template #default="{ row }">{{ row.micros ?? 0 }} μs</template>
        </ui-table-column>
        <ui-table-column label="详情 / 错误" min-width="210" show-overflow-tooltip>
          <template #default="{ row }">
            <span v-if="row.error" class="trace-err">{{ row.error }}</span>
            <span v-else>{{ JSON.stringify(row.output || row.input || {}) }}</span>
          </template>
        </ui-table-column>
        <template #empty><ui-empty description="暂无已记录的生产运行轨迹" /></template>
      </ui-table>
      <template #footer>
        <ui-button @click="traceDialog = false">关闭</ui-button>
      </template>
    </ui-dialog>
  </section>
</template>

<style scoped>
.nodered-studio {
  display: flex;
  flex-direction: column;
  height: calc(100vh - 116px);
  min-height: 620px;
  background: #ffffff;
  border: 1px solid var(--border-subtle, #e2e8f0);
  border-radius: 12px;
  overflow: hidden;
  box-shadow: 0 1px 3px rgba(15, 23, 42, 0.06);
}

.nodered-studio.is-fullscreen {
  position: fixed;
  inset: 0;
  z-index: 2000;
  height: 100vh;
  border-radius: 0;
  border: none;
}

.nodered-studio__bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 8px 14px;
  background: #f8fafc;
  border-bottom: 1px solid #e2e8f0;
  flex-wrap: wrap;
}

.nodered-studio__left {
  display: flex;
  align-items: center;
  gap: 12px;
}

.nodered-studio__title {
  display: flex;
  align-items: center;
  gap: 10px;
}

.nodered-studio__title strong {
  font-size: 14px;
  color: #0f172a;
}

.nodered-studio__badge {
  font-size: 12px;
  padding: 2px 9px;
  border-radius: 999px;
  background: #e2e8f0;
  color: #475569;
}

.nodered-studio__badge.is-ready {
  background: #dcfce7;
  color: #166534;
}

.nodered-studio__actions {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.nodered-studio__body {
  position: relative;
  flex: 1;
  min-height: 0;
  background: #f1f5f9;
}

.nodered-studio__frame {
  width: 100%;
  height: 100%;
  border: 0;
  display: block;
}

.nodered-studio__skeleton {
  position: absolute;
  inset: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  background: rgba(248, 250, 252, 0.92);
  color: #475569;
  font-size: 13px;
  z-index: 2;
  pointer-events: none;
}

.studio-dialog-tip {
  margin: 0 0 12px;
  font-size: 13px;
  color: #475569;
  line-height: 1.55;
}

.tpl-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(320px, 1fr));
  gap: 12px;
  max-height: 62vh;
  overflow-y: auto;
  padding-right: 4px;
}

.tpl-card {
  border: 1px solid #e2e8f0;
  border-radius: 10px;
  padding: 14px;
  background: #f8fafc;
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 10px;
}

.tpl-card__head {
  display: flex;
  align-items: center;
  gap: 8px;
}

.tpl-card__head h4 {
  margin: 0;
  font-size: 14px;
  color: #0f172a;
}

.tpl-card__desc {
  margin: 0;
  font-size: 12.5px;
  color: #475569;
  line-height: 1.55;
}

.tpl-card__foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  color: #64748b;
}

.ai-example-list {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin-bottom: 10px;
}

.ai-example-chip {
  border: 1px solid #bfdbfe;
  background: #eff6ff;
  color: #1d4ed8;
  font-size: 12px;
  border-radius: 999px;
  padding: 3px 10px;
  cursor: pointer;
}

.ai-example-chip:hover {
  background: #dbeafe;
}

.dryrun-form {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.dryrun-field {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.dryrun-field label {
  font-size: 12.5px;
  font-weight: 500;
  color: #334155;
}

.trace-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 10px;
  color: #64748b;
}

.trace-err {
  color: #dc2626;
}
</style>
