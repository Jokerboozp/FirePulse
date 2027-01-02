<script setup>
import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'
import { ArrowLeft, BookOpen, FlaskConical, History, Maximize2, Minimize2, Sparkles } from '@lucide/vue'
import { api, formatTime, notifyError } from '../../api'
import { useUnsavedGuard } from '../../composables/unsavedGuard.js'
import { can } from '../../permissions'
import { useSessionStore } from '../../stores/session'
import { confirmed } from '../../deleteAction'
import { UiMessage } from '../../ui/feedback.js'
import DeviceFilterSelect from '../DeviceFilterSelect.vue'

const props = defineProps({
  standalone: { type: Boolean, default: false }
})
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

// 1. 数据清洗与消息转发模板库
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

// 2. AI 自然语言生成数据清洗流转草稿
const aiDialog = ref(false)
const aiPrompt = ref('')
const aiLoading = ref(false)
const aiExamples = [
  '接入水压传感器数据，剔除空值和小于 0 或大于 2500 的异常乱码，把 pressure 乘以 0.001 换算为 pressure_mpa（保留3位小数），发送到 Kafka 主题 iot.water.cleaned。',
  '对温度传感器上报数据做 ±0.5 度死区去重（每 300 秒保活一次），补充建筑与楼层名称字段后发布到 MQTT 主题 iot/clean/{{productId}}/{{deviceId}}。',
  '按设备品类分流：水压数据发往 Kafka 主题 iot.ods.water，电气数据发往 iot.ods.electric，其余发往 iot.ods.default。'
]

async function generateAIDraft() {
  const text = aiPrompt.value.trim()
  if (text.length < 6 || text.length > 500) {
    UiMessage.warning('请输入 6–500 字的数据清洗与转发需求描述')
    return
  }
  aiLoading.value = true
  try {
    const saved = await api('/api/v1/rule-flows/ai-draft', {
      method: 'POST',
      body: JSON.stringify({ text })
    })
    UiMessage.success(`已生成数据流草稿「${saved?.name || 'AI 数据流'}」（默认停用，确认参数后可在画布启用并部署）`)
    aiDialog.value = false
    aiPrompt.value = ''
    postToNodeRED({ type: 'firepulse:reload-flows', focusFlowId: saved?.id || '' })
  } catch (err) {
    notifyError(err)
  } finally {
    aiLoading.value = false
  }
}

// 3. 自定义模拟报文试运行
const dryRunDialog = ref(false)
const dryRunForm = reactive({
  deviceId: '',
  event: '',
  propertiesJson: JSON.stringify(
    {
      temperature: 28.6,
      pressure: 425.0,
      smoke_density: 0.08,
      battery: 94.0,
      raw_hex: 'AA550102',
      empty_field: ''
    },
    null,
    2
  )
})

function submitCustomDryRun() {
  let parsedProps = {}
  try {
    parsedProps = JSON.parse(dryRunForm.propertiesJson || '{}')
    if (!parsedProps || typeof parsedProps !== 'object' || Array.isArray(parsedProps)) {
      throw new Error('属性报文须为 JSON 对象')
    }
  } catch (err) {
    UiMessage.warning(`模拟报文 JSON 格式有误：${err?.message || '请检查语法'}`)
    return
  }
  postToNodeRED({
    type: 'firepulse:dry-run',
    deviceId: dryRunForm.deviceId || '',
    event: dryRunForm.event || '',
    message: {
      deviceId: dryRunForm.deviceId || '',
      messageType: 'PROPERTY_REPORT',
      properties: parsedProps
    }
  })
  dryRunDialog.value = false
}

// 4. 转发执行轨迹查看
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
  }
}

async function confirmDiscardIfDirty() {
  if (!editorDirty.value) return true
  return confirmed(
    '画布中存在尚未点击「部署生效」的数据流改动，现在离开将丢失未部署修改，确认离开吗？',
    '未部署修改提醒',
    {
      type: 'warning',
      confirmButtonText: '放弃修改并离开',
      cancelButtonText: '继续编排'
    }
  )
}

useUnsavedGuard(() => editorDirty.value)

async function handleBack() {
  if (!(await confirmDiscardIfDirty())) return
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
  <section class="nodered-studio" :class="{ 'is-fullscreen': fullscreen, 'is-standalone': props.standalone }">
    <header class="nodered-studio__bar">
      <div class="nodered-studio__left">
        <ui-button v-if="!props.standalone" size="small" @click="handleBack"><ArrowLeft />返回</ui-button>
        <div class="nodered-studio__title">
          <strong>数据流编排（ETL · 清洗转换 · Kafka / MQTT 转发）</strong>
          <span class="nodered-studio__badge" :class="{ 'is-ready': editorReady, 'is-dirty': editorDirty }">
            {{ editorReady ? (editorDirty ? 'Node-RED · 有未部署改动' : 'Node-RED · 已同步') : '正在加载 Node-RED 引擎…' }}
          </span>
        </div>
      </div>

      <div class="nodered-studio__actions">
        <ui-button v-if="canEditFlows" size="small" @click="openTemplates"><BookOpen />数据流模板库</ui-button>
        <ui-button v-if="canAIDraft" size="small" @click="aiDialog = true"><Sparkles />AI 生成数据流</ui-button>
        <ui-button v-if="canEditFlows" size="small" @click="dryRunDialog = true"><FlaskConical />模拟报文试运行</ui-button>
        <ui-button size="small" @click="openTraceHistory"><History />转发轨迹</ui-button>
        <ui-button size="small" @click="fullscreen = !fullscreen">
          <Minimize2 v-if="fullscreen" />
          <Maximize2 v-else />
          {{ fullscreen ? '退出全屏' : '全屏画布' }}
        </ui-button>
      </div>
    </header>

    <div class="nodered-studio__body">
      <div v-if="!editorReady" class="nodered-studio__skeleton">
        <span>正在初始化 Node-RED 数据清洗与消息流转画布…</span>
      </div>
      <iframe
        ref="frameRef"
        class="nodered-studio__frame"
        src="/nodered/index.html?v=20270102d"
        title="FirePulse Node-RED 数据流编排器"
      />
    </div>

    <!-- 数据流模板弹窗 -->
    <ui-dialog v-model="templateDialog" title="设备数据清洗、转换与北向转发模板库" width="min(780px, 94vw)">
      <p class="studio-dialog-tip">
        选择常用数据流模板一键导入为新的 Node-RED 工作区标签页（默认草稿态，调整字段规则或目标 Kafka / MQTT Topic 后点击右上角「部署生效」即可运行）。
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
        <ui-empty v-if="!loadingTemplates && !templates.length" description="暂无可用数据流模板" />
      </div>
      <template #footer>
        <ui-button @click="templateDialog = false">关闭</ui-button>
      </template>
    </ui-dialog>

    <!-- AI 自然语言生成数据流弹窗 -->
    <ui-dialog v-model="aiDialog" title="AI 智能生成数据清洗与转发流" width="min(640px, 94vw)">
      <p class="studio-dialog-tip">
        描述接入数据源、清洗/去重/单位换算/条件分流逻辑以及要转发的目标 Kafka 或 MQTT Topic（6–500 字），生成后自动以草稿标签页载入画布。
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
        placeholder="例如：剔除水压遥测中的空值和负数异常值，将 pressure 乘以 0.001 转为 MPa，发送到 Kafka 主题 iot.water.cleaned。"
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
    <ui-dialog v-model="dryRunDialog" title="注入模拟设备报文试运行 (Dry-Run)" width="min(600px, 94vw)">
      <p class="studio-dialog-tip">
        提示：直接点击画布上任意「数据源输入」节点左侧的方钮即可一键试运行；如需验证特定脏数据剔除、单位换算或分支路由效果，可在下方自定义输入 JSON：
      </p>
      <div class="dryrun-form">
        <div class="dryrun-field">
          <label>模拟来源设备（可选，用于注入真实产品、品类与建筑楼层元数据）</label>
          <DeviceFilterSelect v-model="dryRunForm.deviceId" placeholder="不指定（使用虚拟测试设备）" />
        </div>
        <div class="dryrun-field">
          <label>状态事件码（可选，仅「上下线状态流」输入节点使用）</label>
          <ui-input v-model="dryRunForm.event" placeholder="留空默认；如 ONLINE / OFFLINE" />
        </div>
        <div class="dryrun-field">
          <label>模拟输入属性 JSON（可在右侧 Node-RED 调试栏查看清洗/转换前后对比）</label>
          <ui-input v-model="dryRunForm.propertiesJson" type="textarea" :rows="7" />
        </div>
      </div>
      <template #footer>
        <ui-button @click="dryRunDialog = false">取消</ui-button>
        <ui-button type="primary" @click="submitCustomDryRun">注入当前标签页试运行</ui-button>
      </template>
    </ui-dialog>

    <!-- 历史转发轨迹弹窗 -->
    <ui-dialog v-model="traceDialog" title="数据流转发执行轨迹" width="min(860px, 95vw)">
      <div class="trace-toolbar">
        <small>显示当前工作区或租户最近持久化的北向输出与异常轨迹（单步清洗/转换调试详情实时展示于 Node-RED 右侧「调试」边栏）。</small>
        <ui-button size="small" :loading="loadingTraces" @click="openTraceHistory">刷新轨迹</ui-button>
      </div>
      <ui-table v-loading="loadingTraces" :data="traces" max-height="420">
        <ui-table-column label="时间" width="168">
          <template #default="{ row }">{{ formatTime(row.at) }}</template>
        </ui-table-column>
        <ui-table-column label="数据流 / 节点" min-width="180">
          <template #default="{ row }">
            <b>{{ row.nodeId }}</b>
            <small class="subline">{{ row.flowId }}</small>
          </template>
        </ui-table-column>
        <ui-table-column label="来源设备" min-width="130">
          <template #default="{ row }">{{ row.deviceId || '—' }}</template>
        </ui-table-column>
        <ui-table-column label="结果端口" width="120">
          <template #default="{ row }">
            <ui-tag :type="row.error ? 'danger' : row.port ? 'success' : 'info'" round>
              {{ row.error ? '失败' : row.port || '已过滤' }}
            </ui-tag>
          </template>
        </ui-table-column>
        <ui-table-column label="耗时" width="96">
          <template #default="{ row }">{{ row.micros ?? 0 }} μs</template>
        </ui-table-column>
        <ui-table-column label="输出载荷 / 错误" min-width="210" show-overflow-tooltip>
          <template #default="{ row }">
            <span v-if="row.error" class="trace-err">{{ row.error }}</span>
            <span v-else>{{ JSON.stringify(row.output || row.input || {}) }}</span>
          </template>
        </ui-table-column>
        <template #empty><ui-empty description="暂无已记录的北向输出轨迹" /></template>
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
  min-height: 600px;
  background: #ffffff;
  border: 1px solid var(--border-subtle, #e2e8f0);
  border-radius: 12px;
  overflow: hidden;
}

.nodered-studio.is-standalone {
  flex: 1;
  height: auto;
  min-height: 0;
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
  padding: 8px 16px;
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

.nodered-studio__badge.is-dirty {
  background: #fef3c7;
  color: #b45309;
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
