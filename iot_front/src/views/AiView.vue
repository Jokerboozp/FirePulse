<script setup>
import { agentKey, agentName } from '../knowledge'
import { can } from '../permissions'
import { providerLabel, capabilityName } from '../presentation'
import { computed, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { api, apiAll, apiStream, session } from '../api'
import { copyWithFeedback } from '../clipboard'
import { UiMessage } from '../ui/feedback.js'
import { useAIConversation } from '../aiConversation'
import { reconcileRuleDraftMessages, ruleDraftView } from '../ruleDraftStatus'
import AITraceDrawer from '../components/AITraceDrawer.vue'
import AgentManager from '../components/AgentManager.vue'
import ChatPanel from '../components/ai/ChatPanel.vue'
import ConversationList from '../components/ai/ConversationList.vue'

const emit = defineEmits(['navigate'])

// 对话和运行状态保存在页面之外：切换到其他菜单时回答继续生成，返回后接着显示。
const conversation = useAIConversation(
  { tenant: session.tenant, user: session.user, accessVersion: session.accessVersion },
  { storage: localStorage, stream: apiStream }
)
const { messages, runs, conversationId, selectedWorkflowId, sending } = conversation
// 浏览器存储写满时只提示一次（对话已在服务端保存）。
watch(
  conversation.historyWarning,
  value => {
    if (value) UiMessage.warning(value)
  },
  { immediate: true }
)
// 每轮结束后刷新历史对话列表。
const conversationsVersion = ref(0)
watch(sending, value => {
  if (!value) conversationsVersion.value++
})
const chatPanel = ref()
const stopConversationUpdates = conversation.onUpdate(() => chatPanel.value?.scheduleScroll())

const selectedRunKey = ref('')
const traceVisible = ref(false)
// 页面分为对话与智能体管理两部分；管理只对有权限的账号显示。
const view = ref('chat')

async function refreshRuleDraftStatuses() {
  if (!can('menu:rules')) return
  if (!messages.value.some(message => message?.ruleDraftPersisted === true && message?.ruleDraft?.id)) return
  try {
    const response = await apiAll('/api/v1/rules')
    reconcileRuleDraftMessages(messages.value, response?.items || [])
    conversation.persist()
  } catch {
    /* keep the last known card state when rule status cannot be loaded */
  }
}

const runtimeLoading = ref(false)
const runtimeError = ref('')
const workflowError = ref('')
let runtimeRequestSequence = 0
const runtime = ref({
  items: [],
  active: { id: 'disabled', name: '未启用', enabled: false },
  config: null,
  healthy: false,
  healthMessage: '正在读取模型服务状态'
})
const workflows = ref({ items: [], healthy: false, healthMessage: '正在读取工作流状态' })
const runConfig = reactive({ model: '' })
const quickQuestions = computed(() => {
  if (!selectedWorkflow.value) return []
  const name = agentName(selectedWorkflow.value)
  const capabilities = selectedCapabilities.value.map(capabilityLabel)
  const prompts = [`请介绍「${name}」可以协助处理哪些任务？`]
  if (capabilities.some(item => item.includes('告警'))) prompts.push('当前有哪些高等级活动告警？')
  if (capabilities.some(item => item.includes('设备'))) prompts.push('请概览当前设备状态和异常设备。')
  if (capabilities.some(item => item.includes('知识'))) prompts.push('查找与当前消防巡检相关的处置知识。')
  if (prompts.length === 1) prompts.push(`请按「${name}」的职责给出今天的工作建议。`)
  return prompts.slice(0, 3)
})

const nonChatWorkflowIds = new Set(['alarm-handler', 'device-health-inspector', 'rule-drafter'])
const workflowItems = computed(() => (workflows.value.items || []).filter(item => item.enabled !== false && isChatWorkflow(item)))
const workflowOptions = computed(() => workflowItems.value.map(item => ({ value: agentKey(item), label: agentName(item) })))
const selectedWorkflow = computed(() => workflowItems.value.find(item => agentKey(item) === selectedWorkflowId.value))
const activeRun = computed(() => runs.value.find(run => run.status === 'running') || null)
const selectedRun = computed(() => runs.value.find(run => run.id === selectedRunKey.value) || null)
const activeHealthy = computed(() => workflows.value.healthy && !runtimeError.value && runtime.value.healthy)
const activeTone = computed(() => (!workflowItems.value.length ? 'info' : activeHealthy.value ? 'success' : 'danger'))
const healthMessage = computed(() => {
  if (workflowError.value || !workflows.value.healthy) return workflowError.value || workflows.value.healthMessage
  return runtimeError.value || runtime.value.healthMessage || '模型服务状态未知'
})
const isAdmin = computed(() => can('GET /api/v1/ai/workflows/admin'))
const selectedCapabilities = computed(() =>
  Array.isArray(selectedWorkflow.value?.capabilities) ? selectedWorkflow.value.capabilities : []
)

function capabilityLabel(item) {
  return capabilityName(item)
}


async function loadRuntime() {
  const requestSequence = ++runtimeRequestSequence
  runtimeLoading.value = true
  runtimeError.value = ''
  workflowError.value = ''
  try {
    const [providerResult, workflowResult] = await Promise.allSettled([apiAll('/api/v1/ai/providers'), apiAll('/api/v1/ai/workflows')])
    // A delete/create/update can start a newer refresh while this request is
    // still in flight. Never let the older response put a removed Agent back
    // into the workbench dropdown.
    if (requestSequence !== runtimeRequestSequence) return
    if (providerResult.status === 'fulfilled') {
      runtime.value = providerResult.value
    } else {
      runtimeError.value = providerResult.reason?.message || '模型服务状态读取失败'
    }
    if (workflowResult.status === 'fulfilled') {
      workflows.value = {
        items: Array.isArray(workflowResult.value?.items) ? workflowResult.value.items : [],
        healthy: Boolean(workflowResult.value?.healthy),
        healthMessage: workflowResult.value?.healthMessage || ''
      }
      if (!workflowItems.value.some(item => agentKey(item) === selectedWorkflowId.value))
        selectedWorkflowId.value = agentKey(workflowItems.value[0])
      applyWorkflowDefaults()
    } else {
      workflowError.value = workflowResult.reason?.message || '工作流列表读取失败'
    }
  } finally {
    if (requestSequence === runtimeRequestSequence) runtimeLoading.value = false
  }
}

function isChatWorkflow(item) {
  return !nonChatWorkflowIds.has(agentKey(item))
}

// 智能体增删改后刷新可选列表；新建的智能体直接选中。
async function agentsChanged(id) {
  await loadRuntime()
  if (id && workflowItems.value.some(item => agentKey(item) === id)) selectedWorkflowId.value = id
}

// 会话切换由 conversation 完成；这里只重置轨迹面板，输入框由对话面板清空。
watch(
  selectedWorkflowId,
  () => {
    selectedRunKey.value = ''
    traceVisible.value = false
    applyWorkflowDefaults()
  },
  { flush: 'sync' }
)

function applyWorkflowDefaults() {
  const workflow = selectedWorkflow.value
  runConfig.model = runtime.value.config?.model || runtime.value.active?.model || workflow?.defaultModel || ''
}

function send(textValue) {
  const text = String(textValue || '').trim()
  if (!text || sending.value) return
  chatPanel.value?.follow()
  const result = conversation.send(text, {
    workflowName: agentName(selectedWorkflow.value),
    model: runConfig.model || selectedWorkflow.value?.defaultModel || ''
  })
  if (runs.value[0]?.id) selectedRunKey.value = runs.value[0].id
  return result
}

function stop() {
  conversation.stop()
}
function retry(message) {
  if (!sending.value) send(message.prompt)
}
// 新对话不删除已保存的历史，之前的对话可在左侧列表中打开。
function newConversation() {
  conversation.clear()
  selectedRunKey.value = ''
  traceVisible.value = false
}
async function openConversation(id) {
  if (id === conversationId.value && runs.value.length > 0) {
    chatPanel.value?.follow()
    return
  }
  try {
    const result = await api(`/api/v1/ai/conversations/${encodeURIComponent(id)}`)
    conversation.openConversation(
      id,
      Array.isArray(result?.messages) ? result.messages : [],
      Array.isArray(result?.runs) ? result.runs : [],
      { workflowId: result?.conversation?.workflowId || selectedWorkflowId.value, workflowName: agentName(selectedWorkflow.value) }
    )
    selectedRunKey.value = ''
    traceVisible.value = false
    chatPanel.value?.follow()
  } catch (error) {
    UiMessage.error(error?.message || '历史对话读取失败')
  }
}
function conversationDeleted(id) {
  if (id === conversationId.value) newConversation()
}
const copyMessage = message => copyWithFeedback(message.text, '回答已复制', '浏览器不允许复制，请手动选择文本')
function openTrace(value) {
  selectedRunKey.value = value?.runKey || value?.id || ''
  traceVisible.value = true
}
function openLatestTrace() {
  const target = activeRun.value || runs.value[0]
  if (target) openTrace(target)
}
function editRuleDraft(message) {
  if (ruleDraftView(message).disabled) return
  emit('navigate', 'rules', { ruleDraft: message.ruleDraft, persisted: Boolean(message.ruleDraftPersisted) })
}

const HISTORY_WIDTH_KEY = 'iot:ai-history-width'
const DEFAULT_HISTORY_WIDTH = 250
const MIN_HISTORY_WIDTH = 180
const MAX_HISTORY_WIDTH = 520

function loadHistoryWidth() {
  try {
    const raw = Number(localStorage.getItem(HISTORY_WIDTH_KEY))
    if (Number.isFinite(raw) && raw >= MIN_HISTORY_WIDTH && raw <= MAX_HISTORY_WIDTH) return raw
  } catch {
    /* ignore storage errors */
  }
  return DEFAULT_HISTORY_WIDTH
}

const workbenchRef = ref(null)
const historyWidth = ref(loadHistoryWidth())
const resizing = ref(false)

function adjustedHistoryWidth(width, delta) {
  const containerWidth = workbenchRef.value?.clientWidth || 0
  const upper = containerWidth > 0 ? Math.min(MAX_HISTORY_WIDTH, Math.floor(containerWidth * 0.5)) : MAX_HISTORY_WIDTH
  const visibleWidth = Math.min(width, upper)
  return Math.max(MIN_HISTORY_WIDTH, Math.min(upper, Math.round(visibleWidth + delta)))
}

function saveHistoryWidth(value) {
  try {
    localStorage.setItem(HISTORY_WIDTH_KEY, String(value))
  } catch {
    /* ignore storage errors */
  }
}

let stopResizeListeners = null

function startResize(event) {
  if (event.button !== 0) return
  event.preventDefault()
  stopResizeListeners?.()
  const startX = event.clientX
  const startWidth = historyWidth.value
  const target = event.currentTarget
  resizing.value = true
  target?.setPointerCapture?.(event.pointerId)
  const onMove = e => {
    historyWidth.value = adjustedHistoryWidth(startWidth, e.clientX - startX)
  }
  const cleanup = () => {
    window.removeEventListener('pointermove', onMove)
    window.removeEventListener('pointerup', onUp)
    window.removeEventListener('pointercancel', onUp)
    if (stopResizeListeners === cleanup) stopResizeListeners = null
    resizing.value = false
  }
  const onUp = () => {
    cleanup()
    saveHistoryWidth(historyWidth.value)
  }
  stopResizeListeners = cleanup
  window.addEventListener('pointermove', onMove)
  window.addEventListener('pointerup', onUp)
  window.addEventListener('pointercancel', onUp)
}

function resetHistoryWidth() {
  historyWidth.value = DEFAULT_HISTORY_WIDTH
  saveHistoryWidth(DEFAULT_HISTORY_WIDTH)
}

function stepHistoryWidth(delta) {
  historyWidth.value = adjustedHistoryWidth(historyWidth.value, delta)
  saveHistoryWidth(historyWidth.value)
}

onMounted(() => {
  return Promise.all([loadRuntime(), refreshRuleDraftStatuses()])
})
// 离开页面只停止滚动、清理拖拽监听并保存记录，不中断正在生成的回答。
onBeforeUnmount(() => {
  stopResizeListeners?.()
  stopConversationUpdates()
  conversation.persist()
})
</script>

<template>
  <div class="ai-runtime" v-loading="runtimeLoading">
    <div class="runtime-status">
      <ui-tag :type="activeTone" size="small" effect="light">{{ selectedWorkflow ? 'AI 服务' : '未配置' }}</ui-tag
      ><strong>{{ providerLabel(runtime.config?.provider || runtime.active?.id) }}</strong
      ><span>{{ runConfig.model || '无活动模型' }}</span
      ><i :class="{ online: activeHealthy }" /><small>{{ healthMessage }}</small>
    </div>
    <div class="runtime-actions">
      <ui-radio-group v-if="isAdmin" v-model="view" size="small" class="segmented-choice-group" aria-label="页面内容"
        ><ui-radio-button value="chat">对话</ui-radio-button><ui-radio-button value="agents">智能体</ui-radio-button></ui-radio-group
      ><ui-button size="small" plain :loading="runtimeLoading" @click="loadRuntime">刷新状态</ui-button>
    </div>
  </div>
  <ui-alert v-if="runtimeError" class="runtime-warning" :title="runtimeError" type="warning" :closable="false" />

  <AgentManager v-if="view === 'agents'" @changed="agentsChanged" />
  <div
    v-else
    ref="workbenchRef"
    class="ai-workbench"
    :class="{ 'is-resizing': resizing }"
    :style="{ '--ai-history-width': `${historyWidth}px` }"
  >
    <ConversationList
      :workflow-id="selectedWorkflowId"
      :active-id="conversationId"
      :disabled="sending"
      :refresh-key="conversationsVersion"
      @open="openConversation"
      @new="newConversation"
      @deleted="conversationDeleted"
    />
    <div
      class="ai-splitter"
      role="separator"
      tabindex="0"
      aria-orientation="vertical"
      aria-label="拖拽调整历史会话与对话区宽度"
      title="拖拽调整宽度，双击恢复默认"
      @pointerdown="startResize"
      @dblclick="resetHistoryWidth"
      @keydown.left.prevent="stepHistoryWidth(-20)"
      @keydown.right.prevent="stepHistoryWidth(20)"
    />
    <ChatPanel
      ref="chatPanel"
      v-model:workflow-id="selectedWorkflowId"
      :workflows="workflowOptions"
      :messages="messages"
      :sending="sending"
      :quick-questions="quickQuestions"
      :workflow-error="workflowError"
      :runtime-loading="runtimeLoading"
      :has-runs="runs.length > 0"
      @send="send"
      @stop="stop"
      @retry="retry"
      @copy="copyMessage"
      @trace="openTrace"
      @trace-latest="openLatestTrace"
      @edit-rule-draft="editRuleDraft"
      @reload="loadRuntime"
    />
  </div>

  <AITraceDrawer v-model="traceVisible" :run="selectedRun" :active-run="activeRun" @select-run="openTrace" />
</template>

<style scoped>
.ai-runtime {
  flex: none;
  margin-bottom: 12px;
  padding: 9px 14px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px 16px;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius-lg);
  box-shadow: var(--shadow-xs);
}
.runtime-actions {
  display: flex;
  align-items: center;
  gap: 10px;
}
.runtime-status {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  color: var(--text-secondary);
  font-size: 13px;
}
.runtime-status strong {
  color: var(--primary-text);
  font-size: 13px;
}
.runtime-status small {
  color: var(--text-muted);
  font-size: 12px;
}
.runtime-status i {
  width: 7px;
  height: 7px;
  background: var(--danger);
  border-radius: 50%;
}
.runtime-status i.online {
  background: var(--success);
} /* 状态说明使用可读的前景色变量。 */

.runtime-warning {
  margin-top: 10px;
}
@media (max-width: 1120px) {
  .ai-runtime {
    gap: 10px;
    flex-wrap: wrap;
  }
  .runtime-status {
    white-space: normal;
    flex-wrap: wrap;
  }
}
@media (max-width: 640px) {
  .ai-runtime > div:first-child {
    display: none;
  }
  .ai-runtime {
    padding: 10px 12px;
    min-height: 0;
    align-items: flex-start;
    flex-direction: column;
  }
  .runtime-actions,
  .runtime-status {
    width: 100%;
    white-space: normal;
    flex-wrap: wrap;
  }
  .runtime-actions {
    align-items: flex-start;
  }
  .runtime-actions .ui-button:first-of-type {
    margin-left: auto;
  }
}

.ai-workbench {
  flex: 1;
  min-height: 0;
  overflow: hidden;
  display: grid;
  grid-template-rows: minmax(0, 1fr);
  grid-template-columns: min(var(--ai-history-width, 250px), 50%) 14px minmax(0, 1fr);
  align-items: stretch;
}
.ai-workbench.is-resizing {
  user-select: none;
  cursor: col-resize;
}
.ai-splitter {
  position: relative;
  display: flex;
  align-items: center;
  justify-content: center;
  cursor: col-resize;
  touch-action: none;
}
.ai-splitter::before {
  content: '';
  width: 3px;
  height: 44px;
  border-radius: 999px;
  background: var(--border-strong);
  transition:
    background-color 0.15s ease,
    height 0.15s ease;
}
.ai-splitter:hover::before,
.ai-splitter:focus-visible::before,
.ai-workbench.is-resizing .ai-splitter::before {
  height: 72px;
  background: var(--primary);
}
@media (max-width: 900px) {
  .ai-workbench {
    grid-template-columns: minmax(0, 1fr);
    grid-template-rows: max-content minmax(520px, 1fr);
    gap: 12px;
    overflow: auto;
  }
  .ai-splitter {
    display: none;
  }
  .ai-workbench > .conversation-list {
    max-height: 168px;
  }
}
</style>
