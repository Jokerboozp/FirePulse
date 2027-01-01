import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import test from 'node:test'
import vm from 'node:vm'
import { computed, effectScope, nextTick, reactive, ref, watch } from 'vue'
import { errorMessage, formatLabel, providerLabel, statusLabel, toolName, transportLabel } from '../src/presentation.js'
import { uploadWithProgress } from '../src/transfer.ts'
import { parseDeviceRows } from '../src/onboardingPlan.js'
import { consumeSSE } from '../src/sse.ts'
import { createClientId } from '../src/clientId.js'
import { clearAIHistory, loadAIHistory } from '../src/aiHistory.js'
import { resetAIConversation, useAIConversation } from '../src/aiConversation.ts'
import { setupScript } from './helpers/vue.mjs'
import { loadAllPages } from '../src/listPagination.js'

const root = new URL('..', import.meta.url)

test('已取消上传在创建网络请求前结束', async () => {
  await assert.rejects(uploadWithProgress('/upload', new FormData(), undefined, AbortSignal.abort()), { name: 'AbortError' })
})

test('批量接入空站号沿用默认值，显式零不被覆盖', () => {
  const rows = parseDeviceRows('a,A,,host,502,\nb,B,,host,502,0', 'poll')
  assert.deepEqual(rows.map(row => row.connection.unitId), [1, 0])
})

test('alarm levels normalize lowercase and missing values', async () => {
  const labels = await import('../src/labels.js')
  assert.equal(labels.alarmLevel('CRITICAL'), '紧急')
  assert.equal(labels.alarmLevel('high'), '高')
  assert.equal(labels.alarmLevel(''), '未设置')
})

test('realtime alarms, fault events and quiet settings stay tenant scoped', async () => {
  const alerts = await import('../src/globalAlert.js')

  const raised = alerts.parseRealtimeAlert(
    '/iot/alarm/raised/city-1/district-1/building-1/smoke/device-1',
    JSON.stringify({
      alarmId: 'alarm-1',
      triggerId: 'message-1',
      deviceId: 'device-1',
      deviceName: '东区烟感',
      alarmType: 'FIRE_RISK',
      alarmLevel: 'CRITICAL',
      source: 'device',
      lastTriggeredAt: 1760000000000
    })
  )
  assert.equal(raised.kind, 'alarm')
  assert.equal(raised.alarmId, 'alarm-1')
  assert.equal(raised.deviceName, '东区烟感')
  assert.equal(raised.detail, '检测到设备异常报警，请及时处理。')
  assert.deepEqual(alerts.alertKeys(raised), ['alarm-1'])
  assert.equal(
    alerts.parseRealtimeAlert('/iot/parsed/tenant-a/product-a/device-1/ALARM_REPORT', {
      messageId: 'message-1',
      messageType: 'ALARM_REPORT',
      deviceId: 'device-1'
    }),
    null
  ) /* 正式告警由 raised 事件通知，解析消息不再重复弹窗。 */

  const fault = alerts.parseRealtimeAlert('/iot/parsed/tenant-a/product-a/device-1/EVENT_REPORT', {
    messageId: 'message-fault',
    rawMessageId: 'raw-message-fault',
    messageType: 'EVENT_REPORT',
    deviceId: 'device-1',
    event: { type: 'FAULT', description: '主电源故障' }
  })
  assert.equal(fault.kind, 'fault')
  assert.equal(fault.messageId, 'raw-message-fault')
  assert.equal(fault.alarmType, 'DEVICE_FAULT')
  assert.equal(fault.detail, '主电源故障')
  // 事件未带等级时不替它标成“高”。
  assert.equal(fault.alarmLevel, '')
  assert.equal(fault.alarmLevelLabel, '未标注')
  assert.equal(
    alerts.parseRealtimeAlert('/iot/parsed/tenant-a/product-a/device-1/EVENT_REPORT', {
      messageType: 'EVENT_REPORT',
      event: { type: 'HEARTBEAT' }
    }),
    null
  )

  const values = new Map()
  const storage = { getItem: key => values.get(key) ?? null, setItem: (key, value) => values.set(key, value) }
  const saved = alerts.saveAlertSettings(
    storage,
    { tenant: 'tenant-a', user: 'operator' },
    { popupEnabled: false, soundEnabled: false, quietStart: '22:00', quietEnd: '07:00' }
  )
  assert.equal(alerts.loadAlertSettings(storage, { tenant: 'tenant-a', user: 'operator' }).popupEnabled, false)
  assert.equal(alerts.loadAlertSettings(storage, { tenant: 'tenant-b', user: 'operator' }).popupEnabled, true)
  assert.equal(alerts.isWithinQuietHours(new Date(2026, 0, 1, 23, 30), saved), true)
  assert.equal(alerts.isWithinQuietHours(new Date(2026, 0, 1, 12, 0), saved), false)
})

test('AI answers render safe Markdown in chat and health inspection', async () => {
  const markdown = await import('../src/markdown.js')
  const html = markdown.renderMarkdown('# 标题\n\n- **重点**\n\n`code`')
  assert.match(html, /<h1>标题<\/h1>/)
  assert.match(html, /<ul>[\s\S]*<strong>重点<\/strong>[\s\S]*<\/ul>/)
  assert.match(html, /<code>code<\/code>/)
  // 深层嵌套引用会停止递归，剩余内容保留为转义文本。
  const nested = markdown.renderMarkdown('>'.repeat(5000) + ' <b>深层</b>')
  assert.equal((nested.match(/<blockquote>/g) || []).length, 33)
  assert.match(nested, /&lt;b&gt;深层&lt;\/b&gt;/)
  const unsafeHtml = markdown.renderMarkdown('<script>alert(1)</script>')
  assert.match(unsafeHtml, /&lt;script&gt;alert\(1\)&lt;\/script&gt;/)
  assert.doesNotMatch(unsafeHtml, /<script>/)
  // 仅 http(s) 与 mailto 链接会渲染为超链接，且引号无法逃逸出 href 属性。
  for (const source of ['[x](javascript:alert(1))', '[x](data:text/html,<b>)', '| a |\n| --- |\n| [y](javascript:1) |'])
    assert.doesNotMatch(markdown.renderMarkdown(source), /<a /)
  assert.doesNotMatch(markdown.renderMarkdown('[a](https://x.com/"onmouseover="alert(1))'), /href="[^"]*"onmouseover/)
  assert.doesNotMatch(markdown.renderMarkdown('<img src=x onerror=alert(1)>'), /<img/)
  // 普通文本无法伪造内部占位符来复制其他链接。
  assert.equal(markdown.renderMarkdown('a \u00000\u0000 b [l](https://e.com)').match(/<a /g).length, 1)
})

test('health inspection report survives menu-driven view recreation and stays tenant scoped', async () => {
  const { HEALTH_INSPECTION_STORAGE_PREFIX, healthInspectionStorageKey, saveHealthInspection, loadHealthInspection } =
    await import('../src/healthInspectionState.js')
  const values = new Map()
  const storage = {
    getItem: key => values.get(key) ?? null,
    setItem: (key, value) => values.set(key, value),
    removeItem: key => values.delete(key)
  }
  const session = { tenant: 'tenant-a', user: 'alice' }
  const report = {
    generatedAt: 1760000000000,
    summary: '巡检完成',
    counts: { total: 3, healthy: 2 },
    items: [],
    aiAdvice: '需要复核一台设备。'
  }
  assert.equal(saveHealthInspection(storage, session, report), true)
  assert.ok([...values.keys()][0].startsWith(HEALTH_INSPECTION_STORAGE_PREFIX))
  assert.deepEqual(loadHealthInspection(storage, session), report)
  assert.equal(loadHealthInspection(storage, { tenant: 'tenant-b', user: 'alice' }), null)
  assert.equal(loadHealthInspection(storage, { tenant: 'tenant-a', user: 'bob' }), null)
  values.set(healthInspectionStorageKey(session), '{invalid')
  assert.equal(loadHealthInspection(storage, session), null)
  assert.equal(values.has(healthInspectionStorageKey(session)), false)
})

test('AI history keeps the latest messages when the browser storage is full', async () => {
  const { loadAIHistory, saveAIHistory } = await import('../src/aiHistory.js')
  const values = new Map()
  let limit = 2000
  const storage = {
    getItem: key => values.get(key) ?? null,
    setItem: (key, value) => {
      if (value.length > limit) throw new DOMException('quota', 'QuotaExceededError')
      values.set(key, value)
    },
    removeItem: key => values.delete(key)
  }
  const session = { tenant: 't', user: 'u' }
  const messages = Array.from({ length: 30 }, (_, i) => ({ id: `m${i}`, role: 'user', status: 'succeeded', text: `第 ${i} 条` }))
  const runs = [{ id: 'r1', status: 'succeeded', events: Array.from({ length: 50 }, (_, i) => ({ id: `e${i}`, detail: 'x'.repeat(40) })) }]
  assert.equal(saveAIHistory(storage, session, { conversationId: 'c', selectedWorkflowId: 'w', messages, runs }), 'reduced')
  const kept = loadAIHistory(storage, session)
  assert.equal(kept.messages.length, 10)
  assert.equal(kept.messages.at(-1).text, '第 29 条')
  assert.deepEqual(kept.runs, [])
  limit = 10
  assert.equal(saveAIHistory(storage, session, { conversationId: 'c', selectedWorkflowId: 'w', messages, runs }), 'failed')
})

test('AI conversation history survives view recreation and stays tenant scoped', async () => {
  const { AI_HISTORY_STORAGE_PREFIX, loadAIHistory, saveAIHistory } = await import('../src/aiHistory.js')
  const values = new Map()
  const storage = {
    getItem: key => values.get(key) ?? null,
    setItem: (key, value) => values.set(key, value),
    removeItem: key => values.delete(key)
  }
  const session = { tenant: 'tenant-a', user: 'alice' }
  assert.equal(
    saveAIHistory(storage, session, {
      conversationId: 'conversation-1',
      selectedWorkflowId: 'ops-assistant',
      messages: [
        { id: 'm1', role: 'user', status: 'succeeded', text: '温度超过 80' },
        { id: 'm2', role: 'assistant', status: 'streaming', text: '' }
      ],
      runs: [{ id: 'r1', status: 'running' }]
    }),
    'saved'
  )
  assert.ok([...values.keys()][0].startsWith(AI_HISTORY_STORAGE_PREFIX))
  const restored = loadAIHistory(storage, session, 123456)
  assert.equal(restored.conversationId, 'conversation-1')
  assert.equal(restored.messages[0].text, '温度超过 80')
  assert.equal(restored.messages[1].status, 'canceled')
  assert.equal(restored.runs[0].status, 'canceled')
  assert.equal(restored.runs[0].finishedAt, 123456)
  assert.equal(loadAIHistory(storage, { tenant: 'tenant-b', user: 'alice' }), null)
})

test('AI conversations are isolated by workflow and legacy history stays readable', async () => {
  const { loadAIHistory, saveAIHistory } = await import('../src/aiHistory.js')
  const storage = memoryStorage()
  const session = { tenant: 'tenant-a', user: 'alice' }
  const state = (workflow, text) => ({
    conversationId: `conversation-${workflow}`,
    selectedWorkflowId: workflow,
    messages: [{ id: workflow, role: 'user', status: 'succeeded', text }],
    runs: []
  })
  saveAIHistory(storage, session, state('workflow-a', 'A 的对话'), 'workflow-a')
  saveAIHistory(storage, session, state('workflow-b', 'B 的对话'), 'workflow-b')
  assert.equal(loadAIHistory(storage, session, Date.now(), 'workflow-a').messages[0].text, 'A 的对话')
  assert.equal(loadAIHistory(storage, session, Date.now(), 'workflow-b').messages[0].text, 'B 的对话')
  assert.equal(loadAIHistory(storage, session, Date.now(), 'workflow-c'), null)
})

test('opening a saved AI conversation restores its turns and keeps failed answers retryable', t => {
  t.after(resetAIConversation)
  const conversation = useAIConversation(
    { tenant: 'tenant-a', user: 'alice' },
    { storage: memoryStorage(), stream: manualAIStream().stream }
  )
  conversation.openConversation(
    'saved-1',
    [
      { seq: 1, role: 'user', text: '一号楼告警', status: 'SUCCEEDED', createdAt: 1000 },
      { seq: 2, role: 'assistant', text: '共 2 条', status: 'SUCCEEDED', runId: 'run-1', createdAt: 2000 },
      { seq: 3, role: 'user', text: '继续分析', status: 'TIMEOUT', createdAt: 3000 },
      { seq: 4, role: 'assistant', text: '', status: 'TIMEOUT', runId: 'run-2', createdAt: 4000 }
    ],
    [
      {
        runId: 'run-1',
        workflowId: 'ops-assistant',
        model: 'deepseek-flash',
        promptVersion: 'chat-v1@1.0.0',
        toolCalls: 2,
        durationMs: 1250,
        usageReported: true,
        usage: { inputTokens: 100, outputTokens: 40 },
        status: 'SUCCEEDED',
        startedAt: 1100,
        finishedAt: 2350
      }
    ]
  )
  const messages = conversation.messages.value
  assert.equal(conversation.conversationId.value, 'saved-1')
  assert.deepEqual(
    messages.map(item => [item.role, item.status]),
    [
      ['user', 'succeeded'],
      ['assistant', 'succeeded'],
      ['user', 'failed'],
      ['assistant', 'failed']
    ]
  )
  assert.equal(messages[1].prompt, '一号楼告警')
  assert.equal(messages[3].prompt, '继续分析')
  assert.ok(messages[3].error)
  assert.equal(conversation.runs.value.length, 2)
  assert.equal(messages[1].runKey, conversation.runs.value[1].id)
  assert.equal(conversation.runs.value[1].model, 'deepseek-flash')
  assert.equal(conversation.runs.value[1].durationMs, 1250)
  assert.equal(conversation.runs.value[0].runId, 'run-2')
  conversation.openConversation('saved-2', [])
  assert.equal(conversation.messages.value[0].id, 'welcome')
  assert.equal(conversation.runs.value.length, 0)
})

function memoryStorage() {
  const values = new Map()
  return { getItem: key => values.get(key) ?? null, setItem: (key, value) => values.set(key, value), removeItem: key => values.delete(key) }
}

// 每次调用代表一条浏览器 AI 流；由测试手动推送 SSE 事件。
function manualAIStream() {
  const calls = []
  const stream = (_path, options, onEvent) =>
    new Promise((resolve, reject) => {
      options.signal.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')), { once: true })
      calls.push({ body: JSON.parse(options.body), signal: options.signal, emit: onEvent, finish: resolve })
    })
  return { stream, calls }
}

// 在类组件的 effect 作用域与生命周期钩子中运行真实的 AiView setup 代码。
const aiViewSetup = setupScript(new URL('../src/views/AiView.vue', import.meta.url))
const aiViewApi = async path =>
  path.startsWith('/api/v1/ai/workflows') ? { items: [{ id: 'ops-assistant', name: '运维助手', enabled: true }], healthy: true } : {}
function mountAiView(identity, storage, stream) {
  const hooks = { mounted: [], beforeUnmount: [] }
  const scope = effectScope()
  const context = vm.createContext({
    computed,
    nextTick,
    reactive,
    ref,
    watch,
    useAIConversation,
    session: identity,
    localStorage: storage,
    apiStream: stream,
    onMounted: fn => hooks.mounted.push(fn),
    onBeforeUnmount: fn => hooks.beforeUnmount.push(fn),
    defineEmits: () => () => {},
    can: () => true,
    providerLabel,
    capabilityName: value => value,
    reconcileRuleDraftMessages: () => 0,
    UiMessage: { info() {}, success() {}, warning() {}, error() {} },
    UiMessageBox: { confirm: async () => {} },
    api: aiViewApi,
    apiAll: (path, options) => loadAllPages(aiViewApi, path, options),
    requestAnimationFrame: callback => {
      callback()
      return 0
    },
    cancelAnimationFrame: () => {}
  })
  const view = scope.run(() => vm.runInContext(`${aiViewSetup}\n;({ send, messages, sending })`, context))
  return {
    view,
    mount: () => Promise.all(hooks.mounted.map(fn => fn())),
    unmount: () => {
      hooks.beforeUnmount.forEach(fn => fn())
      scope.stop()
    }
  }
}

test('AI answers keep streaming after leaving the assistant page and show on return', async t => {
  t.after(resetAIConversation)
  const storage = memoryStorage()
  const identity = { tenant: 'tenant-a', user: 'alice', accessVersion: 'v1' }
  const { stream, calls } = manualAIStream()
  const page = mountAiView(identity, storage, stream)
  await page.mount()
  const answer = page.view.send('当前有哪些告警？')
  const [request] = calls
  assert.equal(request.body.workflowId, 'ops-assistant')
  request.emit({ type: 'run.started', runId: 'run-1' })
  request.emit({ type: 'text.delta', delta: '共有 ' })
  page.unmount()
  assert.equal(request.signal.aborted, false)

  const running = mountAiView(identity, storage, stream)
  await running.mount()
  assert.equal(running.view.sending.value, true)
  assert.equal(running.view.messages.value.at(-1).status, 'streaming')
  running.unmount()
  request.emit({ type: 'text.delta', delta: '2 条活动告警。' })
  request.emit({ type: 'run.completed' })
  request.finish()
  await answer
  await new Promise(resolve => setTimeout(resolve, 200))
  assert.equal(loadAIHistory(storage, identity, Date.now(), 'ops-assistant').messages.at(-1).text, '共有 2 条活动告警。')

  const returned = mountAiView(identity, storage, stream)
  await returned.mount()
  assert.equal(returned.view.sending.value, false)
  assert.equal(returned.view.messages.value.at(-1).status, 'succeeded')
  assert.equal(returned.view.messages.value.at(-1).text, '共有 2 条活动告警。')
  assert.equal(request.signal.aborted, false)
  returned.unmount()
})

test('knowledge prefetch sources are kept on the tool card', async t => {
  t.after(resetAIConversation)
  const { stream, calls } = manualAIStream()
  const conversation = useAIConversation({ tenant: 'tenant-a', user: 'alice', accessVersion: 'v1' }, { storage: memoryStorage(), stream })
  conversation.selectedWorkflowId.value = 'ops-assistant'
  const answer = conversation.send('烟感告警怎么处置？', { workflowName: '运维助手' })
  const [request] = calls
  request.emit({ type: 'tool.started', callId: 'prefetch', tool: 'query_knowledge_base' })
  request.emit({
    type: 'tool.completed',
    callId: 'prefetch',
    tool: 'query_knowledge_base',
    success: true,
    data: { outputSummary: '召回 1 条绑定知识', sources: [{ documentId: 'doc-1', filename: '烟感手册.pdf', chunkIndex: 2, score: 0.83 }] }
  })
  request.emit({ type: 'run.completed' })
  request.finish()
  await answer
  assert.deepEqual(conversation.messages.value.at(-1).tools[0].sources, [{ filename: '烟感手册.pdf', chunkIndex: 2, score: 0.83 }])
})

test('AI background runs stop when authorization changes or the user logs out', async t => {
  t.after(resetAIConversation)
  const storage = memoryStorage()
  const alice = { tenant: 'tenant-a', user: 'alice', accessVersion: 'v1' }
  const { stream, calls } = manualAIStream()
  const first = useAIConversation(alice, { storage, stream })
  first.selectedWorkflowId.value = 'ops-assistant'
  const firstRun = first.send('设备 B 的告警')
  calls[0].emit({ type: 'text.delta', delta: '设备 B 有 1 条告警' })
  const narrowed = useAIConversation({ ...alice, accessVersion: 'v2' }, { storage, stream })
  assert.notEqual(narrowed, first)
  assert.equal(calls[0].signal.aborted, true)
  await firstRun
  assert.deepEqual(
    narrowed.messages.value.map(message => message.id),
    ['welcome']
  )

  narrowed.selectedWorkflowId.value = 'ops-assistant'
  const secondRun = narrowed.send('当前告警')
  resetAIConversation()
  assert.equal(calls[1].signal.aborted, true)
  await secondRun
  const restored = useAIConversation(alice, { storage, stream })
  assert.equal(restored.messages.value.at(-1).status, 'canceled')
  assert.equal(restored.messages.value.at(-1).text, '设备 B 有 1 条告警')
})

test('AI rule draft cards reconcile persisted snapshots with current rule state', async () => {
  const { reconcileRuleDraftMessages } = await import('../src/ruleDraftStatus.js')
  const messages = [
    { id: 'assistant-1', ruleDraftPersisted: true, ruleDraftState: 'draft', ruleDraft: { id: 'rule-1', name: '旧名称', enabled: false } }
  ]
  assert.equal(reconcileRuleDraftMessages(messages, [{ id: 'rule-1', name: '已启用规则', enabled: true, version: 2 }]), 1)
  assert.equal(messages[0].ruleDraftState, 'enabled')
  assert.equal(messages[0].ruleDraft.enabled, true)
  assert.equal(messages[0].ruleDraft.name, '已启用规则')
  reconcileRuleDraftMessages(messages, [])
  assert.equal(messages[0].ruleDraftState, 'missing')
})

test('reverse proxy preserves backend routes and unbuffered AI streaming', async () => {
  const nginx = await readFile(new URL('nginx.conf', root), 'utf8')
  for (const route of ['/api/', '/health/', '/mcp']) assert.ok(nginx.includes(route), `nginx is missing ${route}`)
  assert.ok(nginx.includes('server ${IOT_API_UPSTREAM} resolve;'))
  assert.ok(nginx.includes('proxy_pass http://firepulse_api;'))
  const stream = nginx.match(/location \/api\/v1\/cameras\/stream\/\s*\{([^}]*)\}/)?.[1] ?? ''
  assert.match(stream, /proxy_set_header\s+Host\s+\$http_host;/, 'WS-FLV 同源校验需要保留浏览器访问端口')
  assert.match(stream, /proxy_set_header\s+Upgrade\s+\$http_upgrade;/)
  const dockerfile = await readFile(new URL('Dockerfile', root), 'utf8')
  assert.match(dockerfile, /ENV IOT_API_UPSTREAM=platform-api:8081/)
  assert.match(
    nginx,
    /location = \/api\/v1\/ai\/chat\/stream\s*\{[\s\S]*?proxy_buffering off;[\s\S]*?proxy_cache off;[\s\S]*?gzip off;[\s\S]*?proxy_read_timeout 3600s;[\s\S]*?proxy_set_header Connection "";/
  )
  assert.doesNotMatch(nginx, /IOT_VIDEO_PREVIEW_CSP_SOURCES/)
  assert.doesNotMatch(nginx, /connect-src[^;]*\bhttp:\s+https:/)
})

test('component alarm popup identifies the actual part and location', async () => {
  const { parseRealtimeAlert, alertKeys } = await import('../src/globalAlert.js')
  const alert = parseRealtimeAlert('/iot/alarm/raised/c/d/b/fire/controller', {
    alarmId: 'component-alarm',
    triggerId: 'shared-report',
    deviceId: 'controller',
    deviceName: '消防控制器',
    alarmType: 'FIRE',
    componentId: 'loop-1/node-7',
    componentName: '烟感探测器',
    componentLocation: '二楼走廊'
  })
  assert.equal(alert.deviceName, '消防控制器')
  assert.equal(alert.detail, '烟感探测器 · 二楼走廊 · 火灾告警')
  assert.deepEqual(alertKeys(alert), ['component-alarm'])
  assert.equal(
    parseRealtimeAlert('/iot/parsed/t/p/d/ALARM_REPORT', {
      messageType: 'ALARM_REPORT',
      event: { components: [{ id: 'a' }, { id: 'b' }] }
    }),
    null
  )
})

test('global alert popup keeps distinct formal alarms sharing triggerId', async () => {
  const alerts = await import('../src/globalAlert.js')
  const code = setupScript(new URL('../src/components/GlobalAlertPopup.vue', import.meta.url))
  const ctx = {
    computed,
    defineAsyncComponent: fn => fn,
    onBeforeUnmount() {},
    onMounted() {},
    reactive,
    ref,
    ...alerts,
    session: { tenant: 't', user: 'u' },
    defineEmits: () => () => {},
    defineExpose() {},
    window: { localStorage: { getItem: () => JSON.stringify({ soundEnabled: false, popupEnabled: true }) } }
  }
  const { handleRealtime, popupAlerts } = vm.runInNewContext(`${code}\n;({ handleRealtime, popupAlerts })`, ctx)
  handleRealtime({
    detail: {
      topic: '/iot/alarm/raised/t',
      payload: { alarmId: 'a1', triggerId: 'msg_r1', alarmLevel: 'MEDIUM', deviceId: 'd', status: 'ACTIVE', alarmType: 'DEVICE_FAULT' }
    }
  })
  handleRealtime({
    detail: {
      topic: '/iot/alarm/raised/t',
      payload: { alarmId: 'a2', triggerId: 'msg_r1', alarmLevel: 'CRITICAL', deviceId: 'd', status: 'ACTIVE', alarmType: 'FIRE' }
    }
  })
  assert.deepEqual(
    Array.from(popupAlerts.value, item => `${item.alarmId}:${item.alarmLevel}`),
    ['a2:CRITICAL', 'a1:MEDIUM']
  )
  // 同一设备离线 -> 恢复 -> 再次离线时，新离线告警仍应弹窗提示。
  handleRealtime({
    detail: {
      topic: '/iot/alarm/raised/t',
      payload: { alarmId: 'a3', triggerId: 'offline_dev', alarmLevel: 'MEDIUM', deviceId: 'dev', status: 'ACTIVE', alarmType: 'DEVICE_OFFLINE' }
    }
  })
  handleRealtime({
    detail: {
      topic: '/iot/alarm/recovered/t',
      payload: { alarmId: 'a3', triggerId: 'offline_dev', deviceId: 'dev', status: 'RECOVERED', alarmType: 'DEVICE_OFFLINE' }
    }
  })
  handleRealtime({
    detail: {
      topic: '/iot/alarm/raised/t',
      payload: { alarmId: 'a4', triggerId: 'offline_dev', alarmLevel: 'MEDIUM', deviceId: 'dev', status: 'ACTIVE', alarmType: 'DEVICE_OFFLINE' }
    }
  })
  assert.equal(popupAlerts.value[0].alarmId, 'a4')
})

test('AI history cannot restore data from a previous authorization scope', async () => {
  const { loadAIHistory, saveAIHistory } = await import('../src/aiHistory.js')
  const storage = memoryStorage()
  const identity = { tenant: 'tenant-a', user: 'alice' }
  const previous = { ...identity, accessVersion: 'all-devices' }
  const current = { ...identity, accessVersion: 'device-a-only' }
  const state = { conversationId: 'old', messages: [{ text: '设备 B 的告警', status: 'succeeded' }], runs: [] }
  for (const workflow of ['', 'ops-assistant']) {
    saveAIHistory(storage, identity, state, workflow)
    assert.equal(loadAIHistory(storage, current, Date.now(), workflow), null)
    saveAIHistory(storage, previous, state, workflow)
    assert.equal(loadAIHistory(storage, current, Date.now(), workflow), null)
    assert.equal(loadAIHistory(storage, previous, Date.now(), workflow).conversationId, 'old')
  }
})

// 与浏览器 localStorage 一样支持 length / key(index) 枚举。
function enumerableStorage() {
  const values = new Map()
  return {
    get length() {
      return values.size
    },
    key: index => [...values.keys()][index] ?? null,
    getItem: key => values.get(key) ?? null,
    setItem: (key, value) => values.set(key, String(value)),
    removeItem: key => values.delete(key),
    keys: () => [...values.keys()]
  }
}

test('AI history from an older access version is removed instead of left behind', async () => {
  const { loadAIHistory, saveAIHistory } = await import('../src/aiHistory.js')
  const storage = enumerableStorage()
  const state = { conversationId: 'old', messages: [{ text: '设备 B 的告警', status: 'succeeded' }], runs: [] }
  const previous = { tenant: 'tenant-a', user: 'alice', accessVersion: 'v1' }
  const current = { tenant: 'tenant-a', user: 'alice', accessVersion: 'v2' }
  saveAIHistory(storage, previous, state)
  saveAIHistory(storage, previous, state, 'ops-assistant')
  saveAIHistory(storage, { tenant: 'tenant-a', user: 'alice' }, state)
  saveAIHistory(storage, { tenant: 'tenant-a', user: 'alice2', accessVersion: 'v1' }, state)
  saveAIHistory(storage, { tenant: 'tenant-b', user: 'alice', accessVersion: 'v1' }, state)
  saveAIHistory(storage, current, { ...state, conversationId: 'current' }, 'ops-assistant')
  assert.equal(loadAIHistory(storage, current), null)
  const left = storage.keys()
  assert.equal(left.filter(key => key.includes(':tenant-a:alice:')).length, 1, '旧版本与无版本记录须被清除')
  assert.equal(loadAIHistory(storage, current, Date.now(), 'ops-assistant').conversationId, 'current')
  assert.ok(
    left.some(key => key.includes(':tenant-a:alice2:')),
    '其他用户的历史不受影响'
  )
  assert.ok(
    left.some(key => key.includes(':tenant-b:alice:')),
    '其他租户的历史不受影响'
  )
})

test('clearing AI history removes every version and workflow for the current tenant and user only', async () => {
  const { clearAIHistory, loadAIHistory, saveAIHistory } = await import('../src/aiHistory.js')
  const storage = enumerableStorage()
  const state = { conversationId: 'c', messages: [], runs: [] }
  const identity = { tenant: 'tenant-a', user: 'alice', accessVersion: 'v2' }
  saveAIHistory(storage, identity, state)
  saveAIHistory(storage, identity, state, 'ops-assistant')
  saveAIHistory(storage, { ...identity, accessVersion: 'v1' }, state)
  saveAIHistory(storage, { tenant: 'tenant-a', user: 'bob', accessVersion: 'v2' }, state)
  assert.equal(clearAIHistory(storage, identity), 3)
  assert.equal(loadAIHistory(storage, identity), null)
  assert.equal(loadAIHistory(storage, { tenant: 'tenant-a', user: 'bob', accessVersion: 'v2' }).conversationId, 'c')
  assert.equal(clearAIHistory(storage, {}), 0, '身份不完整时不清除任何内容')
})

test('display names handle canonical and lowercase wire values without mutating data', () => {
  const data = { transport: 'MQTT', format: 'json', status: 'INDEXED' }
  assert.equal(transportLabel(data.transport), 'MQTT')
  assert.equal(transportLabel('iot-standard'), '标准设备接入')
  assert.equal(transportLabel('tcp'), 'TCP')
  assert.equal(transportLabel('MQTT_HTTP'), 'MQTT / HTTP')
  assert.equal(formatLabel(data.format), 'JSON')
  assert.equal(statusLabel(data.status), '已建立索引')
  assert.equal(statusLabel('indexed'), '已建立索引')
  assert.equal(statusLabel('new-backend-status'), '未知状态')
  assert.equal(statusLabel(null), '未知状态')
  assert.equal(statusLabel('待人工复核'), '待人工复核')
  assert.deepEqual(data, { transport: 'MQTT', format: 'json', status: 'INDEXED' })
  assert.equal(toolName('mcp__iot__query_alarm_list'), '查询告警')
})

test('errors give actionable Chinese feedback for network, permission and format failures', () => {
  assert.equal(errorMessage(new TypeError('Failed to fetch')), '无法连接服务，请检查网络后重试')
  assert.equal(errorMessage({ status: 403, message: 'forbidden' }), '当前账户没有操作权限')
  assert.equal(errorMessage({ status: 401, message: 'invalid credentials' }), '身份验证失败，请检查账户信息或重新登录')
  assert.match(errorMessage(new Error('relation would create a cycle')), /循环/)
  assert.match(errorMessage(new Error('local connection credential reference was not found')), /未找到现场连接凭据/)
  assert.equal(errorMessage(new SyntaxError('Unexpected token')), '数据格式不正确，请检查括号、引号和字段值')
  assert.equal(errorMessage({ message: '设备名称不能为空' }), '设备名称不能为空')
  assert.equal(errorMessage({ status: 502 }), '服务暂时不可用，请稍后重试')
})

function byteStream(text, chunkSize = 1) {
  const bytes = new TextEncoder().encode(text)
  return new ReadableStream({
    start(controller) {
      for (let offset = 0; offset < bytes.length; offset += chunkSize) controller.enqueue(bytes.slice(offset, offset + chunkSize))
      controller.close()
    }
  })
}

test('SSE parser supports event fields, JSON event types, CRLF and split UTF-8 bytes', async () => {
  const source = [
    'event: run.started\r\nid: evt-1\r\ndata: {"runId":"run-1","conversationId":"conversation-1"}\r\n\r\n',
    'data: {"type":"text.delta","delta":"你好"}\n\n',
    'event: tool.started\ndata: {"toolCallId":"tool-1","toolName":"alarm.query","inputSummary":"高等级告警"}\n\n',
    'event: tool.completed\ndata: {"toolCallId":"tool-1","success":true,"outputSummary":"2 条"}\n\n',
    'event: run.completed\ndata: {"durationMs":\n',
    'data: 42}\n\n'
  ].join('')
  const events = []
  await consumeSSE(byteStream(source), event => events.push(event))

  assert.deepEqual(
    events.map(event => event.type),
    ['run.started', 'text.delta', 'tool.started', 'tool.completed', 'run.completed']
  )
  assert.equal(events[0].eventId, 'evt-1')
  assert.equal(events[1].delta, '你好')
  assert.equal(events[4].durationMs, 42)
})

test('SSE parser ignores a legacy DONE marker in favor of explicit terminal events', async () => {
  const events = []
  await consumeSSE(byteStream('data: [DONE]\n\n', 3), event => events.push(event))
  assert.deepEqual(events, [])
})

test('SSE parser rejects non-JSON event payloads without exposing their contents', async () => {
  await assert.rejects(
    consumeSSE(byteStream('event: run.failed\ndata: definitely-not-json\n\n', 5)),
    error => error.code === 'AI_STREAM_INVALID_EVENT' && !error.message.includes('definitely-not-json')
  )
})

test('HTTP fallback preserves UUID v4 version and variant using random bytes', () => {
  let calls = 0
  const provider = {
    getRandomValues(bytes) {
      calls++
      return bytes.fill(255)
    }
  }
  assert.equal(createClientId(provider), 'ffffffff-ffff-4fff-bfff-ffffffffffff')
  assert.equal(calls, 1)
  const ids = new Set(Array.from({ length: 100 }, () => createClientId({ getRandomValues: bytes => crypto.getRandomValues(bytes) })))
  assert.equal(ids.size, 100)
  for (const id of ids) assert.match(id, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/)
})

test('HTTPS keeps the browser native UUID implementation', () => {
  assert.equal(
    createClientId({
      randomUUID() {
        return 'native-id'
      },
      getRandomValues() {
        throw Error('unexpected fallback')
      }
    }),
    'native-id'
  )
})

test('logout-style resetAIConversation({ persist: false }) clears timer and skips re-persisting cleared AI history', async t => {
  t.after(resetAIConversation)
  const storage = enumerableStorage()
  const alice = { tenant: 'tenant-a', user: 'alice', accessVersion: 'v1' }
  const { stream, calls } = manualAIStream()
  const conv = useAIConversation(alice, { storage, stream })
  conv.selectedWorkflowId.value = 'ops-assistant'
  const run = conv.send('正在提问')
  calls[0].emit({ type: 'text.delta', delta: '部分输出' })

  resetAIConversation({ persist: false })
  clearAIHistory(storage, alice)
  await run
  // 等待超过 schedulePersist 防抖时间（150ms），确认已销毁的定时器不会再触发。
  await new Promise(resolve => setTimeout(resolve, 200))
  assert.equal(loadAIHistory(storage, alice), null)
})

test('healthInspectionState scopes by accessVersion and clearHealthInspection wipes user keys only', async () => {
  const { healthInspectionStorageKey, saveHealthInspection, loadHealthInspection, clearHealthInspection } =
    await import('../src/healthInspectionState.js')
  const storage = enumerableStorage()
  const v1 = { tenant: 't1', user: 'alice', accessVersion: 'v1' }
  const v2 = { tenant: 't1', user: 'alice', accessVersion: 'v2' }
  const bob = { tenant: 't1', user: 'bob', accessVersion: 'v1' }
  const report = { generatedAt: 1, summary: 'ok', counts: {}, items: [] }

  saveHealthInspection(storage, v1, report)
  saveHealthInspection(storage, v2, { ...report, summary: 'v2' })
  saveHealthInspection(storage, bob, report)

  assert.notEqual(healthInspectionStorageKey(v1), healthInspectionStorageKey(v2))
  assert.equal(loadHealthInspection(storage, v1)?.summary, 'ok')
  assert.equal(loadHealthInspection(storage, v2)?.summary, 'v2')

  const removed = clearHealthInspection(storage, { tenant: 't1', user: 'alice' })
  assert.equal(removed, 2)
  assert.equal(loadHealthInspection(storage, v1), null)
  assert.equal(loadHealthInspection(storage, v2), null)
  assert.equal(loadHealthInspection(storage, bob)?.summary, 'ok')
})

test('useListLoader cancels in-flight requests automatically when effectScope disposes', async () => {
  const { useListLoader } = await import('../src/composables/useListLoader.js')
  let aborted = false
  let loader
  const scope = effectScope()
  let pending
  scope.run(() => {
    loader = useListLoader()
    pending = loader.run(
      signal =>
        new Promise((_, reject) => {
          signal.addEventListener('abort', () => {
            aborted = true
            reject(Object.assign(new Error('aborted'), { name: 'AbortError' }))
          })
        })
    )
  })
  assert.equal(loader.loading.value, true)
  scope.stop()
  await assert.rejects(pending, { name: 'AbortError' })
  assert.equal(aborted, true)
  assert.equal(loader.loading.value, false)
})

test('国标目录延迟到达后只展示当前设备的通道，切换设备清除搜索且不受台账筛选影响', async () => {
  const source = setupScript(new URL('../src/views/CamerasView.vue', import.meta.url))
  const a = { id: 'nvr-a', gbDeviceId: '100' }
  const b = { id: 'nvr-b', gbDeviceId: '1001' }
  const items = [{ ...b, accessType: 'gb28181', gbChannelId: '01', name: '门口' }]
  const timers = new Set()
  let dispose
  const page = vm.runInNewContext(
    `${source}\n;({ activeTab, keyword, syncCatalog, openChannels, channelDevice, channelKeyword, filteredChannels })`,
    {
      ref,
      computed,
      reactive,
      watch,
      onMounted() {},
      onBeforeUnmount(fn) {
        dispose = fn
      },
      setTimeout(fn) {
        timers.add(fn)
        return fn
      },
      clearTimeout(fn) {
        timers.delete(fn)
      },
      UiMessage: { success() {} },
      notifyError: assert.fail,
      api: async (path, options) => {
        if (path === '/api/v1/cameras') return { items: [...items] }
        if (path === '/api/v1/cameras/gb-devices') return { items: [a, b] }
        assert.equal(path, '/api/v1/cameras/gb-devices/nvr-a/sync-catalog')
        assert.equal(options.method, 'POST')
        return { status: 'sent' }
      }
    }
  )
  async function tick() {
    const fn = timers.values().next().value
    timers.delete(fn)
    await fn()
  }
  page.activeTab.value = 'gb28181'
  page.keyword.value = '其他位置'
  await page.syncCatalog(a)
  assert.equal(page.channelDevice.value.id, a.id)
  await tick()
  assert.equal(page.filteredChannels.value.length, 0)
  items.push({ ...a, accessType: 'gb28181', gbChannelId: '02', name: '车库' })
  await tick()
  assert.equal(page.filteredChannels.value.length, 1)
  assert.equal(page.filteredChannels.value[0].name, '车库')
  page.channelKeyword.value = '02'
  assert.equal(page.filteredChannels.value.length, 1)
  page.channelKeyword.value = '门口'
  assert.equal(page.filteredChannels.value.length, 0)
  await page.openChannels(b)
  assert.equal(page.filteredChannels.value[0].gbDeviceId, b.gbDeviceId)
  dispose()
  assert.equal(timers.size, 0)
})

test('视频首帧后停滞会降级，旧连接不能干扰重连', async () => {
  const source = setupScript(new URL('../src/components/CameraPlayer.vue', import.meta.url))
  let now = 0,
    frames = 1,
    top = 0
  const timers = new Set()
  const schedule = fn => {
    timers.add(fn)
    return fn
  }
  const peer = {
    iceGatheringState: 'complete',
    addTransceiver() {},
    createOffer() {
      return {}
    },
    setLocalDescription() {},
    setRemoteDescription() {},
    close() {}
  }
  const video = {
    videoWidth: 640,
    readyState: 4,
    currentTime: 0,
    getBoundingClientRect: () => ({ top, bottom: top + 360 }),
    getVideoPlaybackQuality: () => ({ totalVideoFrames: frames, droppedVideoFrames: 0 }),
    removeAttribute() {},
    load() {},
    async play() {}
  }
  const player = vm.runInNewContext(`${source}\n;({ startPlay, videoEl, status, protocolLabel, stopMedia })`, {
    ref,
    computed,
    watch() {},
    onBeforeUnmount() {},
    defineEmits() {},
    defineProps: () => ({ cameraId: 'c1' }),
    ChevronUp: 0,
    ChevronDown: 0,
    ChevronLeft: 0,
    ChevronRight: 0,
    ZoomIn: 0,
    ZoomOut: 0,
    document: { hidden: false },
    window: { innerHeight: 800 },
    performance: { now: () => now },
    AbortSignal,
    setTimeout: schedule,
    setInterval: schedule,
    clearTimeout: fn => timers.delete(fn),
    clearInterval: fn => timers.delete(fn),
    api: async () => ({}),
    RTCPeerConnection: function () {
      return peer
    },
    fetch: async () => ({ ok: true, json: async () => ({ code: 0, sdp: 'answer' }) })
  })
  player.videoEl.value = video
  await player.startPlay()
  peer.ontrack({ streams: [{}] })
  function advance(ms) {
    now += ms
    for (const fn of [...timers]) fn()
  }
  advance(500)
  assert.equal(player.status.value, 'loading')
  video.currentTime = 1
  frames = 15
  advance(500)
  assert.equal(player.status.value, 'playing')
  const stale = peer.onconnectionstatechange
  top = 900
  advance(7000)
  assert.equal(player.protocolLabel.value, 'WebRTC')
  top = 0
  video.currentTime = 8 // 音频时钟可以继续走，视频只停在旧帧。
  advance(7000)
  assert.equal(player.protocolLabel.value, 'WS-FLV')
  assert.notEqual(player.status.value, 'playing')
  await player.startPlay()
  peer.connectionState = 'failed'
  stale()
  assert.equal(player.protocolLabel.value, 'WebRTC')
  player.stopMedia()
  assert.equal(timers.size, 0)
})

test('wallboard helpers compute online rate, SLA breaches, alarm order, trend geometry and tenant-scoped prefs', async () => {
  const {
    wallboardOnlineStats,
    wallboardDeviceRings,
    wallboardTopAlarmTypes,
    sortWallboardAlarms,
    reconcileWallboardAlarms,
    isSlaBreached,
    wallboardTrendModel,
    formatElapsedMs,
    loadWallboardPrefs,
    saveWallboardPrefs
  } = await import('../src/wallboard.js')

  // 匹配 /api/v1/dashboard 返回结构（devices/online/states），无需旧版 summary 字段
  const stats = wallboardOnlineStats({ devices: 40, online: 37, states: { ONLINE: 37, OFFLINE: 2, SUSPECTED_OFFLINE: 1 } })
  assert.equal(stats.onlineRateText, '92.5%')
  assert.equal(stats.offline, 2)
  assert.equal(wallboardOnlineStats({ devices: 0, online: 0 }).onlineRateText, '—')

  // 设备环形图过滤数量为 0 的 UNKNOWN，并将未来新增的未知状态归入 OTHER
  const rings = wallboardDeviceRings({ ONLINE: 8, OFFLINE: 2, UNKNOWN: 0, MAINTENANCE: 2 })
  assert.equal(rings.some(r => r.key === 'UNKNOWN'), false)
  assert.equal(rings.find(r => r.key === 'OTHER')?.count, 2)

  // 排序规则：ACTIVE 优先于 ACKED，CRITICAL > HIGH > MEDIUM，同级按最新触发时间倒序
  const ordered = sortWallboardAlarms([
    { alarmId: 'a1', status: 'ACKED', alarmLevel: 'CRITICAL', lastTriggeredAt: 500 },
    { alarmId: 'a2', status: 'ACTIVE', alarmLevel: 'MEDIUM', lastTriggeredAt: 900 },
    { alarmId: 'a3', status: 'ACTIVE', alarmLevel: 'CRITICAL', lastTriggeredAt: 300 },
    { alarmId: 'a4', status: 'ACTIVE', alarmLevel: 'CRITICAL', lastTriggeredAt: 800 }
  ])
  assert.deepEqual(
    ordered.map(a => a.alarmId),
    ['a4', 'a3', 'a2', 'a1']
  )

  // 服务不可用时告警合并保留此前状态，避免被清空成“假正常”
  const prev = [
    { alarmId: 'a1', status: 'ACTIVE', alarmLevel: 'CRITICAL', lastTriggeredAt: 900 },
    { alarmId: 'a2', status: 'ACTIVE', alarmLevel: 'HIGH', lastTriggeredAt: 800 },
    { alarmId: 'a3', status: 'ACKED', alarmLevel: 'MEDIUM', lastTriggeredAt: 700 }
  ]
  const outageErr = new Error('502 Bad Gateway')
  const outage = reconcileWallboardAlarms(prev, { status: 'rejected', reason: outageErr }, { status: 'rejected', reason: outageErr })
  assert.equal(outage.activeOk, false)
  assert.equal(outage.ackedOk, false)
  assert.equal(outage.activeTotal, null)
  assert.equal(outage.error, outageErr)
  assert.deepEqual(
    outage.alarms.map(a => a.alarmId),
    ['a1', 'a2', 'a3']
  )

  // 部分接口失败时：同 alarmId 的最新 ACKED 状态覆盖旧 ACTIVE，同时保留其余 ACTIVE 告警
  const partial = reconcileWallboardAlarms(
    prev,
    { status: 'rejected', reason: outageErr },
    { status: 'fulfilled', value: { items: [{ alarmId: 'a1', status: 'ACKED', alarmLevel: 'CRITICAL', lastTriggeredAt: 950 }], total: 4 } }
  )
  assert.equal(partial.activeOk, false)
  assert.equal(partial.ackedOk, true)
  assert.equal(partial.activeTotal, null)
  assert.equal(partial.ackedTotal, 4)
  assert.deepEqual(
    partial.alarms.map(a => `${a.alarmId}:${a.status}`),
    ['a2:ACTIVE', 'a1:ACKED']
  )

  // 正常同步时，即使列表页被截断也保留服务端返回的准确总数
  const synced = reconcileWallboardAlarms(
    prev,
    { status: 'fulfilled', value: { items: [{ alarmId: 'a9', status: 'ACTIVE', alarmLevel: 'HIGH', lastTriggeredAt: 1000 }], total: 42 } },
    { status: 'fulfilled', value: { items: [], total: 0 } }
  )
  assert.equal(synced.activeOk && synced.ackedOk, true)
  assert.equal(synced.activeTotal, 42)
  assert.equal(synced.ackedTotal, 0)
  assert.equal(synced.error, null)
  assert.deepEqual(
    synced.alarms.map(a => a.alarmId),
    ['a9']
  )

  const now = 1_000_000
  assert.equal(isSlaBreached({ status: 'ACTIVE', firstTriggeredAt: now - 181_000 }, now), true)
  assert.equal(isSlaBreached({ status: 'ACTIVE', firstTriggeredAt: now - 120_000 }, now), false)
  assert.equal(isSlaBreached({ status: 'ACKED', firstTriggeredAt: now - 600_000 }, now), false)

  const trend = wallboardTrendModel([
    { date: '2026-12-20', count: 2 },
    { date: '2026-12-21', count: 8 },
    { date: '2026-12-22', count: 5 }
  ])
  assert.equal(trend.total, 15)
  assert.equal(trend.avg, 5)
  assert.ok(trend.line.length > 0 && trend.area.length > 0)

  // 空数据与单点数据的趋势图几何边界场景
  const emptyTrend = wallboardTrendModel([])
  assert.equal(emptyTrend.points.length, 0)
  assert.equal(emptyTrend.area, '')
  const singleTrend = wallboardTrendModel([{ date: '2026-12-26', count: 3 }])
  assert.equal(singleTrend.points.length, 1)
  assert.equal(singleTrend.points[0].x, 50)
  assert.equal(singleTrend.area, '')

  // 合并映射到相同中文标签的未知告警类型，并覆盖持续时长格式化边界场景
  const types = wallboardTopAlarmTypes({ FIRE: 2, CUSTOM_A: 3, CUSTOM_B: 1 }, 5)
  assert.deepEqual(
    types.map(t => [t.name, t.count]),
    [
      ['其他告警类型', 4],
      ['火灾告警', 2]
    ]
  )
  assert.equal(formatElapsedMs(-1000), '00:00')
  assert.equal(formatElapsedMs(90_061_000), '1天 01:01')

  // 偏好设置按租户与用户隔离
  const storage = enumerableStorage()
  saveWallboardPrefs(storage, { tenant: 't1', user: 'alice' }, { autoPopup: false, soundEnabled: false, autoCycle: true, blueprintMode: false })
  assert.deepEqual(loadWallboardPrefs(storage, { tenant: 't1', user: 'alice' }), {
    autoPopup: false,
    soundEnabled: false,
    autoCycle: true,
    blueprintMode: false
  })
  assert.deepEqual(loadWallboardPrefs(storage, { tenant: 't2', user: 'alice' }), {
    autoPopup: true,
    soundEnabled: true,
    autoCycle: false,
    blueprintMode: true
  })
})
