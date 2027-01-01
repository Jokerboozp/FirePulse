<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import { VueFlow, Handle, Position, useVueFlow } from '@vue-flow/core'
import { Controls } from '@vue-flow/controls'
import { MiniMap } from '@vue-flow/minimap'
import '@vue-flow/core/dist/style.css'
import '@vue-flow/core/dist/theme-default.css'
import '@vue-flow/controls/dist/style.css'
import '@vue-flow/minimap/dist/style.css'
import { api, notifyError } from '../../api'
import { useSessionStore } from '../../stores/session'
import { UiMessage } from '../../ui/feedback'
import DeviceFilterSelect from '../DeviceFilterSelect.vue'
import ProductFilterSelect from '../ProductFilterSelect.vue'
defineEmits(['close'])
const endpoint = '/api/v1/rule-flows'
const session = useSessionStore()
const enabled = id => session.capabilities?.modules?.some(m => m.id === id && m.enabled)
const groups = {
  触发输入: ['trigger.telemetry', 'trigger.device_state', 'trigger.alarm_event', 'trigger.cron'],
  条件与空间: ['logic.filter', 'logic.switch', 'logic.window', 'logic.spatial_check'],
  流程控制: ['flow.delay', 'flow.transform'],
  联动输出: ['action.alarm', 'action.camera', 'action.device_cmd', 'action.northbound']
}
const types = {
  'trigger.telemetry': ['遥测上报', {}],
  'trigger.device_state': ['设备状态', { event: 'OFFLINE' }],
  'trigger.alarm_event': ['告警事件', { event: 'ACTIVE' }],
  'trigger.cron': ['定时触发', { cron: '0 8 * * *', deviceIds: [] }],
  'logic.filter': ['条件判断', { expression: 'temperature >= 55' }, ['true', 'false']],
  'logic.switch': ['多路分支', { cases: ['temperature >= 75', 'temperature >= 55'] }],
  'logic.window': ['时间窗口', { expression: 'temperature >= 55', durationSeconds: 10, cooldownSeconds: 60 }, ['pass']],
  'logic.spatial_check': [
    '空间复核',
    { scope: 'SAME_FLOOR', condition: 'temperature >= 55', withinSeconds: 60, minMatchedDevices: 1, excludeTriggerDevice: true },
    ['matched', 'unmatched']
  ],
  'flow.delay': ['延时等待', { durationSeconds: 60, recheck: true }],
  'flow.transform': ['字段映射', { fields: { device: '{{deviceName}}', value: '{{temperature}}' } }],
  'action.alarm': ['平台告警', { level: 'HIGH', alarmType: 'FIRE', titleTemplate: '{{deviceName}} 温度异常' }],
  'action.camera': ['视频录证', { mode: 'CLIP' }],
  'action.device_cmd': ['设备控制', { deviceId: '', command: '', data: {} }, ['success', 'fail']],
  'action.northbound': ['北向推送', { url: 'https://' }, ['success', 'fail']]
}
const labels = {
  productId: '产品',
  deviceIds: '设备编号（逗号分隔）',
  deviceCategory: '设备品类',
  unitId: '单位编号',
  buildingId: '建筑编号',
  floorId: '楼层编号',
  event: '触发事件',
  cron: '北京时间 Cron',
  timeoutMinutes: '未接警时长（分钟）',
  expression: '条件表达式',
  activeStart: '生效时间',
  activeEnd: '结束时间',
  durationSeconds: '持续或等待（秒）',
  cooldownSeconds: '冷却（秒）',
  withinSeconds: '统计窗口（秒）',
  count: '累计次数',
  property: '跳变测点',
  delta: '最小跳变幅度',
  scope: '复核范围',
  condition: '邻近设备条件',
  minMatchedDevices: '最少匹配设备数',
  excludeTriggerDevice: '排除触发设备',
  recheck: '唤醒时检查告警',
  level: '告警级别',
  alarmType: '告警类型',
  titleTemplate: '标题模板',
  mode: '动作类型',
  alarmNodeId: '待恢复告警节点',
  deviceId: '目标设备',
  command: '下行指令',
  url: 'HTTPS 地址或桥接目标名',
  cases: '分支表达式（每行一个）'
}
const controls = computed(() => {
  const { kind, config: c } = current.value.data
  const options = {
    'trigger.telemetry': 'productId deviceIds deviceCategory unitId buildingId floorId',
    'trigger.device_state': 'deviceIds event',
    'trigger.alarm_event': 'deviceIds event' + (c.event === 'UNACKED_TIMEOUT' ? ' timeoutMinutes' : ''),
    'trigger.cron': 'cron deviceIds',
    'logic.filter': 'expression activeStart activeEnd',
    'logic.switch': 'cases',
    'logic.window': 'expression durationSeconds cooldownSeconds withinSeconds count property delta',
    'logic.spatial_check': 'scope condition withinSeconds minMatchedDevices excludeTriggerDevice',
    'flow.delay': 'durationSeconds recheck',
    'action.alarm': c.mode === 'RECOVER' ? 'mode alarmNodeId' : 'mode level alarmType titleTemplate',
    'action.camera': c.mode === 'SNAPSHOT' ? 'mode' : 'mode durationSeconds',
    'action.device_cmd': 'deviceId command',
    'action.northbound': ['AI_DIAGNOSIS', 'NOTIFY'].includes(c.mode) ? 'mode' : 'mode url'
  }
  return options[kind]?.split(' ') || []
})
function choices(key) {
  const kind = current.value.data.kind
  if (key === 'mode') {
    if (kind === 'action.camera') return { SNAPSHOT: '抓拍', CLIP: '录制 30 秒' }
    if (kind === 'action.alarm') return { '': '触发', RECOVER: '恢复' }
    return {
      '': 'HTTPS Webhook',
      MQTT: 'MQTT',
      KAFKA: 'Kafka',
      ...(enabled('notifications') ? { NOTIFY: '平台通知' } : {}),
      ...(enabled('ai-diagnosis') ? { AI_DIAGNOSIS: 'AI 研判' } : {})
    }
  }
  if (key === 'alarmNodeId')
    return Object.fromEntries(
      nodes.value.filter(n => n.data.kind === 'action.alarm' && n.data.config.mode !== 'RECOVER').map(n => [n.id, n.id])
    )
  if (key === 'event')
    return kind === 'trigger.device_state'
      ? { ONLINE: '上线', OFFLINE: '离线', SUSPECTED_OFFLINE: '疑似离线' }
      : { ACTIVE: '告警触发', ACKED: '已确认', UNACKED_TIMEOUT: '超时未接警', RECOVERED: '恢复', VERIFIED: '现场核实' }
  if (key === 'scope') return { SAME_FLOOR: '同楼层', SAME_BUILDING: '同建筑' }
  if (key === 'level') return { LOW: '低', MEDIUM: '中', HIGH: '高', CRITICAL: '紧急' }
}
function fieldType(key) {
  if (['recheck', 'excludeTriggerDevice'].includes(key)) return 'checkbox'
  if (['activeStart', 'activeEnd'].includes(key)) return 'time'
  return key.endsWith('Seconds') || ['minMatchedDevices', 'count', 'delta', 'timeoutMinutes'].includes(key) ? 'number' : 'text'
}
function setField(key, value) {
  const c = { ...current.value.data.config }
  if (key === 'deviceIds' || key === 'cases')
    value = value
      .split(key === 'cases' ? '\n' : /[,，]/)
      .map(s => s.trim())
      .filter(Boolean)
  if (value === '' || value == null) delete c[key]
  else c[key] = fieldType(key) === 'number' ? Number(value) : value
  if (key === 'event' && value !== 'UNACKED_TIMEOUT') delete c.timeoutMinutes
  if (key === 'mode' && current.value.data.kind === 'action.northbound') delete c.url
  settings.value = JSON.stringify(c, null, 2)
  configure()
}
function available(kind) {
  if (kind === 'action.camera') return enabled('cameras')
  if (kind === 'action.device_cmd') return session.can('POST /api/v2/device-access-profiles/:id/devices/:deviceId/commands')
  return true
}
const newId = () => crypto.getRandomValues(new Uint32Array(2)).join('_')
let savedGraph = ''

const ports = data =>
  data.kind === 'logic.switch' ? [...(data.config.cases || []).map((_, i) => 'case_' + (i + 1)), 'default'] : types[data.kind][2] || ['out']
const portLabel = {
  true: '符合',
  false: '不符合',
  out: '输出',
  matched: '匹配',
  unmatched: '未匹配',
  pass: '通过',
  fail: '失败',
  success: '成功',
  default: '其他'
}
const nodes = ref([]),
  edges = ref([]),
  flow = ref({}),
  flows = ref([]),
  selected = ref(''),
  busy = ref(false),
  traces = ref([]),
  history = ref([]),
  device = ref(''),
  prompt = ref(''),
  fields = ref([]),
  template = ref(''),
  undo = ref([]),
  redo = ref([]),
  settings = ref(''),
  configError = ref(''),
  testTrigger = ref(''),
  step = ref(0),
  panel = ref('配置')
const message = ref(JSON.stringify({ messageType: 'PROPERTY_REPORT', properties: { temperature: 60 } }, null, 2))
const { screenToFlowCoordinate, fitView } = useVueFlow()
const current = computed(() => nodes.value.find(n => n.id === selected.value))
const triggers = computed(() => nodes.value.filter(n => n.data.kind.startsWith('trigger.')))
const selectedTrigger = computed(() => triggers.value.find(n => n.id === testTrigger.value) || triggers.value[0])
const active = computed(() => traces.value.slice(0, step.value))
const detail = computed(() => active.value.find(t => t.nodeId === selected.value))
const copy = v => JSON.parse(JSON.stringify(v))
function graph() {
  return {
    ...flow.value,
    nodes: nodes.value.map(n => ({ id: n.id, type: n.data.kind, position: n.position, config: n.data.config })),
    edges: edges.value.map(e => ({ id: e.id, source: e.source, sourcePort: e.sourceHandle, target: e.target }))
  }
}
function select(id) {
  selected.value = id
  settings.value = JSON.stringify(current.value?.data.config || {}, null, 2)
  configError.value = ''
}
function load(item, reset = true) {
  const { nodes: ns = [], edges: es = [], ...meta } = copy(item || { name: '新建联动流', status: 'DISABLED' })
  flow.value = meta
  testTrigger.value = ''
  nodes.value = ns.map(n => ({ id: n.id, position: n.position, type: 'fire', data: { kind: n.type, config: n.config || {} } }))
  edges.value = es.map(e => ({ id: e.id, source: e.source, target: e.target, sourceHandle: e.sourcePort }))
  traces.value = []
  select('')
  if (reset) {
    savedGraph = JSON.stringify(graph())
    undo.value = []
    redo.value = []
    setTimeout(() => fitView({ padding: 0.2 }), 80)
  }
}
function remember() {
  undo.value.push(copy(graph()))
  if (undo.value.length > 40) undo.value.shift()
  redo.value = []
  traces.value = []
}
function restore(from, to) {
  if (!from.length) return
  to.push(copy(graph()))
  load(from.pop(), false)
}
function keys(e) {
  if (e.target.closest('textarea,input,select') || !(e.metaKey || e.ctrlKey)) return
  if (e.key.toLowerCase() === 'z') {
    e.preventDefault()
    e.shiftKey ? restore(redo.value, undo.value) : restore(undo.value, redo.value)
  }
}
function add(kind, position) {
  if (!types[kind] || nodes.value.length >= 32) return
  remember()
  const id = 'n' + newId()
  nodes.value.push({
    id,
    type: 'fire',
    position: position || { x: 40 + (nodes.value.length % 3) * 220, y: 60 + Math.floor(nodes.value.length / 3) * 140 },
    data: { kind, config: copy(types[kind][1]) }
  })
  select(id)
  panel.value = '配置'
}
function connect(c) {
  if (
    c.source === c.target ||
    edges.value.length >= 64 ||
    edges.value.some(e => e.source === c.source && e.target === c.target && e.sourceHandle === c.sourceHandle)
  )
    return
  const seen = new Set([c.target])
  for (let i = 0; i < nodes.value.length; i++) for (const e of edges.value) if (seen.has(e.source)) seen.add(e.target)
  if (seen.has(c.source)) return UiMessage.warning('不能形成循环')
  remember()
  edges.value.push({ ...c, id: 'e' + newId() })
}
function chooseField(field) {
  settings.value = JSON.stringify({ ...current.value.data.config, expression: field + ' >= 55' }, null, 2)
  configure()
}
function configure() {
  try {
    const v = JSON.parse(settings.value)
    if (!v || Array.isArray(v) || typeof v !== 'object') throw Error('需要 JSON 对象')
    remember()
    current.value.data.config = v
    configError.value = ''
  } catch (e) {
    configError.value = e.message
  }
}
async function run(fn) {
  if (busy.value) return
  busy.value = true
  try {
    await fn()
  } catch (e) {
    notifyError(e)
  } finally {
    busy.value = false
  }
}
const post = (path, body) => api(endpoint + path, { method: 'POST', body: JSON.stringify(body) })
async function refresh() {
  flows.value = await api(endpoint)
}
function save() {
  run(async () => {
    const saved = await post('', graph())
    load(saved)
    await refresh()
    UiMessage.success('已保存为停用版本')
  })
}
function toggle() {
  run(async () => {
    const f = flow.value
    if (f.status !== 'ENABLED' && JSON.stringify(graph()) !== savedGraph) return UiMessage.warning('请先保存当前修改')
    if (f.status !== 'ENABLED' && !window.confirm('确认启用已保存的流？联动动作将真实执行。')) return
    const updated = await post('/status', { id: f.id, revision: f.revision, enabled: f.status !== 'ENABLED' })
    if (flow.value.id === updated.id) {
      if (JSON.stringify(graph()) === savedGraph) load(updated)
      else {
        // 停用不能丢掉未保存的编辑，撤销时也沿用服务端新版本。
        for (const item of [flow.value, ...undo.value, ...redo.value]) {
          item.status = updated.status
          item.revision = updated.revision
        }
        savedGraph = JSON.stringify(updated)
      }
    }
    await refresh()
  })
}
function remove() {
  if (window.confirm('删除该流及其后续执行计划？'))
    run(async () => {
      await api(endpoint + '/' + flow.value.id + '?revision=' + flow.value.revision, { method: 'DELETE' })
      load()
      await refresh()
    })
}
function draft() {
  run(async () => {
    load(await post('/ai-draft', { text: prompt.value }))
    await refresh()
    panel.value = '配置'
  })
}
function test() {
  run(async () => {
    const trigger = selectedTrigger.value?.data
    const event = trigger?.config.event
    const result = await post('/dry-run', {
      flow: graph(),
      source: trigger?.kind,
      event: event === 'UNACKED_TIMEOUT' ? 'ACTIVE' : event,
      message: { ...JSON.parse(message.value), deviceId: device.value }
    })
    traces.value = result ?? []
    step.value = traces.value.length
    if (!step.value) UiMessage.warning('没有匹配的触发源')
  })
}
watch(active, list => {
  for (const e of edges.value) {
    const hit = list.some(t => t.nodeId === e.source && t.port === e.sourceHandle) && list.some(t => t.nodeId === e.target)
    e.animated = hit
    e.style = list.length ? { stroke: hit ? '#16a36c' : '#cbd5e1', strokeWidth: hit ? 3 : 1 } : {}
  }
})
watch(device, async id => {
  history.value = []
  if (!id) return
  try {
    const res = await api('/api/v1/device-registry/' + encodeURIComponent(id) + '/history?kind=property&pageSize=50')
    if (id === device.value) history.value = res.items || []
  } catch (e) {
    notifyError(e)
  }
})
watch(template, async id => {
  fields.value = []
  if (!id) return
  try {
    const res = await api('/api/v1/rules/fields?productId=' + encodeURIComponent(id))
    if (template.value === id) fields.value = res.items || []
  } catch (e) {
    notifyError(e)
  }
})
onMounted(() =>
  run(async () => {
    await refresh()
    load(flows.value[0])
  })
)
</script>
<template>
  <section class="studio" tabindex="0" @keydown="keys">
    <header>
      <ui-button @click="$emit('close')">返回表单规则</ui-button>
      <select aria-label="选择联动流" :value="flow.id || ''" @change="load(flows.find(f => f.id === $event.target.value))">
        <option value="">新建联动流</option>
        <option v-for="f in flows" :key="f.id" :value="f.id">{{ f.name }} · {{ f.status === 'ENABLED' ? '运行中' : '停用' }}</option>
      </select>
      <input v-model="flow.name" aria-label="联动流名称" maxlength="80" />
      <ui-button :disabled="!undo.length" @click="restore(undo, redo)">撤销</ui-button
      ><ui-button :disabled="!redo.length" @click="restore(redo, undo)">重做</ui-button>
      <ui-button type="primary" :loading="busy" :disabled="!!configError" @click="save">保存并停用</ui-button>
      <ui-button v-if="flow.id" :disabled="busy" @click="toggle">{{ flow.status === 'ENABLED' ? '停用' : '启用' }}</ui-button>
      <ui-button v-if="flow.id" :disabled="busy" @click="remove">删除</ui-button>
    </header>
    <div class="workspace">
      <aside>
        <template v-for="(kinds, title) in groups" :key="title"
          ><h4>{{ title }}</h4>
          <button
            v-for="k in kinds.filter(available)"
            :key="k"
            draggable="true"
            @dragstart="$event.dataTransfer.setData('application/flow', k)"
            @click="add(k)"
          >
            {{ types[k][0] }}
          </button>
        </template>
      </aside>
      <main
        @dragover.prevent
        @drop.prevent="
          add($event.dataTransfer.getData('application/flow'), screenToFlowCoordinate({ x: $event.clientX, y: $event.clientY }))
        "
      >
        <VueFlow
          v-model:nodes="nodes"
          v-model:edges="edges"
          :snap-to-grid="true"
          :snap-grid="[16, 16]"
          @connect="connect"
          @node-drag-start="remember"
          @node-click="select($event.node.id)"
          @pane-click="select('')"
        >
          <template #node-fire="{ id, data }">
            <div
              class="block"
              :class="{
                chosen: selected === id,
                hit: active.some(t => t.nodeId === id),
                failed: active.some(t => t.nodeId === id && t.error)
              }"
            >
              <Handle v-if="!data.kind.startsWith('trigger.')" type="target" :position="Position.Left" />
              <b>{{ types[data.kind][0] }}</b>
              <small>{{ data.config.expression || data.config.titleTemplate || data.config.event || id }}</small>
              <div v-for="port in ports(data)" :key="port" class="out">
                {{ portLabel[port] || port }}<Handle :id="port" type="source" :position="Position.Right" />
              </div>
            </div>
          </template>
          <Controls /><MiniMap pannable zoomable />
        </VueFlow>
        <span v-if="!nodes.length" class="empty">从左侧添加触发节点，再连接条件与动作</span>
      </main>
      <aside>
        <nav>
          <button
            v-for="p in ['配置', '试运行', '轨迹', ...(enabled('ai-diagnosis') ? ['AI 草稿'] : [])]"
            :key="p"
            :class="{ chosen: panel === p }"
            @click="panel = p"
          >
            {{ p }}
          </button>
        </nav>
        <template v-if="panel === '配置'">
          <p v-if="!current">选中节点编辑参数。拖动右侧端口连接下一个节点。选中后按删除键移除节点或连线。</p>
          <template v-else
            ><h4>{{ types[current.data.kind][0] }}</h4>
            <ProductFilterSelect v-model="template" placeholder="查询设备模板测点" />
            <select
              v-if="fields.length && ['logic.filter', 'logic.window'].includes(current.data.kind)"
              aria-label="选择测点"
              @change="chooseField($event.target.value)"
            >
              <option disabled selected>选择条件测点</option>
              <option v-for="f in fields" :key="f.field" :value="f.field">{{ f.meaning || f.field }}</option>
            </select>
            <label v-for="key in controls" :key="key" class="setting"
              >{{ labels[key] }}
              <ProductFilterSelect
                v-if="key === 'productId'"
                :model-value="current.data.config[key] || ''"
                @update:model-value="setField(key, $event)"
              />
              <DeviceFilterSelect
                v-else-if="key === 'deviceId'"
                :model-value="current.data.config[key] || ''"
                @update:model-value="setField(key, $event)"
              />
              <select v-else-if="choices(key)" :value="current.data.config[key] || ''" @change="setField(key, $event.target.value)">
                <option v-for="(name, value) in choices(key)" :key="value" :value="value">{{ name }}</option>
              </select>
              <textarea
                v-else-if="key === 'cases'"
                rows="4"
                :value="current.data.config[key]?.join('\n')"
                @change="setField(key, $event.target.value)"
              />
              <input
                v-else-if="fieldType(key) === 'checkbox'"
                type="checkbox"
                :checked="!!current.data.config[key]"
                @change="setField(key, $event.target.checked)"
              />
              <input v-else :type="fieldType(key)" :value="current.data.config[key] ?? ''" @change="setField(key, $event.target.value)" />
            </label>
            <details :open="!controls.length">
              <summary>高级 JSON 参数</summary>
              <textarea v-model="settings" aria-label="节点 JSON 参数" rows="12" @change="configure" />
            </details>

            <p v-if="configError" class="error">{{ configError }}</p>
            <ui-button @click="configure">应用参数</ui-button>
          </template>
        </template>
        <template v-if="panel === '试运行'">
          <select v-if="triggers.length" v-model="testTrigger" aria-label="试运行触发源">
            <option value="">默认使用首个触发源</option>
            <option v-for="n in triggers" :key="n.id" :value="n.id">{{ types[n.data.kind][0] }} · {{ n.id }}</option>
          </select>
          <DeviceFilterSelect v-model="device" placeholder="选择历史设备" />
          <select v-if="history.length" aria-label="历史报文" @change="message = JSON.stringify(history[$event.target.value], null, 2)">
            <option disabled selected>最近 50 条属性报文</option>
            <option v-for="(m, i) in history" :key="m.messageId" :value="i">{{ new Date(m.timestamp).toLocaleString() }}</option>
          </select>
          <textarea v-model="message" rows="9" aria-label="模拟标准消息" />
          <ui-button :loading="busy" @click="test">无副作用试运行</ui-button>
          <p v-if="traces.length">
            步骤 {{ step }} / {{ traces.length }}<input v-model.number="step" type="range" min="1" :max="traces.length" />
          </p>
          <pre v-if="detail">{{ JSON.stringify(detail, null, 2) }}</pre>
        </template>
        <template v-if="panel === '轨迹'"
          ><ui-button
            :disabled="!flow.id"
            @click="
              run(async () => {
                traces = await api(endpoint + '/traces?id=' + flow.id)
                step = traces.length
              })
            "
            >读取最近执行</ui-button
          >
          <p v-for="(t, i) in traces" :key="i">
            {{ new Date(t.at).toLocaleString() }} · {{ t.deviceId }} · {{ t.nodeId }} · {{ t.error || t.port }} · {{ t.micros }} μs
          </p></template
        >
        <template v-if="panel === 'AI 草稿'">
          <textarea v-model="prompt" rows="6" maxlength="500" placeholder="描述监测条件和联动动作" /><ui-button
            :loading="busy"
            @click="draft"
            >生成停用草稿</ui-button
          ></template
        >
      </aside>
    </div>
  </section>
</template>
<style scoped>
.studio {
  display: grid;
  gap: 12px;
  min-width: 0;
  color: var(--el-text-color-primary, #263749);
  font-size: 13px;
}
header,
nav {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
}
.workspace {
  display: grid;
  grid-template-columns: 136px minmax(300px, 1fr) 272px;
  height: clamp(510px, 72vh, 900px);
  overflow: auto;
  border: 1px solid #d9e2ec;
  border-radius: 12px;
  background: white;
}
aside {
  padding: 12px;
  overflow: auto;
}
aside:first-child {
  border-right: 1px solid #e2e8f0;
}
aside:last-child {
  border-left: 1px solid #e2e8f0;
}
h4 {
  font-size: 12px;
  color: #63758c;
  margin: 12px 0 6px;
}
p {
  line-height: 1.7;
  margin: 12px 0;
  overflow-wrap: anywhere;
}
button,
input,
select,
textarea {
  border: 1px solid #dce3ea;
  border-radius: 6px;
  background: white;
  padding: 7px;
  max-width: 100%;
  font: inherit;
}
.setting {
  display: grid;
  gap: 5px;
  margin: 10px 0;
}
.setting input[type='checkbox'] {
  justify-self: start;
}
aside > button,
aside select,
textarea {
  width: 100%;
  margin: 5px 0;
}
button {
  cursor: pointer;
}
button:hover,
.chosen {
  border-color: #387ce3 !important;
  background: #eef5ff;
}
main {
  position: relative;
  background: radial-gradient(#d6e0eb 1px, transparent 1px) 0 0/16px 16px #f7f9fc;
}
.empty {
  position: absolute;
  top: 40%;
  left: 15%;
  right: 15%;
  text-align: center;
  color: #64748b;
  pointer-events: none;
}
.block {
  width: 174px;
  background: white;
  border: 1.5px solid #bed0e0;
  border-radius: 9px;
  box-shadow: 0 3px 9px #273d5010;
  padding: 10px 0;
}
.block b,
.block small {
  display: block;
  padding: 0 12px;
  white-space: nowrap;
  text-overflow: ellipsis;
  overflow: hidden;
}
.block small,
.out {
  color: #607082;
  font-size: 11px;
  margin-top: 5px;
}
.out {
  position: relative;
  text-align: right;
  padding-right: 12px;
}
.hit {
  border-color: #16a36c;
  background: #edfcf5;
}
.failed {
  border-color: #cc3535;
}
.error {
  color: #cc3535;
}
textarea,
pre {
  font: 12px/1.6 monospace;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
@media (max-width: 850px) {
  .workspace {
    grid-template-columns: 112px minmax(300px, 1fr);
    grid-template-rows: 480px auto;
    height: auto;
  }
  aside:last-child {
    grid-column: 1/-1;
  }
}
</style>
