<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { Plus, RefreshCw, Trash2 } from '@lucide/vue'
import { api, formatTime, notifyError } from '../api'
import { can } from '../permissions'
import { createClientId } from '../clientId'
import { confirmDelete } from '../deleteAction'
import { UiMessage } from '../ui/feedback.js'
import DataTableCard from './layout/DataTableCard.vue'
import FilterBar from './layout/FilterBar.vue'
import RowActions from './layout/RowActions.vue'
import StatusDot from './layout/StatusDot.vue'

const profiles = ref([])
const products = ref([])
const devices = ref([])
const loading = ref(false)
const loadError = ref('')

const dialogOpen = ref(false)
const isEditing = ref(false)
const saving = ref(false)
const bindingHint = ref('')

const form = reactive({
  id: '',
  productId: '',
  protocolId: '',
  protocolVersion: '',
  connectionMode: 'listen',
  network: 'tcp',
  wireFormat: 'modbus_tcp',
  host: '0.0.0.0',
  publicHost: '',
  port: 26875,
  deviceId: '',
  unitId: 1,
  idleTimeoutSec: 60,
  frameMaxBytes: 0,
  autoRegister: false,
  enabled: true,
  childProducts: [],
  queries: []
})

const productMap = computed(() => {
  const map = new Map()
  for (const p of products.value) map.set(p.id, p)
  return map
})

const dialCandidateDevices = computed(() =>
  devices.value.filter(d => (!form.productId || d.productId === form.productId) && !d.gatewayId)
)

function runtimeTone(status) {
  if (status === 'RUNNING' || status === 'CONNECTED') return 'success'
  if (status === 'ERROR' || status === 'FAILED') return 'danger'
  if (status === 'DISABLED') return 'info'
  return 'warning'
}

function runtimeText(status) {
  const labels = {
    RUNNING: '监听中',
    CONNECTED: '已连接',
    PENDING: '待启动',
    DISABLED: '已停用',
    ERROR: '异常'
  }
  return labels[status] || status || '就绪'
}

async function load() {
  loading.value = true
  try {
    const [profRes, prodRes, devRes] = await Promise.all([
      api('/api/v2/device-access-profiles'),
      api('/api/v1/products?page=1&pageSize=200').catch(() => ({ items: [] })),
      api('/api/v1/device-registry?page=1&pageSize=300').catch(() => ({ items: [] }))
    ])
    profiles.value = profRes?.items || []
    products.value = prodRes?.items || []
    devices.value = devRes?.items || []
    loadError.value = ''
  } catch (err) {
    loadError.value = err?.message || '平台接入点加载失败'
  } finally {
    loading.value = false
  }
}

async function syncProductBinding(productId) {
  bindingHint.value = ''
  if (!productId) return
  try {
    const b = await api(`/api/v2/products/${encodeURIComponent(productId)}/protocol-binding`)
    if (b?.protocolId && b?.version) {
      form.protocolId = b.protocolId
      form.protocolVersion = b.version
      bindingHint.value = `已同步产品绑定协议：${b.protocolId} @ ${b.version}`
    }
  } catch {
    const prod = productMap.value.get(productId)
    const pkg = String(prod?.protocolPackageId || '')
    const at = pkg.lastIndexOf('@')
    if (at > 0) {
      form.protocolId = pkg.slice(0, at)
      form.protocolVersion = pkg.slice(at + 1)
      bindingHint.value = `已按模板协议填充：${form.protocolId} @ ${form.protocolVersion}`
    } else {
      bindingHint.value = '该产品尚未绑定已发布的 TCP/UDP Go 协议包'
    }
  }
}

function openCreate() {
  isEditing.value = false
  Object.assign(form, {
    id: `ap_${createClientId().replaceAll('-', '').slice(0, 10)}`,
    productId: products.value[0]?.id || '',
    protocolId: '',
    protocolVersion: '',
    connectionMode: 'listen',
    network: 'tcp',
    wireFormat: 'modbus_tcp',
    host: '0.0.0.0',
    publicHost: typeof window !== 'undefined' ? window.location.hostname : '',
    port: 26875,
    deviceId: '',
    unitId: 1,
    idleTimeoutSec: 60,
    frameMaxBytes: 0,
    autoRegister: false,
    enabled: true,
    childProducts: [],
    queries: []
  })
  if (form.productId) void syncProductBinding(form.productId)
  dialogOpen.value = true
}

function openEdit(row) {
  isEditing.value = true
  Object.assign(form, {
    id: row.id,
    productId: row.productId || '',
    protocolId: row.protocolId || '',
    protocolVersion: row.protocolVersion || '',
    connectionMode: row.connectionMode || 'listen',
    network: row.network || 'tcp',
    wireFormat: row.wireFormat || 'modbus_tcp',
    host: row.host || '0.0.0.0',
    publicHost: row.publicHost || '',
    port: Number(row.port) || 26875,
    deviceId: row.deviceId || '',
    unitId: Number(row.unitId) || 1,
    idleTimeoutSec: Number(row.idleTimeoutSec) || 60,
    frameMaxBytes: Number(row.frameMaxBytes) || 0,
    autoRegister: Boolean(row.autoRegister),
    enabled: Boolean(row.enabled),
    childProducts: (row.childProducts || []).map(c => ({ type: c.type || '', productId: c.productId || '' })),
    queries: (row.queries || []).map(q => ({
      type: q.type || '',
      intervalSec: Number(q.intervalSec) || 30,
      paramsJson: q.params ? JSON.stringify(q.params) : '{}'
    }))
  })
  if (!form.protocolId && form.productId) void syncProductBinding(form.productId)
  else bindingHint.value = form.protocolId ? `${form.protocolId} @ ${form.protocolVersion}` : ''
  dialogOpen.value = true
}

function addChildMapping() {
  form.childProducts.push({ type: '', productId: '' })
}

function addPollingQuery() {
  form.queries.push({ type: 'poll', intervalSec: 30, paramsJson: '{}' })
}

async function saveProfile() {
  if (saving.value) return
  if (!form.productId) return UiMessage.warning('请选择关联的产品模板')
  if (!form.protocolId || !form.protocolVersion) return UiMessage.warning('所选产品尚未绑定已发布的 TCP/UDP Go 协议包')
  if (form.connectionMode === 'dial' && !form.deviceId) return UiMessage.warning('主动连接模式须选择目标网关/主设备')

  let parsedQueries = []
  try {
    parsedQueries = form.queries
      .filter(q => String(q.type || '').trim())
      .map(q => {
        const params = String(q.paramsJson || '').trim() ? JSON.parse(q.paramsJson) : undefined
        return {
          type: String(q.type).trim(),
          intervalSec: Math.max(1, Number(q.intervalSec) || 30),
          params
        }
      })
  } catch (err) {
    return UiMessage.warning(`定时轮询帧参数 JSON 格式有误：${err?.message || ''}`)
  }

  const childProducts = form.childProducts
    .filter(c => String(c.type || '').trim() && String(c.productId || '').trim())
    .map(c => ({ type: String(c.type).trim(), productId: String(c.productId).trim() }))

  const payload = {
    id: form.id,
    mode: 'listener',
    connectionMode: form.connectionMode,
    network: form.network,
    wireFormat: form.wireFormat,
    productId: form.productId,
    protocolId: form.protocolId,
    protocolVersion: form.protocolVersion,
    deviceId: form.connectionMode === 'dial' ? form.deviceId : '',
    host: String(form.host || '').trim() || (form.connectionMode === 'dial' ? '' : '0.0.0.0'),
    publicHost: form.connectionMode === 'listen' ? String(form.publicHost || '').trim() : '',
    port: Number(form.port) || 0,
    unitId: Number(form.unitId) || 0,
    idleTimeoutSec: Number(form.idleTimeoutSec) || 60,
    frameMaxBytes: Number(form.frameMaxBytes) || 0,
    autoRegister: Boolean(form.autoRegister),
    enabled: Boolean(form.enabled),
    childProducts,
    queries: parsedQueries
  }

  saving.value = true
  try {
    const path = isEditing.value
      ? `/api/v2/device-access-profiles/${encodeURIComponent(form.id)}`
      : '/api/v2/device-access-profiles'
    await api(path, {
      method: isEditing.value ? 'PUT' : 'POST',
      body: JSON.stringify(payload)
    })
    UiMessage.success(isEditing.value ? '平台接入点已更新' : '平台接入点已创建')
    dialogOpen.value = false
    await load()
  } catch (err) {
    notifyError(err)
  } finally {
    saving.value = false
  }
}

function removeProfile(row) {
  return confirmDelete({
    label: `${row.id}（${row.host}:${row.port}）`,
    path: `/api/v2/device-access-profiles/${encodeURIComponent(row.id)}`,
    onDeleted: load
  })
}

function rowActions(row) {
  return [
    { key: 'edit', label: '编辑', permission: 'PUT /api/v2/device-access-profiles/:id', onClick: () => openEdit(row) },
    {
      key: 'delete',
      label: '删除',
      type: 'danger',
      permission: 'DELETE /api/v2/device-access-profiles/:id',
      onClick: () => removeProfile(row)
    }
  ]
}

onMounted(load)
</script>

<template>
  <div>
    <FilterBar>
      <span class="ap-intro">管理共享 TCP/UDP 监听接入点、网关主动连接（Dial）、子设备部件类型映射与定时轮询指令帧。</span>
      <template #actions>
        <ui-button :loading="loading" @click="load"><RefreshCw />刷新</ui-button>
        <ui-button v-permission="'POST /api/v2/device-access-profiles'" type="primary" @click="openCreate">
          <Plus />新建平台接入点
        </ui-button>
      </template>
    </FilterBar>

    <DataTableCard :title="`平台接入点 · ${profiles.length} 个实例`" :error="loadError" @retry="load">
      <ui-table :data="profiles" :loading="loading" empty-text="暂无独立平台接入点（简单单端口产品可直接在产品模板内开启内置监听）">
        <ui-table-column label="接入点编号 / 产品" min-width="200">
          <template #default="{ row }">
            <b>{{ row.id }}</b>
            <small class="subline">{{ productMap.get(row.productId)?.name || row.productId }} · {{ row.protocolId }}@{{ row.protocolVersion }}</small>
          </template>
        </ui-table-column>
        <ui-table-column label="连接方式" width="140">
          <template #default="{ row }">
            {{ row.connectionMode === 'dial' ? '主动连接 (Dial)' : '被动监听 (Listen)' }} · {{ String(row.network || 'tcp').toUpperCase() }}
          </template>
        </ui-table-column>
        <ui-table-column label="监听 / 目标地址" min-width="190">
          <template #default="{ row }">
            <span>{{ row.connectionMode === 'dial' ? `${row.host}:${row.port}` : `${row.publicHost || row.host}:${row.port}` }}</span>
            <small v-if="row.connectionMode !== 'dial' && row.publicHost" class="subline">绑定 {{ row.host }}:{{ row.port }}</small>
            <small v-else-if="row.deviceId" class="subline">主设备：{{ row.deviceId }}</small>
          </template>
        </ui-table-column>
        <ui-table-column label="子设备/轮询" min-width="150">
          <template #default="{ row }">
            <span>子映射 {{ row.childProducts?.length || 0 }} · 轮询 {{ row.queries?.length || 0 }}</span>
            <small v-if="row.autoRegister" class="subline">允许自动发现注册</small>
          </template>
        </ui-table-column>
        <ui-table-column label="运行状态" width="130">
          <template #default="{ row }">
            <StatusDot :tone="runtimeTone(row.runtimeStatus)" :label="runtimeText(row.runtimeStatus)" />
            <small v-if="row.lastError" class="subline ap-err" :title="row.lastError">{{ row.lastError }}</small>
            <small v-else-if="row.lastSuccessAt" class="subline">{{ formatTime(row.lastSuccessAt) }}</small>
          </template>
        </ui-table-column>
        <ui-table-column v-if="can(['PUT /api/v2/device-access-profiles/:id', 'DELETE /api/v2/device-access-profiles/:id'])" label="操作" width="150" fixed="right" align="right">
          <template #default="{ row }"><RowActions :actions="rowActions(row)" /></template>
        </ui-table-column>
      </ui-table>
    </DataTableCard>

    <ui-dialog
      v-model="dialogOpen"
      :title="isEditing ? `编辑平台接入点 · ${form.id}` : '新建平台接入点'"
      width="min(760px, 95vw)"
      destroy-on-close
    >
      <ui-form label-position="top">
        <div class="ap-grid">
          <ui-form-item label="接入点编号" required>
            <ui-input v-model="form.id" :disabled="isEditing" placeholder="例如：gb26875_main_listener" />
          </ui-form-item>
          <ui-form-item label="关联产品模板" required>
            <ui-select v-model="form.productId" filterable placeholder="选择已绑定 TCP/UDP 协议包的产品" @update:model-value="syncProductBinding">
              <ui-option v-for="p in products" :key="p.id" :value="p.id" :label="`${p.name}（${p.id}）`" />
            </ui-select>
            <small v-if="bindingHint" class="subline">{{ bindingHint }}</small>
          </ui-form-item>
          <ui-form-item label="连接模式">
            <ui-select v-model="form.connectionMode">
              <ui-option value="listen" label="平台被动监听端口 (Listen)" />
              <ui-option value="dial" label="平台主动连接网关 (Dial)" />
            </ui-select>
          </ui-form-item>
          <ui-form-item label="传输协议">
            <ui-select v-model="form.network">
              <ui-option value="tcp" label="TCP" />
              <ui-option value="udp" label="UDP" />
            </ui-select>
          </ui-form-item>

          <template v-if="form.connectionMode === 'listen'">
            <ui-form-item label="本地绑定地址">
              <ui-input v-model="form.host" placeholder="0.0.0.0" />
            </ui-form-item>
            <ui-form-item label="对外接入地址 (PublicHost)" required>
              <ui-input v-model="form.publicHost" placeholder="提供给现场设备连入的 IP 或域名" />
            </ui-form-item>
            <ui-form-item label="监听端口" required>
              <ui-input-number v-model="form.port" :min="1" :max="65535" />
            </ui-form-item>
            <ui-form-item label="未知设备自动发现">
              <ui-switch v-model="form.autoRegister" active-text="开启" inactive-text="关闭" />
            </ui-form-item>
          </template>

          <template v-else>
            <ui-form-item label="目标主设备" required>
              <ui-select v-model="form.deviceId" filterable placeholder="选择该产品下已登记的网关/主设备">
                <ui-option v-for="d in dialCandidateDevices" :key="d.id" :value="d.id" :label="`${d.name || d.id}（${d.id}）`" />
              </ui-select>
            </ui-form-item>
            <ui-form-item label="远端设备地址" required>
              <ui-input v-model="form.host" placeholder="例如 192.168.10.50" />
            </ui-form-item>
            <ui-form-item label="远端端口" required>
              <ui-input-number v-model="form.port" :min="1" :max="65535" />
            </ui-form-item>
            <ui-form-item label="帧封装格式">
              <ui-select v-model="form.wireFormat">
                <ui-option value="modbus_tcp" label="标准 TCP / Modbus-TCP" />
                <ui-option value="rtu_over_tcp" label="串口透传 RTU-over-TCP" />
              </ui-select>
            </ui-form-item>
          </template>

          <ui-form-item label="空闲超时（秒）">
            <ui-input-number v-model="form.idleTimeoutSec" :min="5" :max="3600" />
          </ui-form-item>
          <ui-form-item label="启用状态">
            <ui-switch v-model="form.enabled" active-text="启用" inactive-text="停用" />
          </ui-form-item>
        </div>

        <section class="ap-subbox">
          <div class="ap-subbox__head">
            <h4>子设备部件类型映射（网关/消防主机下挂部件自动归属子产品）</h4>
            <ui-button size="small" plain @click="addChildMapping"><Plus />添加子产品映射</ui-button>
          </div>
          <div v-for="(item, idx) in form.childProducts" :key="idx" class="ap-subrow">
            <ui-input v-model="item.type" placeholder="协议上报部件类型码（如 smoke / temp_sensor）" />
            <ui-select v-model="item.productId" filterable placeholder="映射到的子设备产品模板">
              <ui-option v-for="p in products" :key="p.id" :value="p.id" :label="`${p.name}（${p.id}）`" />
            </ui-select>
            <ui-button size="small" type="danger" plain @click="form.childProducts.splice(idx, 1)"><Trash2 /></ui-button>
          </div>
        </section>

        <section class="ap-subbox">
          <div class="ap-subbox__head">
            <h4>定时主动轮询指令帧（由协议包 Encode 编码定期下发采集）</h4>
            <ui-button size="small" plain @click="addPollingQuery"><Plus />添加轮询任务</ui-button>
          </div>
          <div v-for="(q, idx) in form.queries" :key="idx" class="ap-subrow is-query">
            <ui-input v-model="q.type" placeholder="指令类型（如 read_registers）" />
            <ui-input-number v-model="q.intervalSec" :min="1" :max="86400" placeholder="间隔秒数" />
            <ui-input v-model="q.paramsJson" placeholder='参数 JSON，如 {"unitId":1,"address":0,"quantity":8}' />
            <ui-button size="small" type="danger" plain @click="form.queries.splice(idx, 1)"><Trash2 /></ui-button>
          </div>
        </section>
      </ui-form>

      <template #footer>
        <ui-button :disabled="saving" @click="dialogOpen = false">取消</ui-button>
        <ui-button type="primary" :loading="saving" @click="saveProfile">保存接入点</ui-button>
      </template>
    </ui-dialog>
  </div>
</template>

<style scoped>
.ap-intro {
  font-size: var(--font-size-sm);
  color: var(--text-secondary);
}
.ap-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
  gap: var(--space-3);
}
.ap-subbox {
  margin-top: var(--space-3);
  padding: var(--space-3);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface-muted, var(--surface));
}
.ap-subbox__head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--space-2);
  margin-bottom: var(--space-2);
}
.ap-subbox__head h4 {
  margin: 0;
  font-size: var(--font-size-sm);
}
.ap-subrow {
  display: grid;
  grid-template-columns: 1fr 1.2fr auto;
  gap: var(--space-2);
  margin-top: var(--space-2);
  align-items: center;
}
.ap-subrow.is-query {
  grid-template-columns: 170px 130px 1fr auto;
}
.subline {
  display: block;
  color: var(--text-muted);
  font-size: var(--font-size-xs);
}
.ap-err {
  color: var(--danger);
  max-width: 160px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
</style>
