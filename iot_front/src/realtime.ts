import { api, apiIfChanged, session } from './api'
import { permissionState, refreshPermissions, applyAccessVersion } from './permissions'
import type { EventSnapshot } from './types/api.ts'
import { pinia } from './stores/index.ts'
import { useRealtimeStore } from './stores/realtime.ts'
import type { MqttClient } from 'mqtt'

/** 以类 MQTT 主题和 JSON 字符串形式接收每条变更的告警或设备状态。 */
export type RealtimeHandler = (topic: string, body: string, meta?: { added: boolean }) => void

// 轮询间隔：页面可见 3 秒，后台 15 秒；连续失败按倍数退避，最长 60 秒。
const POLL_MS = 3000
const HIDDEN_POLL_MS = 15000
const MAX_BACKOFF_MS = 60000
// MQTT 凭据续签失败按 10 秒起倍数退避，最长 5 分钟；4xx 表示无权或配置问题，不再重试。
const BROKER_RETRY_MS = 10000
const MAX_BROKER_RETRY_MS = 300000

let client: MqttClient | undefined
let pollTimer: ReturnType<typeof setTimeout> | undefined
let brokerTimer: ReturnType<typeof setTimeout> | undefined
let generation = 0
let wakePoll: (() => void) | null = null

// 实时通道状态供外壳显示：connecting 首次连接中，ok 正常，retrying 连续失败正在退避重试，stopped 已停止。
// 状态保存在 Pinia 仓库，字段可直接读写。
export const realtimeStatus = useRealtimeStore(pinia)

// 立即重试一次，不等退避间隔。
export function retryRealtime() {
  wakePoll?.()
}

const pageHidden = () => Boolean(globalThis.document?.hidden)
function onVisibility() {
  if (!pageHidden()) wakePoll?.()
}

// 仅当告警新产生或触发次数/最新触发时间推进时才作为新报警推送，
// 保存核实结论、修改备注或状态变更（确认/关闭等）按更新事件派发，避免误弹实时报警框。
function isAlarmRaisedUpdate(prevPayload: string | undefined, next: any): boolean {
  const status = String(next?.status || 'ACTIVE')
    .trim()
    .toUpperCase()
  if (status !== 'ACTIVE') return false
  if (prevPayload) {
    try {
      const prev = JSON.parse(prevPayload)
      const prevStatus = String(prev?.status || '')
        .trim()
        .toUpperCase()
      const prevCount = Number(prev?.triggerCount || 0)
      const nextCount = Number(next?.triggerCount || 0)
      const prevAt = Number(prev?.lastTriggeredAt || 0)
      const nextAt = Number(next?.lastTriggeredAt || 0)
      if (prevStatus === 'ACTIVE' && nextCount <= prevCount && nextAt <= prevAt) return false
    } catch {
      /* 忽略格式异常的缓存快照 */
    }
    return true
  }
  const verifiedAt = Number(next?.disposition?.verifiedAt || 0)
  const triggeredAt = Number(next?.lastTriggeredAt || next?.firstTriggeredAt || 0)
  if (verifiedAt > 0 && triggeredAt > 0 && verifiedAt > triggeredAt) return false
  return true
}

export function stopRealtime() {
  generation++
  clearTimeout(pollTimer)
  clearTimeout(brokerTimer)
  globalThis.document?.removeEventListener?.('visibilitychange', onVisibility)
  wakePoll = null
  client?.end(true)
  client = undefined
  realtimeStatus.reset()
}

export async function startRealtime(onMessage?: RealtimeHandler) {
  stopRealtime()
  const run = generation
  let previous: Map<string, string> | null = null
  const brokerDelivered = new Map<string, { payload: string; expiresAt: number }>()
  const brokerMessage = (topic: string, payload: { toString(): string }) => {
    const body = payload.toString()
    try {
      const value = JSON.parse(body)
      const kind = topic.includes('/alarm/') ? 'alarm' : topic.includes('/device/state/') ? 'state' : topic.includes('/ui-action/') ? 'uiAction' : ''
      const id = kind === 'alarm' ? value.alarmId : kind === 'state' ? value.deviceId : kind === 'uiAction' ? value.id : ''
      if (id) {
        const key = `${kind}:${id}`
        const normalized = JSON.stringify(value)
        const delivered = brokerDelivered.get(key)
        if (previous?.get(key) === normalized || (delivered?.payload === normalized && delivered.expiresAt > Date.now())) return
        brokerDelivered.set(key, { payload: normalized, expiresAt: Date.now() + 10000 })
        while (brokerDelivered.size > 1000) brokerDelivered.delete(brokerDelivered.keys().next().value as string)
      }
    } catch {
      /* 其他 MQTT 主题不使用事件快照。 */
    }
    onMessage?.(topic, body)
  }
  // 所有账户均通过鉴权 API 接收权威告警。
  // Broker 可用性波动或令牌续签不得重置该快照。
  let etag = ''
  // 服务端仅返回自该游标以来发生变更的记录（delta）；游标不可用时回退为全量快照。
  let cursor = ''
  let polls = 0
  let overflow = false
  let deviceTotal: number | undefined
  let failures = 0
  let polling = false
  const schedule = () => {
    if (run !== generation) return
    const base = pageHidden() ? HIDDEN_POLL_MS : POLL_MS
    pollTimer = setTimeout(poll, failures ? Math.min(base * 2 ** failures, MAX_BACKOFF_MS) : base)
  }
  // 回到页面时立即刷新一次，不等后台的长间隔或失败退避。
  wakePoll = () => {
    if (polling || run !== generation) return
    clearTimeout(pollTimer)
    void poll()
  }
  globalThis.document?.addEventListener?.('visibilitychange', onVisibility)
  realtimeStatus.state = 'connecting'
  const poll = async () => {
    polling = true
    try {
      // 增量响应不会列出移出快照的记录；定期拉取全量快照以清理旧项，确保对比映射表大小受控。
      if (++polls % 100 === 0) cursor = ''
      const path = cursor ? `/api/v1/events?since=${encodeURIComponent(cursor)}` : '/api/v1/events'
      const result = await apiIfChanged<EventSnapshot>(path, etag)
      if (run !== generation) return
      failures = 0
      Object.assign(realtimeStatus, { state: 'ok', failures: 0, lastOk: Date.now() })
      if (!result.changed) {
        // 有限窗口之外的变更仍需周期性触发列表刷新失效。
        if (overflow && polls % 10 === 0) onMessage?.(`/iot/snapshot/refresh/${session.tenant}`, '{}')
      } else {
        etag = result.etag
        const data = result.data as EventSnapshot
        cursor = data.cursor || ''
        overflow = Boolean(data.truncated)
        applyAccessVersion(String(data.accessVersion ?? ''))
        permissionState.setPermissions(data.permissions || [])
        // 总数来自同一权限范围的分页查询；窗口轮转不代表新增设备，但大规模设备库增长时仍需通知。
        if (data.truncated && deviceTotal !== undefined && data.deviceTotal > deviceTotal) {
          onMessage?.(`/iot/device/added/${session.tenant}`, JSON.stringify({ total: data.deviceTotal }))
        }
        deviceTotal = data.deviceTotal
        const next = data.delta && previous ? new Map(previous) : new Map<string, string>()
        for (const [kind, values] of [
          ['alarm', data.alarms],
          ['state', data.devices]
        ] as const) {
          for (const value of values || []) {
            const key = kind + ':' + (value.alarmId || value.deviceId)
            const payload = JSON.stringify(value)
            next.set(key, payload)
            if (previous && previous.get(key) !== payload) {
              const delivered = brokerDelivered.get(key)
              // 只有在未截断的快照中，缺失记录才能确认为新增。
              const added = kind === 'state' && !previous.has(key) && !data.truncated
              if (added || delivered?.payload !== payload || delivered!.expiresAt <= Date.now()) {
                const topic =
                  kind === 'alarm'
                    ? `/iot/alarm/${isAlarmRaisedUpdate(previous.get(key), value) ? 'raised' : 'updated'}/${session.tenant}`
                    : `/iot/device/state/${session.tenant}`
                onMessage?.(topic, payload, { added })
              }
            }
          }
        }
        for (const action of data.uiActions || []) {
          const actionId = String(action.id || '')
          if (!actionId) continue
          const key = 'uiAction:' + actionId
          const payload = JSON.stringify(action)
          next.set(key, payload)
          if (previous && !previous.has(key)) {
            const delivered = brokerDelivered.get(key)
            if (!delivered || delivered.expiresAt <= Date.now()) {
              onMessage?.(`/iot/ui-action/${session.tenant}`, payload)
            }
          }
        }
        // 快照只是有界通知窗口，列表数据仍是权威来源；窗口溢出时通知列表刷新，而非凭空补全缺失行。
        if (data.truncated && previous) onMessage?.(`/iot/snapshot/refresh/${session.tenant}`, '{}')
        while (next.size > 1000) next.delete(next.keys().next().value as string)
        previous = next
        for (const [key, delivered] of brokerDelivered) {
          if (delivered.expiresAt <= Date.now()) brokerDelivered.delete(key)
        }
      }
    } catch (error: any) {
      if (run !== generation) return
      // 瞬时网络失败期间保留上次成功的快照。
      // 403 通常表示账户权限刚发生变更：先刷新权限再按退避间隔继续轮询；
      // 当账户不再拥有任何实时菜单时，由外壳停止本轮询，避免在此卡死导致后续会话漏弹告警。
      if (error.status === 403) await refreshPermissions().catch(() => {})
      if (run !== generation) return
      else if (error.status === 401) {
        polling = false
        realtimeStatus.state = 'stopped'
        return
      }
      failures++
      Object.assign(realtimeStatus, { state: 'retrying', failures })
    }
    polling = false
    schedule()
  }
  void poll()
  if (session.role !== 'admin') return

  // 管理员额外通过 MQTT 接收解析事件与规则界面联动动作。
  let brokerFailures = 0
  const connectBroker = async () => {
    try {
      const auth = await api('/api/v1/mqtt/token', { method: 'POST' })
      if (run !== generation) return
      // MQTT 客户端只有管理员需要，按需加载，不进入首屏包。
      const { default: mqttLib } = await import('mqtt')
      if (run !== generation) return
      client?.end(true)
      // clientId 仅作为连接标识，并非凭据；
      // 非 localhost 的 HTTP 源上 randomUUID 不可用，需提供降级生成方式。
      const id = globalThis.crypto?.randomUUID?.() || `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`
      const connection = mqttLib.connect(auth.websocketUrl, {
        username: auth.username,
        password: auth.token,
        clientId: `iot-web-${id}`,
        clean: true,
        reconnectPeriod: 3000,
        connectTimeout: 10000
      })
      client = connection
      connection.on('connect', () => {
        if (run === generation && client === connection) connection.subscribe(auth.subscriptions || [], { qos: 1 })
      })
      connection.on('message', (topic: string, payload: { toString(): string }) => {
        if (run === generation && client === connection) brokerMessage(topic, payload)
      })
      // 连接错误不影响 HTTP 告警送达；MQTT 自行重连。
      connection.on('error', () => {})
      brokerFailures = 0
      brokerTimer = setTimeout(connectBroker, Math.max(60000, ((auth.expiresIn || 900) - 90) * 1000))
    } catch (error: any) {
      if (run !== generation) return
      // 旧凭据即将过期；继续保留旧连接只会被 Broker 断开并用失效令牌反复重连。
      client?.end(true)
      client = undefined
      const status = Number(error?.status || 0)
      if (status >= 400 && status < 500 && status !== 408 && status !== 429) return
      brokerTimer = setTimeout(connectBroker, Math.min(BROKER_RETRY_MS * 2 ** brokerFailures++, MAX_BROKER_RETRY_MS))
    }
  }
  await connectBroker()
}
