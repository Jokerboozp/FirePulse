import { onBeforeUnmount, onMounted } from 'vue'

// 实时事件：App 把轮询或 MQTT 收到的消息按主题分类后以 iot:realtime 派发。
// kind 是事件类别，data 是解析后的消息体（无法解析时为 null），topic 与 payload 保留原文。

export type RealtimeKind = 'alarm' | 'state' | 'deviceAdded' | 'refresh' | 'uiAction' | 'parsed' | 'other'

export interface RealtimeEvent {
  kind: RealtimeKind
  topic: string
  payload: string
  data: any
  /** 当消息指定了目标设备时，对应设备编号。 */
  deviceId: string
  /** 标识该设备状态记录是否为首次出现。 */
  added: boolean
}

export function realtimeKind(topic: string): RealtimeKind {
  if (topic.includes('/alarm/')) return 'alarm'
  if (topic.includes('/device/state/')) return 'state'
  if (topic.includes('/device/added/')) return 'deviceAdded'
  if (topic.includes('/snapshot/refresh/')) return 'refresh'
  if (topic.includes('/ui-action/')) return 'uiAction'
  if (topic.includes('/parsed/')) return 'parsed'
  return 'other'
}

export function toRealtimeEvent(topic: string, payload: unknown, added = false): RealtimeEvent {
  const text = typeof payload === 'string' ? payload : JSON.stringify(payload ?? '')
  let data: any
  try {
    data = typeof payload === 'string' ? JSON.parse(payload) : (payload ?? null)
  } catch {
    data = null
  }
  const deviceId = data && typeof data === 'object' && typeof data.deviceId === 'string' ? data.deviceId : ''
  return { kind: realtimeKind(topic), topic, payload: text, data, deviceId, added: Boolean(added) }
}

/**
 * 在组件挂载期间，按指定类别将实时事件回调给 handler。
 * 配置 debounce（毫秒）后会在事件流短暂静默时合并派发；若 handler 返回 false
 * （例如列表仍在加载中），会在下一个防抖周期后再次回调。
 */
export function useRealtime(
  kinds: RealtimeKind[],
  handler: (events: RealtimeEvent[]) => unknown,
  { debounce = 0 }: { debounce?: number } = {}
) {
  let pending: RealtimeEvent[] = []
  let timer: ReturnType<typeof setTimeout> | 0 = 0
  let active = false
  const flush = () => {
    timer = 0
    if (!active) return
    const events = pending
    pending = []
    if (handler(events) === false && active) {
      pending = events.concat(pending)
      timer = setTimeout(flush, debounce)
    }
  }
  const listener = (event: Event) => {
    const detail = (event as CustomEvent<RealtimeEvent>).detail
    if (!detail || !kinds.includes(detail.kind)) return
    if (!debounce) {
      handler([detail])
      return
    }
    pending.push(detail)
    if (!timer) timer = setTimeout(flush, debounce)
  }
  onMounted(() => {
    active = true
    window.addEventListener('iot:realtime', listener)
  })
  onBeforeUnmount(() => {
    active = false
    window.removeEventListener('iot:realtime', listener)
    if (timer) clearTimeout(timer)
    pending = []
  })
}
