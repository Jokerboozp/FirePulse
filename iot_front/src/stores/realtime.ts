import { defineStore } from 'pinia'
import { ref } from 'vue'

export type RealtimeState = 'idle' | 'connecting' | 'ok' | 'retrying' | 'stopped'

/**
 * 供应用外壳展示的实时通道状态（事件轮询与 MQTT Broker）：
 * connecting 首次连接中、ok 正常、retrying 连续失败退避重试中、stopped 已停止；由 realtime.ts 驱动更新。
 */
export const useRealtimeStore = defineStore('realtime', () => {
  const state = ref<RealtimeState>('idle')
  const failures = ref(0)
  /** 最近一次成功轮询或收到 Broker 消息的时间（Unix 毫秒时间戳）。 */
  const lastOk = ref(0)
  function reset() {
    state.value = 'idle'
    failures.value = 0
    lastOk.value = 0
  }
  return { state, failures, lastOk, reset }
})
