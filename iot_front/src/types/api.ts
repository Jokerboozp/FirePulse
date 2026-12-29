// 平台 API 的响应结构，与 Go 处理器输出逐字段对应，仅列出前端实际读取的字段。

/** run.completed / run.failed 上报的 Token 用量（model.AIUsage）。 */
export interface AIUsage {
  inputTokens: number
  outputTokens: number
  cacheReadTokens: number
  reasoningTokens: number
}

/** AI 工作流运行的单条 SSE 事件（ports.AIWorkflowEvent）。 */
export interface AIWorkflowEvent {
  type: string
  runId?: string
  workflowId?: string
  workflowVersion?: string
  model?: string
  text?: string
  delta?: string
  answer?: string
  message?: string
  tool?: string
  callId?: string
  status?: string
  success?: boolean
  code?: string
  data?: Record<string, unknown>
  usage?: AIUsage
  toolCalls?: number
}

/** GET /api/v1/events：自游标以来发生变更的告警与设备状态。 */
export interface EventSnapshot {
  alarms: Record<string, unknown>[]
  devices: Record<string, unknown>[]
  uiActions?: Record<string, unknown>[]
  deviceTotal: number
  permissions: string[]
  accessVersion: number
  /** 为 true 时表示仅包含自请求游标以来变更的记录。 */
  delta: boolean
  truncated: boolean
  snapshotLimit: number
  cursor: string
}

/** 由 problem() 与 problemCode() 输出的 RFC 7807 风格错误体。 */
export interface ProblemBody {
  type?: string
  title?: string
  status?: number
  detail?: string
  /** ROLE_DENIED、DEVICE_SCOPE_DENIED、AI_REQUEST_REJECTED 等业务错误码。 */
  code?: string
  /** 服务端错误日志追踪标识（failure()）。 */
  traceId?: string
}
