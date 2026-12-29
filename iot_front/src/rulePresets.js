export function ruleForm(rule) {
  return {
    id: rule?.id || '',
    name: rule?.name || '',
    description: rule?.description || '',
    alarmType: rule?.alarmType || 'FIRE_RISK',
    level: rule?.level || 'HIGH',
    productId: rule?.productId || '',
    match: rule?.match || 'all',
    expression: rule?.expression || '',
    durationSeconds: Number(rule?.durationSeconds) || 0,
    cooldownSeconds: Number(rule?.cooldownSeconds) || 0,
    activeStart: rule?.activeStart || '',
    activeEnd: rule?.activeEnd || '',
    enabled: rule?.enabled ?? true
  }
}

export const conditionOperators = [
  { label: '大于 (>)', value: '>' },
  { label: '大于等于 (>=)', value: '>=' },
  { label: '小于 (<)', value: '<' },
  { label: '小于等于 (<=)', value: '<=' },
  { label: '等于 (==)', value: '==' },
  { label: '不等于 (!=)', value: '!=' },
  { label: '包含 (contains)', value: 'contains' },
  { label: '字段存在 (exists)', value: 'exists' }
]

export const actionTypes = [
  { label: '[现场] 平面图定位高亮', value: 'LOCATE_FLOORPLAN', needsDevice: true, hint: '自动跳转平面监控并高亮目标设备所在楼层与点位' },
  { label: '[现场] 设备进入检修静默', value: 'MAINTENANCE_SILENCE', needsDevice: true, hint: '服务端将目标设备设为检修静默，抑制重复告警风暴且保留数据采集' },
  { label: '[现场] 停用设备', value: 'DISABLE_DEVICE', needsDevice: true, hint: '服务端自动停用目标设备并级联置为离线，快速止损' },
  { label: '[现场] 查询特定设备', value: 'QUERY_DEVICE', needsDevice: true, hint: '自动打开目标设备（如关联水泵/网关）详情排查实时状态' },
  { label: '[现场] 自动触发 AI 告警归因', value: 'TRIGGER_AI_DIAGNOSIS', hint: '服务端自动启动云端 AI 根因分析并生成现场排查建议（无人值守生效）' },
  { label: '[现场] 自动抓拍关联摄像头留证', value: 'CAPTURE_CAMERA_SNAPSHOT', hint: '服务端自动抓拍告警关联摄像头的现场画面，写入告警附件留证（需启用视频模块）' },
  { label: '[现场] 自动录制关联摄像头短录像', value: 'RECORD_CAMERA_CLIP', hint: '服务端自动录制告警关联摄像头的 15–60 秒 MP4 短录像，写入告警附件留证（需启用视频模块）' },
  { label: '[复盘] 自动留存复盘证据包', value: 'SNAPSHOT_EVIDENCE', needsDevice: true, needsWindow: true, hint: '服务端自动抓取告警时段原始报文与遥测快照，固化为告警附件永久留存' },
  { label: '[复盘] 下载时段日志到本地', value: 'DOWNLOAD_LOGS', needsDevice: true, needsWindow: true, hint: '值班在线时自动打包下载告警前指定时段的原始报文 ZIP 到本地' },
  { label: '[复盘] 查看告警时段原始报文', value: 'OPEN_RAW_WINDOW', needsDevice: true, needsWindow: true, hint: '自动跳转原始报文并预填设备与告警时段，便于查看解析与回放' },
  { label: '[页面] 打开业务页面', value: 'OPEN_PAGE', hint: '自动跳转到指定平台页面并附带告警/设备上下文' }
]

export const actionMetaByType = Object.fromEntries(actionTypes.map(item => [item.value, item]))

export const logWindowOptions = [
  { label: '告警前 5 分钟', value: 5 },
  { label: '告警前 15 分钟', value: 15 },
  { label: '告警前 30 分钟', value: 30 },
  { label: '告警前 1 小时', value: 60 },
  { label: '告警前 3 小时', value: 180 },
  { label: '告警前 24 小时', value: 1440 }
]

export const silenceDurationOptions = [
  { label: '静默 15 分钟', value: 15 },
  { label: '静默 30 分钟', value: 30 },
  { label: '静默 1 小时', value: 60 },
  { label: '静默 2 小时', value: 120 },
  { label: '静默 4 小时', value: 240 },
  { label: '静默 24 小时', value: 1440 }
]

export const clipDurationOptions = [
  { label: '录制 15 秒', value: 15 },
  { label: '录制 30 秒', value: 30 },
  { label: '录制 60 秒', value: 60 }
]

export const actionPages = [
  { label: '告警中心', value: 'alarms' },
  { label: '平面监控', value: 'floorplan' },
  { label: '设备管理', value: 'devices' },
  { label: '智能巡检', value: 'inspection' },
  { label: '原始报文', value: 'raw' }
]

const supportedVisualActionTypes = new Set(actionTypes.map(item => item.value))

export const fireRulePresets = [
  {
    key: 'smoke_fire',
    label: '光电烟感火灾告警',
    data: {
      name: '光电烟感火灾告警',
      description: '感烟探测器触发烟雾报警或浓度超限，恢复正常后自动消警',
      alarmType: 'SMOKE_DETECTED',
      level: 'CRITICAL',
      match: 'any',
      conditions: [
        { field: 'smoke', operator: '==', value: true },
        { field: 'smoke_density', operator: '>', value: 0.5 }
      ],
      recovery: [{ field: 'smoke', operator: '==', value: false }],
      actions: [{ type: 'OPEN_PAGE', page: 'alarms' }],
      durationSeconds: 0,
      cooldownSeconds: 60
    }
  },
  {
    key: 'water_pressure_low',
    label: '消防管网欠压预警',
    data: {
      name: '消防管网欠压预警',
      description: '消火栓/喷淋管网压力低于 150 kPa 持续 30 秒触发，压力恢复至 200 kPa 自动恢复',
      alarmType: 'WATER_PRESSURE_LOW',
      level: 'HIGH',
      match: 'all',
      conditions: [{ field: 'pressure_kpa', operator: '<', value: 150 }],
      recovery: [{ field: 'pressure_kpa', operator: '>=', value: 200 }],
      actions: [{ type: 'OPEN_PAGE', page: 'alarms' }],
      durationSeconds: 30,
      cooldownSeconds: 300
    }
  },
  {
    key: 'water_tank_low',
    label: '消防水箱低液位告警',
    data: {
      name: '消防水箱低液位告警',
      description: '屋顶消防水箱液位低于 1.5m 持续 60 秒触发预警',
      alarmType: 'WATER_PRESSURE_LOW',
      level: 'MEDIUM',
      match: 'all',
      conditions: [{ field: 'water_level', operator: '<', value: 1.5 }],
      recovery: [{ field: 'water_level', operator: '>=', value: 1.8 }],
      actions: [],
      durationSeconds: 60,
      cooldownSeconds: 300
    }
  },
  {
    key: 'electrical_leakage',
    label: '电气火灾剩余电流超限',
    data: {
      name: '电气火灾剩余电流超限',
      description: '配电回路剩余电流达到 500mA 立即触发高危电气火灾告警',
      alarmType: 'ELECTRICAL_FIRE',
      level: 'CRITICAL',
      match: 'all',
      conditions: [{ field: 'residual_current', operator: '>=', value: 500 }],
      recovery: [{ field: 'residual_current', operator: '<', value: 300 }],
      actions: [{ type: 'OPEN_PAGE', page: 'alarms' }],
      durationSeconds: 0,
      cooldownSeconds: 120
    }
  },
  {
    key: 'cable_overtemp',
    label: '电气火灾线缆超温告警',
    data: {
      name: '电气火灾线缆超温告警',
      description: '线缆温度超过 85℃ 持续 15 秒触发高危告警，降至 60℃ 以下自动恢复',
      alarmType: 'ELECTRICAL_FIRE',
      level: 'HIGH',
      match: 'all',
      conditions: [{ field: 'temperature', operator: '>=', value: 85 }],
      recovery: [{ field: 'temperature', operator: '<', value: 60 }],
      actions: [],
      durationSeconds: 15,
      cooldownSeconds: 180
    }
  },
  {
    key: 'gas_leak',
    label: '可燃气体泄漏告警',
    data: {
      name: '可燃气体泄漏告警',
      description: '可燃气体浓度达到 25 ppm 触发严重告警，低于 10 ppm 自动恢复',
      alarmType: 'GAS_LEAK',
      level: 'CRITICAL',
      match: 'all',
      conditions: [{ field: 'gas_ppm', operator: '>=', value: 25 }],
      recovery: [{ field: 'gas_ppm', operator: '<', value: 10 }],
      actions: [{ type: 'OPEN_PAGE', page: 'alarms' }],
      durationSeconds: 0,
      cooldownSeconds: 60
    }
  }
]

export function parseScalar(raw) {
  const s = String(raw ?? '').trim()
  if (s === 'true') return true
  if (s === 'false') return false
  if (s !== '' && !Number.isNaN(Number(s))) return Number(s)
  return s
}

export function normalizeConditions(conditions, defaultOp) {
  if (!Array.isArray(conditions)) return []
  return conditions.map(c => ({ field: c.field || '', operator: c.operator || defaultOp, value: c.value ?? '' }))
}

export function normalizeVisualAction(a = {}) {
  const type = String(a.type || 'LOCATE_FLOORPLAN').trim().toUpperCase()
  return {
    type: supportedVisualActionTypes.has(type) ? type : 'OPEN_PAGE',
    page: a.page || 'alarms',
    deviceId: a.deviceId || '',
    windowMinutes: Number(a.windowMinutes) || 30,
    durationMinutes: Number(a.durationMinutes) || 60,
    durationSeconds: Number(a.durationSeconds) || 30
  }
}

export function serializeCondition(c, defaultOp) {
  return {
    field: String(c.field).trim(),
    operator: c.operator || defaultOp,
    value: c.operator === 'exists' ? true : parseScalar(c.value)
  }
}

export function serializeVisualAction(a) {
  const type = String(a?.type || '').trim().toUpperCase()
  if (type === 'OPEN_PAGE') return a.page ? { type: 'OPEN_PAGE', page: a.page } : null
  if (type === 'TRIGGER_AI_DIAGNOSIS' || type === 'CAPTURE_CAMERA_SNAPSHOT') return { type }
  if (type === 'RECORD_CAMERA_CLIP') {
    const durationSeconds = Math.min(60, Math.max(10, Number(a.durationSeconds) || 30))
    return { type, durationSeconds }
  }
  const deviceId = String(a.deviceId || '').trim()
  if (type === 'DISABLE_DEVICE' || type === 'QUERY_DEVICE' || type === 'LOCATE_FLOORPLAN') {
    return deviceId ? { type, deviceId } : { type }
  }
  if (type === 'MAINTENANCE_SILENCE') {
    const durationMinutes = Math.min(10080, Math.max(1, Number(a.durationMinutes) || 60))
    return deviceId ? { type, deviceId, durationMinutes } : { type, durationMinutes }
  }
  if (type === 'SNAPSHOT_EVIDENCE' || type === 'DOWNLOAD_LOGS' || type === 'OPEN_RAW_WINDOW') {
    const windowMinutes = Math.min(10080, Math.max(1, Number(a.windowMinutes) || 30))
    return deviceId ? { type, deviceId, windowMinutes } : { type, windowMinutes }
  }
  return null
}
