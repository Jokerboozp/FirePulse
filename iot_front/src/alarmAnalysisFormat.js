import { formatTime } from './api'
import {
  alarmLevels,
  alarmSources,
  alarmStatuses,
  alarmTypes,
  categories,
  deviceRoles,
  dispositionResults,
  enabledStatuses,
  rootCauseCategories,
  tagType
} from './labels'

export const fieldLabels = {
  deviceCategory: '设备品类',
  category: '设备品类',
  faultCodes: '故障码词典',
  thingModelProperties: '物模型属性',
  code: '标识符',
  name: '名称',
  type: '数据类型',
  unit: '单位',
  min: '下限',
  max: '上限',
  categoryCounts: '根因分布',
  windowDays: '统计窗口（天）',
  windowMinutes: '统计窗口（分钟）',
  windowHours: '统计窗口（小时）',
  recentCases: '历史核实记录',
  alarmId: '告警编号',
  alarmLevel: '告警等级',
  alarmType: '告警类型',
  content: '告警内容',
  source: '告警来源',
  status: '状态',
  triggerCount: '触发次数',
  firstTriggeredAt: '首次发生',
  lastTriggeredAt: '最后发生',
  deviceId: '设备编号',
  deviceName: '设备名称',
  deviceType: '产品/模板',
  deviceRole: '设备角色',
  id: '编号',
  productId: '产品编号',
  productName: '产品名称',
  componentId: '部件编号',
  componentName: '部件名称',
  componentLocation: '部件位置',
  ruleId: '规则编号',
  ruleName: '规则名称',
  threshold: '阈值',
  condition: '触发条件',
  direct: '设备直报',
  tags: '设备标签',
  siteName: '所属单位',
  buildingName: '所属建筑',
  floorName: '所属楼层',
  location: '安装位置',
  rootCauseCategory: '根因分类',
  rootCauseDetail: '核实详情',
  result: '核实结论',
  verifiedAt: '核实时间',
  verifiedBy: '核实人',
  notes: '备注说明',
  matchScope: '匹配范围',
  triggeredLocalHour: '触发时段（时）',
  timePeriodHint: '时段特征',
  last30dAlarms: '近30天告警数',
  last30dFalseAlarms: '近30天误报数',
  last30dRealFires: '近30天真实火警',
  samples: '样本数',
  count: '样本数',
  firstValue: '起始值',
  lastValue: '最近值',
  minValue: '最低值',
  maxValue: '最高值',
  delta: '变化量',
  property: '测点',
  value: '数值',
  ts: '时间',
  timestamp: '时间',
  concurrentPeerAlarms: '并发关联告警',
  sameBuildingPeers: '同楼关联告警',
  peers: '关联设备',
  sameBuilding: '是否同楼',
  hint: '排查提示',
  devicesNearby: '周边设备数',
  scope: '关联范围',
  total: '告警总数',
  items: '记录明细',
  sameTypeAlarms: '同类告警数',
  verified: '已核实数',
  byResult: '核实结论分布',
  disposition: '当前处置',
  images: '抓拍图片',
  signal: '信号强度',
  offlineCount: '离线次数',
  online: '是否在线'
}

export const enumLabels = {
  ...alarmTypes,
  ...alarmLevels,
  ...alarmStatuses,
  ...alarmSources,
  ...enabledStatuses,
  ...deviceRoles,
  ...categories,
  ...dispositionResults,
  ...rootCauseCategories,
  same_device: '同一设备',
  same_alarm_type: '同类告警',
  number: '数值',
  integer: '整数',
  float: '浮点',
  double: '浮点',
  string: '文本',
  boolean: '布尔',
  bool: '布尔',
  enum: '枚举',
  rule: '规则触发'
}

const skippedKeys = new Set(['contextType'])

export function fieldLabel(key) {
  return fieldLabels[key] || key
}

export function isTimestampField(key, value) {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 1e12) return false
  return key.endsWith('At') || key === 'ts' || key === 'timestamp' || key === 'time'
}

export function formatScalar(key, value) {
  if (value == null || value === '') return '—'
  if (typeof value === 'boolean') return value ? '是' : '否'
  if (isTimestampField(key, value)) return formatTime(value)
  if (typeof value === 'number') {
    if (key === 'windowDays') return `${value} 天`
    if (key === 'windowMinutes') return `${value} 分钟`
    if (key === 'windowHours') return `${value} 小时`
    if (key === 'triggeredLocalHour') return `${String(value).padStart(2, '0')}:00`
    return Number.isInteger(value) ? String(value) : Number(value.toFixed(3)).toString()
  }
  const str = String(value).trim()
  return enumLabels[str] || enumLabels[str.toUpperCase()] || str
}

function isEmptyObject(v) {
  return Boolean(v) && typeof v === 'object' && !Array.isArray(v) && Object.keys(v).length === 0
}

function isPropertyHistoryArray(data) {
  return (
    Array.isArray(data) &&
    data.length > 0 &&
    data.every(item => item && typeof item === 'object' && ('property' in item || 'stats1h' in item || 'stats24h' in item))
  )
}

function buildChartFromRecent(item) {
  const raw = Array.isArray(item.recent10m) ? item.recent10m : Array.isArray(item.points) ? item.points : []
  const points = raw
    .map(p => [Number(p.timestamp ?? p.ts ?? 0), Number(p.value)])
    .filter(([t, v]) => Number.isFinite(t) && t > 0 && Number.isFinite(v))
    .sort((a, b) => a[0] - b[0])
  if (points.length < 2) return null
  const vals = points.map(p => p[1])
  const titleName = item.name && item.property && item.name !== item.property ? `${item.name} (${item.property})` : item.name || item.property
  return {
    deviceId: titleName || '测点',
    property: item.unit ? `单位 ${item.unit}` : '近期采样',
    count: points.length,
    first: vals[0],
    min: Math.min(...vals),
    max: Math.max(...vals),
    latest: vals[vals.length - 1],
    points
  }
}

function buildChartFromPointsObject(data) {
  if (!data || typeof data !== 'object' || Array.isArray(data) || !Array.isArray(data.points)) return null
  const points = data.points
    .map(p => [Number(p.ts ?? p.timestamp ?? 0), Number(p.value)])
    .filter(([t, v]) => Number.isFinite(t) && t > 0 && Number.isFinite(v))
    .sort((a, b) => a[0] - b[0])
  if (points.length < 2) return null
  const vals = points.map(p => p[1])
  return {
    deviceId: data.name || data.property || '测点',
    property: data.unit ? `单位 ${data.unit}` : '采样趋势',
    count: points.length,
    first: vals[0],
    min: Math.min(...vals),
    max: Math.max(...vals),
    latest: vals[vals.length - 1],
    points
  }
}

function formatNumWithUnit(value, unit) {
  if (value == null || !Number.isFinite(Number(value))) return '—'
  const n = Number(value)
  const text = Number.isInteger(n) ? String(n) : Number(n.toFixed(2)).toString()
  return unit ? `${text} ${unit}` : text
}

function normalizePropertyMetrics(list) {
  return list.map((item, idx) => ({
    key: item.property || String(idx),
    title: item.name || item.property || `测点 ${idx + 1}`,
    code: item.property || '',
    unit: item.unit || '',
    latestValue: item.latest ? formatNumWithUnit(item.latest.value, item.unit) : '—',
    latestTime: item.latest?.timestamp ? formatTime(item.latest.timestamp) : '',
    stats1h: item.stats1h?.count
      ? {
          count: item.stats1h.count,
          mean: formatNumWithUnit(item.stats1h.mean, item.unit),
          range: `${formatNumWithUnit(item.stats1h.min, item.unit)} ~ ${formatNumWithUnit(item.stats1h.max, item.unit)}`
        }
      : null,
    stats24h: item.stats24h?.count
      ? {
          count: item.stats24h.count,
          mean: formatNumWithUnit(item.stats24h.mean, item.unit),
          range: `${formatNumWithUnit(item.stats24h.min, item.unit)} ~ ${formatNumWithUnit(item.stats24h.max, item.unit)}`
        }
      : null,
    chart: buildChartFromRecent(item)
  }))
}

function summarizeEvidence(ev, structured) {
  const d = ev.data
  if (structured.kind === 'propertyHistory') return `${structured.metrics.length} 个测点`
  if (ev.key === 'verifiedRootCauseMemory') {
    const count = Array.isArray(d?.recentCases) ? d.recentCases.length : 0
    return count ? `${count} 条历史案例` : '暂无案例'
  }
  if (ev.key === 'protocolSemantics') {
    const propsCount = Array.isArray(d?.thingModelProperties) ? d.thingModelProperties.length : 0
    const faultsCount = Array.isArray(d?.faultCodes) ? d.faultCodes.length : 0
    const parts = []
    if (d?.deviceCategory) parts.push(formatScalar('deviceCategory', d.deviceCategory))
    if (propsCount) parts.push(`${propsCount} 项属性`)
    if (faultsCount) parts.push(`${faultsCount} 条故障码`)
    return parts.join(' · ')
  }
  if (ev.key === 'siteAlarms') {
    const total = Number(d?.total ?? (Array.isArray(d?.items) ? d.items.length : 0))
    return `${d?.scope || '周边'} ${total} 条告警`
  }
  if (ev.key === 'waterSystemCorrelation') {
    const peers = Number(d?.concurrentPeerAlarms ?? 0)
    return peers ? `${peers} 条并发关联` : '无并发关联'
  }
  if (ev.key === 'dispositionHistory') {
    return `已核实 ${Number(d?.verified ?? 0)} / ${Number(d?.sameTypeAlarms ?? 0)}`
  }
  if (ev.key === 'device' && d?.status) {
    return formatScalar('status', d.status)
  }
  if (ev.key === 'alarm' && d?.alarmLevel) {
    return `${formatScalar('alarmLevel', d.alarmLevel)}级 · ${formatScalar('status', d.status)}`
  }
  if (structured.tables.length) {
    const total = structured.tables.reduce((sum, t) => sum + t.rows.length, 0)
    return `${total} 条记录`
  }
  return structured.scalars.length ? `${structured.scalars.length} 项` : ''
}

function buildCaseCard(item) {
  const title = item.deviceName || item.deviceId || item.name || item.alarmId || '记录'
  const badge = item.result ? formatScalar('result', item.result) : item.status ? formatScalar('status', item.status) : ''
  const badgeType = item.result
    ? item.result === 'REAL_FIRE'
      ? 'danger'
      : item.result === 'FALSE_ALARM'
        ? 'warning'
        : 'info'
    : tagType(item.status)
  const meta = []
  if (item.alarmType) meta.push(formatScalar('alarmType', item.alarmType))
  if (item.matchScope) meta.push(formatScalar('matchScope', item.matchScope))
  if (item.rootCauseCategory) meta.push(formatScalar('rootCauseCategory', item.rootCauseCategory))
  const timeVal = item.verifiedAt ?? item.lastTriggeredAt ?? item.firstTriggeredAt ?? item.ts ?? item.timestamp
  if (timeVal) meta.push(formatTime(timeVal))
  const detail = item.rootCauseDetail || item.notes || item.content || item.description || ''
  return { title, badge, badgeType, meta: meta.join(' · '), detail }
}

function parseObjectData(data) {
  const scalars = []
  const hints = []
  const tables = []
  const cards = []
  const chart = buildChartFromPointsObject(data)

  function collect(obj, prefix = '') {
    for (const [key, val] of Object.entries(obj || {})) {
      if (skippedKeys.has(key) || val == null || val === '' || key === 'points') continue
      if (isEmptyObject(val)) continue
      const label = prefix ? `${prefix} · ${fieldLabel(key)}` : fieldLabel(key)
      if (key === 'hint' && typeof val === 'string') {
        hints.push(val)
        continue
      }
      if (Array.isArray(val)) {
        if (!val.length) {
          scalars.push({ label, value: '无' })
          continue
        }
        const allObjects = val.every(item => item && typeof item === 'object' && !Array.isArray(item))
        if (!allObjects) {
          scalars.push({ label, value: val.map(v => formatScalar(key, v)).join('、') })
          continue
        }
        if (key === 'thingModelProperties') {
          tables.push({
            key,
            title: label,
            columns: [
              { key: 'name', label: '属性名称' },
              { key: 'code', label: '标识符' },
              { key: 'type', label: '类型' },
              { key: 'unit', label: '单位 / 范围' }
            ],
            rows: val.map(item => ({
              name: item.name || item.code || '—',
              code: item.code || '—',
              type: formatScalar('type', item.type),
              unit:
                item.min != null || item.max != null
                  ? `${item.unit ? item.unit + ' · ' : ''}${item.min ?? '—'} ~ ${item.max ?? '—'}`
                  : item.unit || '—'
            }))
          })
          continue
        }
        if (key === 'faultCodes') {
          tables.push({
            key,
            title: label,
            columns: [
              { key: 'code', label: '故障码' },
              { key: 'name', label: '说明' },
              { key: 'hint', label: '排查建议' }
            ],
            rows: val.map(item => ({
              code: item.code ?? '—',
              name: item.name || item.meaning || item.description || '—',
              hint: item.hint || item.suggestion || '—'
            }))
          })
          continue
        }
        if (['recentCases', 'items', 'peers'].includes(key)) {
          cards.push({
            key,
            title: label,
            items: val.map(buildCaseCard)
          })
          continue
        }
        const colKeys = [...new Set(val.flatMap(item => Object.keys(item)).filter(k => !skippedKeys.has(k)))].slice(0, 5)
        tables.push({
          key,
          title: label,
          columns: colKeys.map(k => ({ key: k, label: fieldLabel(k) })),
          rows: val.map(item => {
            const row = {}
            for (const k of colKeys) row[k] = formatScalar(k, item[k])
            return row
          })
        })
        continue
      }
      if (typeof val === 'object') {
        const entries = Object.entries(val).filter(([, v]) => v != null && v !== '' && typeof v !== 'object')
        if (['categoryCounts', 'byResult', 'tags'].includes(key) && entries.length) {
          scalars.push({
            label,
            value: entries.map(([k, v]) => `${formatScalar(k, k)}: ${formatScalar(k, v)}`).join(' · '),
            wide: entries.length > 2
          })
          continue
        }
        collect(val, key === 'details' ? '' : label)
        continue
      }
      const formatted = formatScalar(key, val)
      scalars.push({
        label,
        value: formatted,
        wide: formatted.length > 28 || key === 'content' || key === 'notes' || key === 'rootCauseDetail'
      })
    }
  }

  collect(data)
  return { kind: 'object', scalars, hints, tables, cards, chart }
}

export function formatEvidenceItem(ev) {
  const structured = isPropertyHistoryArray(ev.data)
    ? { kind: 'propertyHistory', metrics: normalizePropertyMetrics(ev.data), scalars: [], hints: [], tables: [], cards: [], chart: null }
    : Array.isArray(ev.data)
      ? parseObjectData({ items: ev.data })
      : parseObjectData(ev.data || {})
  return {
    ...ev,
    structured,
    badge: summarizeEvidence(ev, structured)
  }
}
