export function alarmNavigation(raw) {
  let value = raw
  if (typeof raw === 'string') {
    try {
      value = JSON.parse(raw)
    } catch {
      /* 无效导航按普通列表处理 */
    }
  }
  return {
    deviceId: typeof value?.deviceId === 'string' ? value.deviceId.trim() : '',
    alarmId: typeof value?.alarmId === 'string' ? value.alarmId.trim() : ''
  }
}

export function dateBoundMs(dateStr, isEnd = false) {
  const s = String(dateStr || '').trim()
  if (!s) return 0
  const parsed = Date.parse(s.length === 10 ? `${s}T${isEnd ? '23:59:59.999' : '00:00:00.000'}` : s)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 0
}

export function alarmQuery(filters, page, pageSize) {
  const query = new URLSearchParams({
    status: filters.status || '',
    level: filters.level || '',
    page: String(page),
    pageSize: String(pageSize)
  })
  if (filters.deviceId) query.set('deviceId', filters.deviceId)
  if (filters.alarmType) query.set('alarmType', filters.alarmType)
  if (filters.rootCauseCategory) query.set('rootCauseCategory', filters.rootCauseCategory)
  const startMs = dateBoundMs(filters.startDate, false)
  const endMs = dateBoundMs(filters.endDate, true)
  if (startMs) query.set('start', String(startMs))
  if (endMs) query.set('end', String(endMs))
  return query
}
