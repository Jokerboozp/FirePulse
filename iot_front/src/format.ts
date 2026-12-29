// 界面上的时间、数量与大小格式，集中在这里，各页面显示一致。

/** 将时间（毫秒时间戳、ISO 字符串或 Date）格式化为本地 24 小时制；空值或无效值返回 `empty`。 */
export function formatTime(value: unknown, empty = '—'): string {
  if (value == null || value === '' || value === 0) return empty
  const date = value instanceof Date ? value : new Date(typeof value === 'string' && !/^\d+$/.test(value) ? value : Number(value))
  return Number.isNaN(date.getTime()) ? empty : date.toLocaleString('zh-CN', { hour12: false })
}

/** 带千分位分隔符的整数计数。 */
export function formatCount(value: unknown): string {
  return Number(value || 0).toLocaleString('zh-CN')
}

/** 字节大小格式化：小于 1 KB 显示为“字节”，其余依次显示 KB、MB、GB。 */
export function formatBytes(value: unknown): string {
  const size = Number(value || 0)
  if (size < 1024) return `${size} 字节`
  if (size < 1024 ** 2) return `${(size / 1024).toFixed(1)} KB`
  if (size < 1024 ** 3) return `${(size / 1024 ** 2).toFixed(1)} MB`
  return `${(size / 1024 ** 3).toFixed(2)} GB`
}
