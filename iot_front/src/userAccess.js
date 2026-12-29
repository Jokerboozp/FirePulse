// 将可编辑字段与服务端管理的身份/会话字段隔离。
export function userAccessPayload(value = {}) {
  return {
    username: value.username || '',
    displayName: value.displayName || '',
    email: value.email || '',
    phone: value.phone || '',
    password: value.password || '',
    mustChangePassword: value.mustChangePassword !== false,
    enabled: value.enabled !== false,
    roleIds: [...(value.roleIds || [])],
    permissions: [...(value.permissions || [])],
    deviceScope: value.deviceScope || 'none',
    deviceIds: [...(value.deviceIds || [])],
    unitIds: [...(value.unitIds || [])]
  }
}
