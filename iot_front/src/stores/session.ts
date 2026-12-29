import { defineStore } from 'pinia'
import { computed, ref } from 'vue'
import { api, session as storage, type LoginResult } from '../api.ts'

/** 当前登录身份信息；未登录时各字段为空字符串。 */
export interface Identity {
  tenant: string
  user: string
  role: string
  /** 平台用户的角色名称列表；内置管理员为空。 */
  roleNames: string[]
}

function savedPermissions(): string[] | null {
  try {
    const value = JSON.parse(localStorage.getItem('iot_permissions') || 'null')
    return Array.isArray(value) ? value : null
  } catch {
    return null
  }
}

// 存放在 store 之外的状态（AI 对话、告警队列等）在此注册清理回调，退出登录时统一执行。
const resetHandlers = new Set<() => void>()

/**
 * 当前登录会话：身份信息、生效权限及授权版本。
 * 令牌本身保存在 localStorage（api.ts 每次请求时读取），同时便于其他标签页感知登录与退出。
 */
export const useSessionStore = defineStore('session', () => {
  const authenticated = ref(Boolean(storage.token))
  const identity = ref<Identity>({ tenant: storage.tenant, user: storage.user, role: storage.role, roleNames: [] })
  const items = ref<string[]>(savedPermissions() || (storage.role === 'admin' ? ['*'] : []))
  /** 服务端已确认本次会话的权限后置为 true。 */
  const ready = ref(false)
  const accessVersion = ref(storage.accessVersion)
  const enabledMenus = ref<string[] | null>(null)
  const capabilities = ref<Record<string, unknown> | null>(null)

  const isAdmin = computed(() => identity.value.role === 'admin')

  function menuEnabled(page: string): boolean {
    if (!enabledMenus.value) return true
    const target = page === 'wallboard' ? 'dashboard' : page
    return enabledMenus.value.includes(target)
  }

  function can(permission: string | string[]): boolean {
    if (Array.isArray(permission)) return permission.some(can)
    if (permission === 'menu:wallboard') return can('menu:dashboard')
    if (permission.startsWith('menu:') && !menuEnabled(permission.slice(5))) {
      return false
    }
    if (items.value.includes('*')) return true
    return items.value.includes(permission)
  }

  function applyAccessVersion(value = '') {
    localStorage.setItem('iot_access_version', value)
    accessVersion.value = value
  }

  function setPermissions(values: string[]) {
    items.value = values
    ready.value = true
    localStorage.setItem('iot_permissions', JSON.stringify(values))
  }

  function applyCapabilities(caps: Record<string, unknown> | null) {
    if (!caps) return
    capabilities.value = caps
    enabledMenus.value = Array.isArray(caps.enabledMenus) ? (caps.enabledMenus as string[]) : null
  }

  async function fetchCapabilities(): Promise<Record<string, unknown> | null> {
    try {
      return await api('/api/v1/capabilities')
    } catch {
      /* 能力接口不可用时回退为完整静态菜单。 */
      return null
    }
  }

  async function loadCapabilities() {
    applyCapabilities(await fetchCapabilities())
  }

  /** 根据登录或修改密码响应初始化会话。 */
  function start(data: LoginResult, username: string) {
    storage.save(data, username)
    identity.value = { tenant: data.tenantId || '', user: username, role: data.role || '', roleNames: data.roleNames || [] }
    authenticated.value = true
    accessVersion.value = String(data.accessVersion || '')
    setPermissions(data.permissions || [])
    void loadCapabilities()
  }

  /** 从服务端重新拉取权限与当前启用的插件能力。 */
  async function refresh() {
    const [me, caps] = await Promise.all([api('/api/v1/auth/me'), fetchCapabilities()])
    applyAccessVersion(String(me.accessVersion ?? ''))
    setPermissions(me.permissions || [])
    identity.value = { ...identity.value, roleNames: Array.isArray(me.roleNames) ? me.roleNames : [] }
    applyCapabilities(caps)
    return me
  }

  /** 本地退出登录：清空存储、当前 store 及所有已注册的模块状态。 */
  function signOut() {
    for (const reset of resetHandlers) reset()
    storage.clear()
    authenticated.value = false
    identity.value = { tenant: '', user: '', role: '', roleNames: [] }
    items.value = []
    ready.value = false
    accessVersion.value = ''
    enabledMenus.value = null
    capabilities.value = null
  }

  return {
    authenticated,
    identity,
    items,
    ready,
    accessVersion,
    enabledMenus,
    capabilities,
    isAdmin,
    menuEnabled,
    can,
    applyAccessVersion,
    setPermissions,
    start,
    refresh,
    signOut
  }
})

/** 注册会话结束时必须执行的清理函数，返回取消注册的句柄。 */
export function onSessionReset(reset: () => void): () => void {
  resetHandlers.add(reset)
  return () => resetHandlers.delete(reset)
}
