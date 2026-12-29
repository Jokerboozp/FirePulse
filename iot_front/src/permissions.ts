import { shallowRef, watchSyncEffect, type Directive, type ShallowRef } from 'vue'
import { pinia } from './stores/index.ts'
import { useSessionStore } from './stores/session.ts'

// 供组件与模块使用的权限检查；状态存放在 session 仓库中。
// permissionState 即仓库本身，因此 items、ready 和 accessVersion 对既有调用方保持响应式。
export const permissionState = useSessionStore(pinia)

export const { can, refresh: refreshPermissions, applyAccessVersion } = permissionState

type Permission = string | string[]
type PermissionElement = HTMLElement & { __permission?: ShallowRef<Permission>; __permissionStop?: () => void }

/** v-permission：仅在用户具备对应权限时显示元素，否则隐藏。 */
export const permissionDirective: Directive<PermissionElement, Permission> = {
  mounted(el, binding) {
    const permission = shallowRef(binding.value ?? [])
    el.__permission = permission
    el.__permissionStop = watchSyncEffect(() => {
      el.style.display = can(permission.value) ? '' : 'none'
      el.setAttribute('data-permission', JSON.stringify(permission.value))
    })
  },
  updated(el, binding) {
    if (el.__permission) el.__permission.value = binding.value ?? []
  },
  unmounted(el) {
    el.__permissionStop?.()
  }
}
