import { shallowRef, watchSyncEffect, type Directive, type ShallowRef } from 'vue'
import { pinia } from './stores/index.ts'
import { useSessionStore } from './stores/session.ts'

// Permission checks for components and modules; the state lives in the
// session store. permissionState is the store itself, so items, ready and
// accessVersion stay reactive for existing callers.
export const permissionState = useSessionStore(pinia)

export const { can, refresh: refreshPermissions, applyAccessVersion } = permissionState

type Permission = string | string[]
type PermissionElement = HTMLElement & { __permission?: ShallowRef<Permission>; __permissionStop?: () => void }

/** v-permission: hides the element unless the user holds the permission. */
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
