import type { RouteComponent, RouteRecordRaw } from 'vue-router'
import { pathOf } from './paths.ts'

declare module 'vue-router' {
  interface RouteMeta {
    /** 该路由对应的菜单页面名；未匹配任何页面时为空字符串。 */
    page: string
    /** 规则联动（OPEN_PAGE 动作）允许打开该页面。 */
    linkable?: boolean
    /** 页面布局模式（'full' 会移除默认内容区内边距与页头）。 */
    layout?: 'full'
  }
}

export interface PageRouteDef {
  name: string
  linkable?: boolean
  layout?: 'full'
}

// 全部菜单页面，按菜单顺序排列。
export const PAGES: PageRouteDef[] = [
  { name: 'dashboard', linkable: true },
  { name: 'wallboard', linkable: true, layout: 'full' },
  { name: 'floorplan', linkable: true },
  { name: 'cameras', linkable: true },
  { name: 'alarms', linkable: true },
  { name: 'notifications' },
  { name: 'inspection', linkable: true },
  { name: 'raw', linkable: true },
  { name: 'rules', linkable: true },
  { name: 'devices', linkable: true },
  { name: 'products', linkable: true },
  { name: 'protocols', linkable: true },
  { name: 'dataFlows', layout: 'full' },
  { name: 'integration', linkable: true },
  { name: 'ai', linkable: true, layout: 'full' },
  { name: 'knowledge', linkable: true },
  { name: 'aiProviders' },
  { name: 'sites' },
  { name: 'access' }
]

/** 允许通过规则联动打开的页面集合。 */
export const linkablePages = new Set(PAGES.filter(page => page.linkable).map(page => page.name))

const empty: RouteComponent = { render: () => null }

export function createRoutes(resolveView?: (page: string) => RouteComponent | undefined): RouteRecordRaw[] {
  const componentFor = (page: string): RouteComponent => resolveView?.(page) || empty
  return [
    ...PAGES.map(({ name, linkable, layout }) => ({
      path: pathOf(name),
      name,
      component: componentFor(name),
      meta: { page: name, linkable, layout }
    })),
    {
      path: '/alarms/:alarmId',
      name: 'alarmDetail',
      component: componentFor('alarms'),
      meta: { page: 'alarms', linkable: true }
    },
    { path: '/:pathMatch(.*)*', name: 'unknown', component: empty, meta: { page: '' } }
  ]
}
