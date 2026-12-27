import { computed, defineComponent, h, nextTick, onBeforeUnmount, onMounted, onUpdated, ref, watch } from 'vue'
import { UiCheckbox, UiEmpty } from './core-controls.js'
import { flattenSlotNodes } from './slot-nodes.js'

const narrowQuery = typeof window !== 'undefined' && window.matchMedia ? window.matchMedia('(max-width: 767px)') : null
const narrow = ref(Boolean(narrowQuery?.matches))
narrowQuery?.addEventListener?.('change', event => {
  narrow.value = event.matches
})

function readCell(row, key) {
  return (
    String(key || '')
      .split('.')
      .reduce((value, part) => value?.[part], row) ?? ''
  )
}

export const UiTable = defineComponent({
  name: 'UiTable',
  inheritAttrs: false,
  props: {
    data: { type: Array, default: () => [] },
    stripe: Boolean,
    border: Boolean,
    rowKey: [String, Function],
    rowClassName: Function,
    emptyText: String,
    maxHeight: [String, Number],
    size: String,
    loading: Boolean,
    checkedRowKeys: Array,
    cards: { type: Boolean, default: true }
  },
  emits: ['selection-change', 'update:checkedRowKeys'],
  setup(props, { attrs, slots, emit }) {
    const internalKeys = ref([])
    const scrollRef = ref(null)
    const hasScrollLeft = ref(false)
    const hasScrollRight = ref(false)
    let resizeObserver = null
    let observedScrollEl = null
    let observedTableEl = null

    function syncScrollShadow() {
      const el = scrollRef.value
      if (!el) {
        hasScrollLeft.value = false
        hasScrollRight.value = false
        return
      }
      const maxScroll = Math.max(0, el.scrollWidth - el.clientWidth)
      hasScrollLeft.value = el.scrollLeft > 2
      hasScrollRight.value = maxScroll > 2 && el.scrollLeft < maxScroll - 2
    }

    function syncResizeObserver() {
      const el = scrollRef.value
      const tableEl = el?.firstElementChild || null
      if (el === observedScrollEl && tableEl === observedTableEl) return
      resizeObserver?.disconnect()
      resizeObserver = null
      observedScrollEl = el || null
      observedTableEl = tableEl
      if (!el || typeof ResizeObserver === 'undefined') return
      resizeObserver = new ResizeObserver(syncScrollShadow)
      resizeObserver.observe(el)
      if (tableEl) resizeObserver.observe(tableEl)
    }

    watch(
      scrollRef,
      () => {
        syncResizeObserver()
        syncScrollShadow()
      },
      { flush: 'post' }
    )
    onMounted(() => {
      syncResizeObserver()
      syncScrollShadow()
    })
    onUpdated(async () => {
      await nextTick()
      syncResizeObserver()
      syncScrollShadow()
    })
    watch(
      () => props.data?.length,
      async () => {
        await nextTick()
        syncScrollShadow()
      }
    )
    onBeforeUnmount(() => {
      resizeObserver?.disconnect()
      resizeObserver = null
      observedScrollEl = null
      observedTableEl = null
    })

    const keyOf = (row, index) =>
      typeof props.rowKey === 'function' ? props.rowKey(row) : (row?.[props.rowKey || 'id'] ?? row?.messageId ?? index)

    const selectedKeys = computed(() => (Array.isArray(props.checkedRowKeys) ? props.checkedRowKeys : internalKeys.value))

    function updateKeys(keys) {
      internalKeys.value = keys
      emit('update:checkedRowKeys', keys)
      const set = new Set(keys)
      emit(
        'selection-change',
        props.data.filter((row, index) => set.has(keyOf(row, index)))
      )
    }

    function renderCards(columns) {
      const fields = columns.filter(column => Boolean(column.title))
      const actions = columns.filter(column => !column.title)
      const body = props.data.length
        ? props.data.map((row, index) => {
            const extra = attrs.rowProps?.(row, index) || {}
            const className = props.rowClassName?.({ row, rowIndex: index })
            return h('article', { ...extra, key: keyOf(row, index), class: ['ui-table-card', className, extra.class] }, [
              h(
                'dl',
                fields.map(column =>
                  h('div', { class: 'ui-table-card__field' }, [
                    h('dt', typeof column.title === 'function' ? column.title() : column.title),
                    h('dd', column.render(row, index))
                  ])
                )
              ),
              ...actions.map(column => h('div', { class: 'ui-table-card__actions' }, column.render(row, index)))
            ])
          })
        : [
            slots.empty
              ? slots.empty()
              : h(UiEmpty, { description: props.loading ? '加载中' : props.emptyText || '暂无数据' })
          ]
      return h('div', { class: ['ui-table', 'ui-table-cards', attrs.class], 'aria-busy': props.loading ? 'true' : undefined }, body)
    }

    return () => {
      const columns = flattenSlotNodes(slots.default?.())
        .filter(node => node.type?.name === 'UiTableColumn')
        .map((node, index) => {
          const field = node.props || {}
          if (field.type === 'selection')
            return { type: 'selection', key: '__selection__', width: Number(field.width) || 44, align: field.align || undefined }
          return {
            key: field.prop || `column-${index}`,
            title: node.children?.header ? () => node.children.header() : field.label || '',
            width: field.width ? Number(field.width) : undefined,
            minWidth: Number(field.minWidth ?? field['min-width']) || undefined,
            align: field.align || 'left',
            fixed: narrow.value ? undefined : field.fixed || undefined,
            ellipsis: Boolean(field.showOverflowTooltip || field['show-overflow-tooltip']),
            render: (row, rowIndex) => (node.children?.default ? node.children.default({ row, $index: rowIndex }) : readCell(row, field.prop)),
            rawText: row => (field.prop ? String(readCell(row, field.prop) ?? '') : '')
          }
        })

      if (narrow.value && props.cards && !columns.some(column => column.type)) return renderCards(columns)

      const allRowKeys = props.data.map((row, idx) => keyOf(row, idx))
      const selectedSet = new Set(selectedKeys.value)
      const selectedCount = allRowKeys.filter(k => selectedSet.has(k)).length
      const allSelected = allRowKeys.length > 0 && selectedCount === allRowKeys.length
      const someSelected = selectedCount > 0 && !allSelected
      const minTableWidth = columns.reduce((total, col) => total + (col.width || col.minWidth || 120), 0)
      const maxH = typeof props.maxHeight === 'number' ? `${props.maxHeight}px` : props.maxHeight

      const colStyle = col => ({
        width: col.width ? `${col.width}px` : undefined,
        minWidth: col.minWidth ? `${col.minWidth}px` : undefined,
        textAlign: col.align || undefined
      })

      const fixedClass = col => (col.fixed === 'right' ? 'is-fixed-right' : col.fixed === 'left' ? 'is-fixed-left' : '')

      const tbodyRows = []
      if (props.data.length) {
        props.data.forEach((row, rowIndex) => {
          const rk = allRowKeys[rowIndex]
          const extra = attrs.rowProps?.(row, rowIndex) || {}
          const customClass = props.rowClassName?.({ row, rowIndex })

          tbodyRows.push(
            h(
              'tr',
              {
                ...extra,
                key: rk,
                class: ['ui-table__tr', props.stripe && rowIndex % 2 === 1 && 'is-striped', customClass, extra.class]
              },
              columns.map(col => {
                if (col.type === 'selection') {
                  return h('td', { key: col.key, class: 'ui-table__td ui-table__td--center', style: colStyle(col) }, [
                    h(UiCheckbox, {
                      modelValue: selectedSet.has(rk),
                      'aria-label': `选择第 ${rowIndex + 1} 行`,
                      'onUpdate:modelValue': checked => {
                        const next = new Set(selectedKeys.value)
                        if (checked) next.add(rk)
                        else next.delete(rk)
                        updateKeys([...next])
                      }
                    })
                  ])
                }
                const content = col.render(row, rowIndex)
                const titleAttr = col.ellipsis ? col.rawText(row) || undefined : undefined
                return h(
                  'td',
                  {
                    key: col.key,
                    class: ['ui-table__td', col.ellipsis && 'is-ellipsis', fixedClass(col)],
                    style: colStyle(col),
                    title: titleAttr
                  },
                  content
                )
              })
            )
          )
        })
      }

      const { rowProps: _rp, class: cls, style, ...restAttrs } = attrs
      return h(
        'div',
        {
          ...restAttrs,
          style,
          class: [
            'ui-table',
            props.border && 'ui-table--bordered',
            props.size === 'small' && 'ui-table--small',
            props.loading && 'ui-loading',
            hasScrollLeft.value && 'has-scroll-left',
            hasScrollRight.value && 'has-scroll-right',
            cls
          ],
          'aria-busy': props.loading ? 'true' : undefined
        },
        [
          h(
            'div',
            {
              ref: scrollRef,
              class: 'ui-table__scroll',
              style: maxH ? { maxHeight: maxH } : undefined,
              onScroll: syncScrollShadow
            },
            [
            h('table', { class: 'ui-table__el', style: { minWidth: `${minTableWidth}px` } }, [
              h('thead', { class: 'ui-table__thead' }, [
                h(
                  'tr',
                  null,
                  columns.map(col => {
                    if (col.type === 'selection') {
                      return h('th', { key: col.key, class: 'ui-table__th ui-table__td--center', style: colStyle(col) }, [
                        h(UiCheckbox, {
                          modelValue: allSelected,
                          indeterminate: someSelected,
                          'aria-label': '全选',
                          'onUpdate:modelValue': checked => updateKeys(checked ? [...allRowKeys] : [])
                        })
                      ])
                    }
                    return h(
                      'th',
                      { key: col.key, class: ['ui-table__th', fixedClass(col)], style: colStyle(col) },
                      typeof col.title === 'function' ? col.title() : col.title
                    )
                  })
                )
              ]),
              tbodyRows.length ? h('tbody', { class: 'ui-table__tbody' }, tbodyRows) : null
            ]),
            !tbodyRows.length
              ? h('div', { class: 'ui-table__empty' }, [
                  slots.empty ? slots.empty() : h(UiEmpty, { description: props.emptyText || '暂无数据' })
                ])
              : null
          ])
        ]
      )
    }
  }
})
