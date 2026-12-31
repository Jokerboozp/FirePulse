import { computed, defineComponent, h, ref, watch } from 'vue'
import { Calendar, ChevronLeft, ChevronRight, Clock, X } from '@lucide/vue'
import { PopoverContent, PopoverPortal, PopoverRoot, PopoverTrigger } from 'reka-ui'

const pad2 = n => String(n).padStart(2, '0')
const WEEKDAYS = ['一', '二', '三', '四', '五', '六', '日']
const HOURS = Array.from({ length: 24 }, (_, i) => i)
const MINUTES = Array.from({ length: 60 }, (_, i) => i)

function formatDateTime(ms) {
  if (ms == null || Number.isNaN(Number(ms))) return ''
  const d = new Date(Number(ms))
  if (Number.isNaN(d.getTime())) return ''
  return `${d.getFullYear()}/${pad2(d.getMonth() + 1)}/${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}`
}

function sameDay(a, b) {
  return a && b && a.getFullYear() === b.getFullYear() && a.getMonth() === b.getMonth() && a.getDate() === b.getDate()
}

function startOfDayMs(d) {
  return new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime()
}

function buildMonthGrid(year, month) {
  const first = new Date(year, month, 1)
  const offset = (first.getDay() + 6) % 7 // 周一对应 0
  const cells = []
  for (let i = 0; i < 42; i++) {
    const date = new Date(year, month, 1 - offset + i)
    cells.push({
      date,
      day: date.getDate(),
      outside: date.getMonth() !== month,
      key: `${date.getFullYear()}-${date.getMonth()}-${date.getDate()}`
    })
  }
  return cells
}

function renderTimeRow(hour, minute, onHour, onMinute) {
  return h('div', { class: 'ui-picker-time-row' }, [
    h('span', { class: 'ui-picker-time-row__label' }, '时间'),
    h(
      'select',
      {
        class: 'ui-picker-time-select',
        value: String(hour),
        'aria-label': '小时',
        onChange: e => onHour(Number(e.target.value))
      },
      HOURS.map(v => h('option', { key: v, value: String(v) }, `${pad2(v)} 时`))
    ),
    h('span', { class: 'ui-picker-time-row__colon' }, ':'),
    h(
      'select',
      {
        class: 'ui-picker-time-select',
        value: String(minute),
        'aria-label': '分钟',
        onChange: e => onMinute(Number(e.target.value))
      },
      MINUTES.map(v => h('option', { key: v, value: String(v) }, `${pad2(v)} 分`))
    )
  ])
}

function renderCalendar({ viewYear, viewMonth, onPrev, onNext, selectedDate, rangeStart, rangeEnd, isDisabled, onSelect }) {
  const today = new Date()
  const cells = buildMonthGrid(viewYear, viewMonth)
  const rs = rangeStart ? startOfDayMs(rangeStart) : null
  const re = rangeEnd ? startOfDayMs(rangeEnd) : null
  const lo = rs != null && re != null ? Math.min(rs, re) : rs
  const hi = rs != null && re != null ? Math.max(rs, re) : re

  return h('div', { class: 'ui-cal' }, [
    h('div', { class: 'ui-cal__head' }, [
      h('button', { type: 'button', class: 'ui-cal__nav', 'aria-label': '上个月', onClick: onPrev }, [h(ChevronLeft)]),
      h('span', { class: 'ui-cal__title' }, `${viewYear} 年 ${viewMonth + 1} 月`),
      h('button', { type: 'button', class: 'ui-cal__nav', 'aria-label': '下个月', onClick: onNext }, [h(ChevronRight)])
    ]),
    h(
      'div',
      { class: 'ui-cal__weekdays' },
      WEEKDAYS.map(w => h('span', { key: w }, w))
    ),
    h(
      'div',
      { class: 'ui-cal__grid' },
      cells.map(cell => {
        const dayMs = startOfDayMs(cell.date)
        const disabled = isDisabled ? isDisabled(cell.date) : false
        const selected = sameDay(cell.date, selectedDate) || sameDay(cell.date, rangeStart) || sameDay(cell.date, rangeEnd)
        const inRange = lo != null && hi != null && dayMs > lo && dayMs < hi
        return h(
          'button',
          {
            key: cell.key,
            type: 'button',
            disabled,
            class: [
              'ui-cal__day',
              cell.outside && 'is-outside',
              sameDay(cell.date, today) && 'is-today',
              selected && 'is-selected',
              inRange && 'is-in-range'
            ],
            onClick: () => !disabled && onSelect(cell.date)
          },
          String(cell.day)
        )
      })
    )
  ])
}

function usePicker(props, { attrs, emit }, variant, label) {
  const open = ref(false)
  const timeOnly = variant === 'time-picker'

  function update(value) {
    emit('update:modelValue', value)
    emit('change', value)
  }

  function clear(event) {
    event.stopPropagation()
    update(timeOnly ? '' : null)
  }

  function trigger(hasValue, text) {
    return h(
      'div',
      {
        ...attrs,
        role: 'button',
        tabindex: props.disabled ? -1 : 0,
        'aria-label': attrs['aria-label'] || props.placeholder || `选择${label}`,
        class: [`ui-${variant}`, 'ui-picker-box', open.value && 'is-open', props.disabled && 'is-disabled', attrs.class]
      },
      [
        h(timeOnly ? Clock : Calendar, { class: 'ui-picker-box__icon', 'aria-hidden': 'true' }),
        h('span', { class: ['ui-picker-box__text', !hasValue && 'is-placeholder'] }, text),
        props.clearable && hasValue && !props.disabled
          ? h('button', { type: 'button', class: 'ui-input__action', 'aria-label': `清空${label}`, onClick: clear }, [h(X)])
          : null
      ]
    )
  }

  function renderPicker(hasValue, text, content) {
    return h(
      PopoverRoot,
      {
        open: open.value && !props.disabled,
        'onUpdate:open': value => {
          if (!props.disabled) open.value = value
        }
      },
      {
        default: () => [
          h(PopoverTrigger, { asChild: true }, { default: () => trigger(hasValue, text) }),
          h(PopoverPortal, null, {
            default: () =>
              h(
                PopoverContent,
                {
                  class: ['ui-picker-popover', timeOnly && 'ui-picker-popover--time'],
                  sideOffset: 6,
                  align: 'start'
                },
                { default: content }
              )
          })
        ]
      }
    )
  }

  return { open, update, renderPicker }
}

function renderTimeColumn(label, values, selected, select) {
  return h('div', { class: 'ui-time-col' }, [
    h('div', { class: 'ui-time-col__head' }, label),
    h(
      'div',
      { class: 'ui-time-col__list' },
      values.map(value =>
        h(
          'button',
          {
            key: value,
            type: 'button',
            class: ['ui-time-col__item', selected === value && 'is-selected'],
            onClick: () => select(value)
          },
          pad2(value)
        )
      )
    )
  ])
}

export const UiTimePicker = defineComponent({
  name: 'UiTimePicker',
  inheritAttrs: false,
  props: { modelValue: String, placeholder: String, clearable: Boolean, disabled: Boolean },
  emits: ['update:modelValue', 'change'],
  setup(props, context) {
    const { open, update, renderPicker } = usePicker(props, context, 'time-picker', '时间')
    const parts = computed(() => {
      const m = String(props.modelValue || '').match(/^(\d{1,2}):(\d{1,2})/)
      return m ? [Math.min(23, Number(m[1])), Math.min(59, Number(m[2]))] : [null, null]
    })
    const setTime = (hh, mm) => update(`${pad2(hh)}:${pad2(mm)}`)
    return () => {
      const [hh, mm] = parts.value
      const hasVal = Boolean(props.modelValue)
      return renderPicker(hasVal, props.modelValue || props.placeholder || '选择时间', () => [
        h('div', { class: 'ui-time-cols' }, [
          renderTimeColumn('时', HOURS, hh, value => setTime(value, mm ?? 0)),
          renderTimeColumn('分', MINUTES, mm, value => setTime(hh ?? 0, value))
        ]),
        h('div', { class: 'ui-picker-footer' }, [
          h(
            'button',
            {
              type: 'button',
              class: 'ui-picker-link',
              onClick: () => {
                const now = new Date()
                setTime(now.getHours(), now.getMinutes())
              }
            },
            '此刻'
          ),
          h(
            'button',
            {
              type: 'button',
              class: 'ui-picker-confirm',
              onClick: () => {
                open.value = false
              }
            },
            '确定'
          )
        ])
      ])
    }
  }
})

function useCalendarMonth() {
  const now = new Date()
  const viewYear = ref(now.getFullYear())
  const viewMonth = ref(now.getMonth())
  function showMonth(date) {
    viewYear.value = date.getFullYear()
    viewMonth.value = date.getMonth()
  }
  function shiftMonth(delta) {
    showMonth(new Date(viewYear.value, viewMonth.value + delta, 1))
  }
  return { viewYear, viewMonth, showMonth, shiftMonth }
}

export const UiDateRange = defineComponent({
  name: 'UiDateRange',
  inheritAttrs: false,
  props: { modelValue: Array, clearable: Boolean, disabled: Boolean, disableFuture: Boolean },
  emits: ['update:modelValue', 'change'],
  setup(props, context) {
    const { open, update, renderPicker } = usePicker(props, context, 'date-range', '时间范围')
    const activeEnd = ref('start') // 当前选中的端点：'start'（开始）| 'end'（结束）
    const draftStart = ref(null)
    const draftEnd = ref(null)
    const { viewYear, viewMonth, showMonth, shiftMonth } = useCalendarMonth()

    const syncFromModel = () => {
      const s = Array.isArray(props.modelValue) && props.modelValue[0] != null ? new Date(Number(props.modelValue[0])) : null
      const e = Array.isArray(props.modelValue) && props.modelValue[1] != null ? new Date(Number(props.modelValue[1])) : null
      draftStart.value = s && !Number.isNaN(s.getTime()) ? s : null
      draftEnd.value = e && !Number.isNaN(e.getTime()) ? e : null
      showMonth(draftStart.value || new Date())
      activeEnd.value = 'start'
    }

    watch(open, v => {
      if (v) syncFromModel()
    })

    const commit = (s, e) => {
      if (!s && !e) {
        update(null)
      } else {
        const msA = (s || e).getTime()
        const msB = (e || s).getTime()
        update(msA <= msB ? [msA, msB] : [msB, msA])
      }
      open.value = false
    }

    const applyShortcut = msAgo => {
      const end = new Date()
      const start = new Date(end.getTime() - msAgo)
      commit(start, end)
    }

    return () => {
      const startMs = Array.isArray(props.modelValue) ? props.modelValue[0] : null
      const endMs = Array.isArray(props.modelValue) ? props.modelValue[1] : null
      const hasVal = startMs != null || endMs != null
      const activeDate = activeEnd.value === 'start' ? draftStart.value : draftEnd.value
      const curHour = activeDate ? activeDate.getHours() : activeEnd.value === 'start' ? 0 : 23
      const curMin = activeDate ? activeDate.getMinutes() : activeEnd.value === 'start' ? 0 : 59

      const setActiveDate = date => {
        const next = new Date(date.getFullYear(), date.getMonth(), date.getDate(), curHour, curMin, 0, 0)
        if (activeEnd.value === 'start') {
          draftStart.value = next
          if (!draftEnd.value) activeEnd.value = 'end'
        } else {
          draftEnd.value = next
        }
      }
      const setTimePart = (hh, mm) => {
        const base = activeDate || new Date()
        const next = new Date(base.getFullYear(), base.getMonth(), base.getDate(), hh, mm, 0, 0)
        if (activeEnd.value === 'start') draftStart.value = next
        else draftEnd.value = next
      }

      const renderTab = (end, label, date) =>
        h(
          'button',
          {
            type: 'button',
            class: ['ui-picker-range-tab', activeEnd.value === end && 'is-active'],
            onClick: () => {
              activeEnd.value = end
              if (date) showMonth(date)
            }
          },
          [h('small', null, label), h('span', null, date ? formatDateTime(date.getTime()) : '未选择')]
        )
      const text = hasVal
        ? [
            h('span', null, formatDateTime(startMs) || '开始时间'),
            h('span', { class: 'ui-date-range__sep', 'aria-hidden': 'true' }, ' → '),
            h('span', null, formatDateTime(endMs) || '结束时间')
          ]
        : '开始时间 → 结束时间'
      return renderPicker(hasVal, text, () => [
        h('div', { class: 'ui-picker-range-tabs' }, [
          renderTab('start', '开始', draftStart.value),
          renderTab('end', '结束', draftEnd.value)
        ]),
        (() => {
          const todayMs = props.disableFuture ? startOfDayMs(new Date()) : 0
          return renderCalendar({
            viewYear: viewYear.value,
            viewMonth: viewMonth.value,
            onPrev: () => shiftMonth(-1),
            onNext: () => shiftMonth(1),
            selectedDate: activeDate,
            rangeStart: draftStart.value,
            rangeEnd: draftEnd.value,
            isDisabled: props.disableFuture ? d => startOfDayMs(d) > todayMs : null,
            onSelect: setActiveDate
          })
        })(),
        renderTimeRow(
          curHour,
          curMin,
          hh => setTimePart(hh, curMin),
          mm => setTimePart(curHour, mm)
        ),
        h('div', { class: 'ui-picker-footer' }, [
          h('div', { class: 'ui-picker-shortcuts' }, [
            h('button', { type: 'button', class: 'ui-picker-link', onClick: () => applyShortcut(3600 * 1000) }, '1小时'),
            h('button', { type: 'button', class: 'ui-picker-link', onClick: () => applyShortcut(24 * 3600 * 1000) }, '24小时'),
            h('button', { type: 'button', class: 'ui-picker-link', onClick: () => applyShortcut(7 * 24 * 3600 * 1000) }, '7天')
          ]),
          h(
            'button',
            {
              type: 'button',
              class: 'ui-picker-confirm',
              onClick: () => commit(draftStart.value, draftEnd.value)
            },
            '确定'
          )
        ])
      ])
    }
  }
})

export const UiDateTime = defineComponent({
  name: 'UiDateTime',
  inheritAttrs: false,
  props: { modelValue: Number, clearable: Boolean, disabled: Boolean, disablePast: Boolean, disableFuture: Boolean, placeholder: String },
  emits: ['update:modelValue', 'change'],
  setup(props, context) {
    const { open, update, renderPicker } = usePicker(props, context, 'date-time', '日期时间')
    const draft = ref(null)
    const { viewYear, viewMonth, showMonth, shiftMonth } = useCalendarMonth()

    const syncFromModel = () => {
      const d = props.modelValue != null ? new Date(Number(props.modelValue)) : null
      draft.value = d && !Number.isNaN(d.getTime()) ? d : null
      showMonth(draft.value || new Date())
    }

    watch(open, v => {
      if (v) syncFromModel()
    })

    const commit = d => {
      update(d ? d.getTime() : null)
      open.value = false
    }

    return () => {
      const hasVal = props.modelValue != null && !Number.isNaN(Number(props.modelValue))
      const selected = draft.value || new Date()
      const curHour = selected.getHours()
      const curMin = selected.getMinutes()
      const todayMs = startOfDayMs(new Date())

      const setDate = (date, hour, minute) => {
        draft.value = new Date(date.getFullYear(), date.getMonth(), date.getDate(), hour, minute)
      }
      return renderPicker(hasVal, hasVal ? formatDateTime(props.modelValue) : props.placeholder || '选择日期时间', () => [
        renderCalendar({
          viewYear: viewYear.value,
          viewMonth: viewMonth.value,
          onPrev: () => shiftMonth(-1),
          onNext: () => shiftMonth(1),
          selectedDate: draft.value,
          isDisabled: d => {
            const ms = startOfDayMs(d)
            if (props.disablePast && ms < todayMs) return true
            if (props.disableFuture && ms > todayMs) return true
            return false
          },
          onSelect: date => setDate(date, curHour, curMin)
        }),
        renderTimeRow(
          curHour,
          curMin,
          hh => setDate(draft.value || new Date(), hh, curMin),
          mm => setDate(draft.value || new Date(), curHour, mm)
        ),
        h('div', { class: 'ui-picker-footer' }, [
          h(
            'button',
            {
              type: 'button',
              class: 'ui-picker-link',
              onClick: () => commit(new Date())
            },
            '此刻'
          ),
          h(
            'button',
            {
              type: 'button',
              class: 'ui-picker-confirm',
              onClick: () => commit(draft.value || new Date())
            },
            '确定'
          )
        ])
      ])
    }
  }
})

export const UiUpload = defineComponent({
  name: 'UiUpload',
  inheritAttrs: false,
  props: {
    drag: Boolean,
    disabled: Boolean,
    limit: Number,
    accept: String,
    onChange: Function,
    onRemove: Function,
    onExceed: Function
  },
  setup(props, { attrs, slots, expose }) {
    const inputEl = ref(null)
    const files = ref([])
    const dragging = ref(false)

    function clearFiles() {
      files.value = []
      if (inputEl.value) inputEl.value.value = ''
    }
    expose({ clearFiles })

    function handleFiles(fileList) {
      if (props.disabled || !fileList?.length) return
      const incoming = Array.from(fileList)
      if (inputEl.value) inputEl.value.value = ''
      const next = props.limit === 1 ? incoming : [...files.value, ...incoming]
      if (props.limit && next.length > props.limit) {
        props.onExceed?.(incoming, files.value)
        return
      }
      files.value = next
      for (const file of incoming) {
        props.onChange?.({ raw: file, size: file.size, name: file.name })
      }
    }

    function removeFile(index) {
      const [removed] = files.value.splice(index, 1)
      if (removed) props.onRemove?.({ raw: removed, size: removed.size, name: removed.name })
    }

    return () =>
      h('div', { ...attrs, class: ['ui-upload', attrs.class] }, [
        h('input', {
          ref: inputEl,
          type: 'file',
          class: 'ui-upload__native',
          accept: props.accept,
          multiple: !props.limit || props.limit > 1,
          disabled: props.disabled,
          onChange: event => handleFiles(event.target.files)
        }),
        h(
          'div',
          {
            class: [
              'ui-upload__trigger',
              props.drag && 'ui-upload__dragger',
              dragging.value && 'is-dragging',
              props.disabled && 'is-disabled'
            ],
            role: 'button',
            tabindex: props.disabled ? -1 : 0,
            onClick: () => {
              if (!props.disabled) inputEl.value?.click()
            },
            onKeydown: event => {
              if (!props.disabled && (event.key === 'Enter' || event.key === ' ')) {
                event.preventDefault()
                inputEl.value?.click()
              }
            },
            onDragover: event => {
              if (!props.drag || props.disabled) return
              event.preventDefault()
              dragging.value = true
            },
            onDragleave: () => {
              dragging.value = false
            },
            onDrop: event => {
              if (!props.drag || props.disabled) return
              event.preventDefault()
              dragging.value = false
              handleFiles(event.dataTransfer?.files)
            }
          },
          slots.default?.()
        ),
        files.value.length
          ? h(
              'ul',
              { class: 'ui-upload__list' },
              files.value.map((f, idx) =>
                h('li', { key: `${f.name}-${idx}`, class: 'ui-upload__item' }, [
                  h('span', f.name),
                  h(
                    'button',
                    { type: 'button', class: 'ui-input__action', 'aria-label': `移除 ${f.name}`, onClick: () => removeFile(idx) },
                    [h(X)]
                  )
                ])
              )
            )
          : null,
        slots.tip?.()
      ])
  }
})
