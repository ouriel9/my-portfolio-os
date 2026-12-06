/**
 * The lifter's own numbers for an exercise as chips ("גובה פולי · 14"), edited in place:
 * one tap turns a chip into a value field (numeric keyboard for numbers), Enter / the check
 * saves, Escape / back cancels, the bin removes it (with Undo). Suggested keys for the exercise
 * ("+ גובה פולי", "+ מושב") and "+ אחר" add a row. Stored through useExerciseMemos.
 *
 *   <MemoChips exerciseId="cable-reverse-fly" suggestions={['pulley']} />
 *   <MemoChips exerciseId={id} editable={false} />                         // read-only chips
 */
import { useEffect, useId, useRef, useState, type FormEvent, type KeyboardEvent, type Ref } from 'react'
import type { ExerciseMemoItem } from '@/core/types'
import { useOverlay } from '@/app/overlays'
import { useStrings } from '@/i18n'
import { success, select } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { IconButton } from '@/ui/IconButton'
import { CheckIcon, PlusIcon, TrashIcon, XIcon } from '@/ui/icons'
import { fieldClass } from '@/ui/TextField'
import { toastError, toastUndo } from '@/ui/Toaster'
import { memoKeyId, orderMemos, wantsNumericKeyboard, type MemoKeyId } from '../memoKeys'
import { exStrings } from '../strings'
import { useExerciseMemos } from '../useExerciseMemos'

type Editing = { kind: 'existing'; key: string } | { kind: 'new'; key: string; custom: boolean }

export interface MemoChipsProps {
  exerciseId: string
  /** Keys offered as "+ key" chips (the exercise's useful settings). */
  suggestions?: MemoKeyId[]
  editable?: boolean
  /** Smaller gaps (focus mode). */
  compact?: boolean
  className?: string
}

/** refocus target meaning "the first + chip". Not a valid memo key (keys are trimmed). */
const ADD = ' +'

const CHIP = 'inline-flex h-11 max-w-full items-center gap-2 rounded-full px-4 text-label outline-offset-2 select-none'

export function MemoChips({ exerciseId, suggestions = [], editable = true, compact, className }: MemoChipsProps) {
  const t = useStrings(exStrings)
  const { items, save, setValue } = useExerciseMemos(exerciseId)
  const [editing, setEditing] = useState<Editing | null>(null)
  const chipRefs = useRef(new Map<string, HTMLButtonElement>())
  const firstAdd = useRef<HTMLButtonElement>(null)
  const group = useRef<HTMLDivElement>(null)
  /** Where focus goes once the editor has closed: a memo key, or ADD for the first "+" chip. */
  const refocus = useRef<string | null>(null)
  const ordered = orderMemos(items)
  const used = new Set(items.map((i) => memoKeyId(i.key)).filter(Boolean))
  const usedKeys = new Set(items.map((i) => i.key))
  const offers = suggestions.filter((id) => !used.has(id) && !usedKeys.has(t.memoKeys[id]))

  useOverlay(editing !== null, () => close(editing?.kind === 'existing' ? editing.key : ADD))

  // After an edit, focus returns to the chip that was edited. A chip that was just added
  // appears only when the live query catches up, so the request waits for it. When the editor
  // closed because the lifter tapped something else, focus stays there.
  useEffect(() => {
    if (editing || refocus.current === null) return
    const active = document.activeElement
    if (active && active !== document.body && !group.current?.contains(active)) {
      refocus.current = null
      return
    }
    const el = refocus.current === ADD ? firstAdd.current : chipRefs.current.get(refocus.current)
    if (!el) return
    refocus.current = null
    el.focus()
  })

  const close = (focusKey: string) => {
    refocus.current = focusKey
    setEditing(null)
  }
  const fallBack = () => {
    refocus.current = null
    firstAdd.current?.focus()
  }

  const commit = async (key: string, value: string) => {
    const k = key.trim()
    const v = value.trim()
    const ed = editing
    if (!ed) return
    const before = items.find((i) => i.key === k)?.value ?? ''
    if (!v) {
      // Clearing an existing value removes the row; an empty new row is just dropped.
      if (ed.kind === 'existing' && before) return void (await remove(k))
      return close(ed.kind === 'existing' ? ed.key : ADD)
    }
    close(k)
    if (before === v) return
    try {
      await setValue(k, v)
      success()
    } catch {
      fallBack()
      toastError(t.memoSaveFailed)
    }
  }

  const remove = async (key: string) => {
    const snapshot: ExerciseMemoItem[] = items.map((i) => ({ ...i }))
    close(ADD)
    try {
      await setValue(key, '')
      toastUndo(t.memoRemoved, () => void save(snapshot))
    } catch {
      toastError(t.memoSaveFailed)
    }
  }

  return (
    <div ref={group} role="group" aria-label={t.myNumbers} className={cn('flex flex-wrap', compact ? 'gap-1.5' : 'gap-2', className)}>
      {ordered.map((item) =>
        editing?.kind === 'existing' && editing.key === item.key ? (
          <MemoEditor
            key={item.key}
            itemKey={item.key}
            initial={item.value}
            onSave={(v) => void commit(item.key, v)}
            onCancel={() => close(item.key)}
            onRemove={() => void remove(item.key)}
          />
        ) : editable ? (
          <button
            key={item.key}
            ref={(el) => {
              if (el) chipRefs.current.set(item.key, el)
              else chipRefs.current.delete(item.key)
            }}
            type="button"
            aria-label={t.editMemo(item.key, item.value)}
            onClick={() => {
              select()
              setEditing({ kind: 'existing', key: item.key })
            }}
            className={cn(CHIP, 'press bg-tonal text-ink transition-colors duration-fast active:bg-press')}
          >
            <MemoText item={item} />
          </button>
        ) : (
          <span key={item.key} className={cn(CHIP, 'bg-tonal text-ink')}>
            <MemoText item={item} />
          </span>
        ),
      )}
      {editing?.kind === 'new' && (
        <MemoEditor
          itemKey={editing.key}
          customKey={editing.custom}
          initial=""
          onSave={(v, k) => void commit(k ?? editing.key, v)}
          onCancel={() => close(ADD)}
        />
      )}
      {editable && !editing && (
        <>
          {offers.map((id, i) => (
            <AddChip
              key={id}
              ref={i === 0 ? firstAdd : undefined}
              text={t.memoKeys[id]}
              label={t.addMemo(t.memoKeys[id])}
              onClick={() => setEditing({ kind: 'new', key: t.memoKeys[id], custom: false })}
            />
          ))}
          <AddChip
            ref={offers.length ? undefined : firstAdd}
            text={t.otherMemo}
            label={t.addOtherMemo}
            onClick={() => setEditing({ kind: 'new', key: '', custom: true })}
          />
        </>
      )}
    </div>
  )
}

function MemoText({ item }: { item: ExerciseMemoItem }) {
  return (
    <>
      <span className="min-w-0 truncate font-normal text-ink-2">{item.key}</span>
      <span aria-hidden className="text-ink-3">
        ·
      </span>
      <bdi className="num min-w-0 truncate font-semibold">{item.value}</bdi>
    </>
  )
}

function AddChip({ text, label, onClick, ref }: { text: string; label: string; onClick: () => void; ref?: Ref<HTMLButtonElement> }) {
  return (
    <button
      ref={ref}
      type="button"
      aria-label={label}
      onClick={() => {
        select()
        onClick()
      }}
      className={cn(CHIP, 'press border border-line ps-3 text-ink-2 transition-colors duration-fast active:bg-press')}
    >
      <PlusIcon aria-hidden weight="bold" className="size-4 shrink-0" />
      <span className="min-w-0 truncate">{text}</span>
    </button>
  )
}

/** Inline editor row: [key] [value] [save] [remove | cancel]. Saves when focus leaves the row. */
function MemoEditor({
  itemKey,
  customKey,
  initial,
  onSave,
  onCancel,
  onRemove,
}: {
  itemKey: string
  customKey?: boolean
  initial: string
  onSave: (value: string, key?: string) => void
  onCancel: () => void
  onRemove?: () => void
}) {
  const t = useStrings(exStrings)
  const [key, setKey] = useState(itemKey)
  const [value, setValue] = useState(initial)
  const done = useRef(false)
  const keyInput = useRef<HTMLInputElement>(null)
  const valueInput = useRef<HTMLInputElement>(null)
  const id = useId()
  const numeric = wantsNumericKeyboard(customKey ? key : itemKey, initial)

  useEffect(() => {
    ;(customKey ? keyInput.current : valueInput.current)?.focus()
  }, [customKey])

  const finish = (fn: () => void) => {
    if (done.current) return
    done.current = true
    fn()
  }
  const submit = (e?: FormEvent) => {
    e?.preventDefault()
    finish(() => onSave(value, customKey ? key.trim() || t.otherMemo : undefined))
  }
  const onKeyDown = (e: KeyboardEvent) => {
    if (e.key === 'Escape') {
      e.preventDefault()
      e.stopPropagation()
      finish(onCancel)
    }
  }

  return (
    <form
      onSubmit={submit}
      onKeyDown={onKeyDown}
      onBlur={(e) => {
        // Tapping save / remove inside the row must not count as leaving it.
        if (!e.currentTarget.contains(e.relatedTarget as Node | null)) submit()
      }}
      className="flex w-full basis-full items-center gap-2"
    >
      {customKey ? (
        <input
          ref={keyInput}
          id={`${id}-k`}
          aria-label={t.settingName}
          placeholder={t.settingName}
          value={key}
          enterKeyHint="next"
          onChange={(e) => setKey(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === 'Enter') {
              e.preventDefault()
              valueInput.current?.focus()
            }
          }}
          className={cn(fieldClass, 'min-h-11 flex-1 px-3')}
        />
      ) : (
        <label htmlFor={`${id}-v`} className="min-w-0 flex-1 truncate text-label text-ink-2">
          {itemKey}
        </label>
      )}
      <input
        ref={valueInput}
        id={`${id}-v`}
        aria-label={customKey ? t.memoValue(key || t.settingName) : undefined}
        placeholder={t.memoValuePlaceholder}
        value={value}
        inputMode={numeric ? 'decimal' : 'text'}
        enterKeyHint="done"
        autoComplete="off"
        onChange={(e) => setValue(e.target.value)}
        className={cn(fieldClass, 'num min-h-11 shrink-0 basis-28 px-3')}
      />
      <IconButton type="submit" label={t.saveMemo} icon={<CheckIcon weight="bold" />} variant="secondary" />
      {onRemove ? (
        <IconButton
          label={t.removeSetting(itemKey)}
          icon={<TrashIcon />}
          className="-ms-1 text-ink-2"
          onClick={() => finish(onRemove)}
        />
      ) : (
        <IconButton label={t.cancelMemo} icon={<XIcon />} className="-ms-1 text-ink-2" onClick={() => finish(onCancel)} />
      )}
    </form>
  )
}
