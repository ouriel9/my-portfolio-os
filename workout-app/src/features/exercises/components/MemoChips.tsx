/**
 * The lifter's own numbers for an exercise as chips ("גובה פולי · 14"), edited in place:
 * one tap turns a chip into a value field (numeric keyboard for numbers, with a switch to the
 * letter keyboard), Enter / the check saves, Escape / back cancels, the bin removes it (with
 * Undo). Suggested keys for the exercise ("+ גובה פולי", "+ מושב") and "+ אחר" add a row; a new
 * custom row needs a name that is not taken. Stored through useExerciseMemos.
 *
 * While one chip is open, tapping another saves the open one and opens the tapped one (the
 * field keeps focus through the press, so nothing reflows under the finger). A saved or removed
 * value shows at once, before the database write lands.
 *
 *   <MemoChips exerciseId="cable-reverse-fly" suggestions={['pulley']} />
 *   <MemoChips exerciseId={id} editable={false} />                         // read-only chips
 */
import {
  useEffect,
  useId,
  useImperativeHandle,
  useRef,
  useState,
  type FormEvent,
  type KeyboardEvent,
  type PointerEvent,
  type Ref,
  type SyntheticEvent,
} from 'react'
import type { ExerciseMemoItem } from '@/core/types'
import { useOverlay } from '@/app/overlays'
import { useStrings } from '@/i18n'
import { success, select } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { IconButton } from '@/ui/IconButton'
import { CheckIcon, KeyboardIcon, PlusIcon, TrashIcon, XIcon } from '@/ui/icons'
import { fieldClass } from '@/ui/TextField'
import { toastError, toastUndo } from '@/ui/Toaster'
import { memoKeyId, memoKeyTaken, orderMemos, prunePending, wantsNumericKeyboard, withPending, type MemoKeyId, type PendingMemos } from '../memoKeys'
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

/** Keeps focus in the open editor while a chip is pressed, so the editor does not close (and
 *  the chips reflow) between the press and the click. */
const holdFocus = (e: SyntheticEvent) => e.preventDefault()

export function MemoChips({ exerciseId, suggestions = [], editable = true, compact, className }: MemoChipsProps) {
  const t = useStrings(exStrings)
  const { items: saved, save, setValue } = useExerciseMemos(exerciseId)
  const [pending, setPending] = useState<PendingMemos>(() => new Map())
  const items = withPending(saved, pending)
  const [editing, setEditing] = useState<Editing | null>(null)
  const chipRefs = useRef(new Map<string, HTMLButtonElement>())
  const firstAdd = useRef<HTMLButtonElement>(null)
  const group = useRef<HTMLDivElement>(null)
  /** The open editor: saves it as it stands (false when it has to stay open, e.g. no name yet). */
  const editor = useRef<EditorHandle>(null)
  /** Where focus goes once the editor has closed: a memo key, or ADD for the first "+" chip. */
  const refocus = useRef<string | null>(null)
  const ordered = orderMemos(items)
  const used = new Set(items.map((i) => memoKeyId(i.key)).filter(Boolean))
  const usedKeys = new Set(items.map((i) => i.key))
  const offers = suggestions.filter((id) => !used.has(id) && !usedKeys.has(t.memoKeys[id]))

  // Writes that the live query now shows are no longer pending.
  useEffect(() => {
    setPending((p) => prunePending(p, saved))
  }, [saved])

  useOverlay(editing !== null, () => close(editing?.kind === 'existing' ? editing.key : ADD))

  // After an edit, focus returns to the chip that was edited. When the editor closed because
  // the lifter tapped something else, focus stays there.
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
  const setPendingKey = (key: string, value: string | null | undefined) =>
    setPending((p) => {
      const next = new Map(p)
      if (value === undefined) next.delete(key)
      else next.set(key, value)
      return next
    })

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
    setPendingKey(k, v)
    try {
      await setValue(k, v)
      success()
    } catch {
      setPendingKey(k, undefined)
      fallBack()
      toastError(t.memoSaveFailed)
    }
  }

  const remove = async (key: string) => {
    const snapshot: ExerciseMemoItem[] = items.map((i) => ({ ...i }))
    close(ADD)
    setPendingKey(key, null)
    try {
      await setValue(key, '')
      toastUndo(t.memoRemoved, () => {
        setPendingKey(key, undefined)
        void save(snapshot)
      })
    } catch {
      setPendingKey(key, undefined)
      toastError(t.memoSaveFailed)
    }
  }

  /** A chip tap while another chip's editor is open: save that one first (unless it must stay). */
  const open = (next: Editing) => {
    if (editing && editor.current && !editor.current.commit()) return
    select()
    setEditing(next)
  }

  return (
    <div ref={group} role="group" aria-label={t.myNumbers} className={cn('flex flex-wrap', compact ? 'gap-1.5' : 'gap-2', className)}>
      {ordered.map((item) =>
        editing?.kind === 'existing' && editing.key === item.key ? (
          <MemoEditor
            key={item.key}
            ref={editor}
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
            data-pending={pending.has(item.key) || undefined}
            onPointerDown={editing ? holdFocus : undefined}
            onMouseDown={editing ? holdFocus : undefined}
            onClick={() => open({ kind: 'existing', key: item.key })}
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
          ref={editor}
          itemKey={editing.key}
          customKey={editing.custom}
          initial=""
          taken={editing.custom ? (k) => memoKeyTaken(items, k) : undefined}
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
              onClick={() => open({ kind: 'new', key: t.memoKeys[id], custom: false })}
            />
          ))}
          <AddChip
            ref={offers.length ? undefined : firstAdd}
            text={t.otherMemo}
            label={t.addOtherMemo}
            onClick={() => open({ kind: 'new', key: '', custom: true })}
          />
        </>
      )}
    </div>
  )
}

/**
 * Key, then the value. A long key is cut before the value (the number is what matters): the
 * value shrinks at a fraction of the key's rate and never past 70% of the chip. No percentage
 * min-width here: it would be ignored when the chip sizes itself and then squeeze the key.
 */
function MemoText({ item }: { item: ExerciseMemoItem }) {
  return (
    <>
      <span className="min-w-0 truncate font-normal text-ink-2">{item.key}</span>
      <span aria-hidden className="shrink-0 text-ink-3">
        ·
      </span>
      <bdi className="num min-w-0 max-w-[70%] shrink-[0.15] truncate font-semibold">{item.value}</bdi>
    </>
  )
}

function AddChip({ text, label, onClick, ref }: { text: string; label: string; onClick: () => void; ref?: Ref<HTMLButtonElement> }) {
  return (
    <button
      ref={ref}
      type="button"
      aria-label={label}
      onClick={onClick}
      className={cn(CHIP, 'press border border-line ps-3 text-ink-2 transition-colors duration-fast active:bg-press')}
    >
      <PlusIcon aria-hidden weight="bold" className="size-4 shrink-0" />
      <span className="min-w-0 truncate">{text}</span>
    </button>
  )
}

interface EditorHandle {
  /** Save the row as it stands; false when it has to stay open (a new row without a valid name). */
  commit: () => boolean
}

/**
 * Inline editor row: [key] [value | keyboard] [save] [remove | cancel], an error line under it
 * for a new row's name. Saves when focus leaves the row. The row wraps: when the key cannot get
 * 6 rem beside the field (large text), it takes the first line whole.
 */
function MemoEditor({
  itemKey,
  customKey,
  initial,
  taken,
  onSave,
  onCancel,
  onRemove,
  ref,
}: {
  itemKey: string
  customKey?: boolean
  initial: string
  /** A new row's name check (custom rows only). */
  taken?: (key: string) => boolean
  onSave: (value: string, key?: string) => void
  onCancel: () => void
  onRemove?: () => void
  ref?: Ref<EditorHandle>
}) {
  const t = useStrings(exStrings)
  const [key, setKey] = useState(itemKey)
  const [value, setValue] = useState(initial)
  /** The name error shows once saving was tried (a taken name shows as soon as it is typed). */
  const [tried, setTried] = useState(false)
  const [letters, setLetters] = useState(false)
  const done = useRef(false)
  /** A keyboard switch refocuses the field; that blur is not leaving the row. */
  const switching = useRef(false)
  const keyInput = useRef<HTMLInputElement>(null)
  const valueInput = useRef<HTMLInputElement>(null)
  const id = useId()
  const numericKey = wantsNumericKeyboard(customKey ? key : itemKey, initial)
  const numeric = numericKey && !letters

  const name = key.trim()
  const nameError = !customKey ? null : name && taken?.(name) ? t.memoNameTaken : !name && tried && value.trim() ? t.memoNameRequired : null

  useEffect(() => {
    ;(customKey ? keyInput.current : valueInput.current)?.focus()
  }, [customKey])

  // Android picks up a new inputmode only when the field is focused again.
  const firstLetters = useRef(letters)
  useEffect(() => {
    if (letters === firstLetters.current) return
    firstLetters.current = letters
    const el = valueInput.current
    if (!el || document.activeElement !== el) return
    switching.current = true
    el.blur()
    el.focus()
    switching.current = false
  }, [letters])

  const finish = (fn: () => void) => {
    if (done.current) return
    done.current = true
    fn()
  }
  /** Save (or drop an empty new row); false = stays open with its error showing. */
  const attempt = (): boolean => {
    if (done.current) return true
    if (customKey) {
      if (!name && !value.trim()) {
        finish(onCancel)
        return true
      }
      if (!name || taken?.(name)) {
        setTried(true)
        return false
      }
    }
    finish(() => onSave(value, customKey ? name : undefined))
    return true
  }
  useImperativeHandle(ref, () => ({ commit: attempt }))

  const submit = (e?: FormEvent) => {
    e?.preventDefault()
    if (!attempt()) keyInput.current?.focus()
  }
  const onKeyDown = (e: KeyboardEvent) => {
    if (e.key === 'Escape') {
      e.preventDefault()
      e.stopPropagation()
      finish(onCancel)
    }
  }
  const keep = (e: PointerEvent | SyntheticEvent) => e.preventDefault()

  return (
    <form
      onSubmit={submit}
      onKeyDown={onKeyDown}
      onBlur={(e) => {
        // Tapping save / remove inside the row must not count as leaving it.
        if (switching.current || e.currentTarget.contains(e.relatedTarget as Node | null)) return
        attempt()
      }}
      className="flex w-full basis-full flex-wrap items-center gap-x-2 gap-y-1"
    >
      {customKey ? (
        <input
          ref={keyInput}
          id={`${id}-k`}
          aria-label={t.settingName}
          aria-invalid={nameError ? true : undefined}
          aria-describedby={nameError ? `${id}-e` : undefined}
          placeholder={t.settingName}
          value={key}
          enterKeyHint="next"
          autoComplete="off"
          onChange={(e) => setKey(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === 'Enter') {
              e.preventDefault()
              valueInput.current?.focus()
            }
          }}
          className={cn(fieldClass, 'min-h-11 min-w-0 flex-1 basis-20 px-3')}
        />
      ) : (
        // Never cut: at large text the name takes its own line and the field follows under it.
        <label htmlFor={`${id}-v`} className="min-w-[min(100%,6rem)] flex-1 break-words text-label text-ink-2">
          {itemKey}
        </label>
      )}
      <span className="relative flex shrink-0 basis-30">
        <input
          ref={valueInput}
          id={`${id}-v`}
          aria-label={customKey ? t.memoValue(name || t.settingName) : undefined}
          placeholder={t.memoValuePlaceholder}
          value={value}
          inputMode={numeric ? 'decimal' : 'text'}
          enterKeyHint="done"
          autoComplete="off"
          onChange={(e) => setValue(e.target.value)}
          onKeyDown={(e) => {
            // Explicit, because a form whose save button is disabled ignores Enter.
            if (e.key === 'Enter') submit(e)
          }}
          className={cn(fieldClass, 'num min-h-11 px-3', numericKey && 'pe-11')}
        />
        {numericKey && (
          // Values such as "14 (rope)" or "B3" need letters; Android's number pad has no switch.
          <IconButton
            label={t.letterKeyboard}
            pressed={letters}
            icon={<KeyboardIcon />}
            onPointerDown={keep}
            onMouseDown={keep}
            onClick={() => setLetters((l) => !l)}
            className="absolute inset-y-0 end-0 rounded-md text-ink-2 aria-pressed:text-ink [&_svg]:size-5"
          />
        )}
      </span>
      {/* Save and remove wrap together. */}
      <span className="flex shrink-0 items-center gap-x-2">
        <IconButton
          type="submit"
          label={t.saveMemo}
          icon={<CheckIcon weight="bold" />}
          variant="secondary"
          disabled={!!customKey && (!name || !!taken?.(name))}
        />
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
      </span>
      {nameError && (
        <p id={`${id}-e`} role="alert" className="basis-full text-caption text-danger">
          {nameError}
        </p>
      )}
    </form>
  )
}
