/**
 * Settings › Data › Import from text: a backup kept as text (Export › Copy as text, pasted
 * into a note) goes back in here. The text is checked with parseBackupText, then hands off
 * to the same confirm + import as a chosen file (DataSection).
 */
import { useRef, useState } from 'react'
import type { CheckedBackup } from '@/core/repo'
import { useStrings } from '@/i18n'
import { warning } from '@/native/haptics'
import { Button } from '@/ui/Button'
import { ClipboardTextIcon } from '@/ui/icons'
import { Sheet } from '@/ui/Sheet'
import { TextArea } from '@/ui/TextField'
import { ImportError, parseBackupText, type ImportErrorCode } from '../backup'
import { settingsStrings } from '../strings'

type TextImportError = ImportErrorCode | 'empty'

export function ImportTextSheet({
  open,
  onOpenChange,
  onBackup,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  /** A valid backup: the caller closes the sheet and asks before replacing anything. */
  onBackup: (checked: CheckedBackup) => void
}) {
  const t = useStrings(settingsStrings)
  const [text, setText] = useState('')
  const [error, setError] = useState<TextImportError | null>(null)
  const [lastOpen, setLastOpen] = useState(open)
  const fieldRef = useRef<HTMLTextAreaElement>(null)
  if (open !== lastOpen) {
    setLastOpen(open)
    if (open) {
      setText('')
      setError(null)
    }
  }
  const canPaste = typeof navigator !== 'undefined' && typeof navigator.clipboard?.readText === 'function'

  const fail = (code: TextImportError) => {
    warning()
    setError(code)
  }

  const check = (value: string) => {
    if (!value.trim()) return
    let checked: CheckedBackup
    try {
      checked = parseBackupText(value.trim())
    } catch (e) {
      return fail(e instanceof ImportError ? e.code : 'damaged')
    }
    setError(null)
    onBackup(checked)
  }

  /** Clipboard → box → check: a copied backup goes straight to the confirm. */
  const paste = async () => {
    let value: string
    try {
      value = await navigator.clipboard.readText()
    } catch {
      // WebViews may refuse clipboard reads; a long-press paste in the box always works.
      fieldRef.current?.focus()
      return fail('read')
    }
    if (!value.trim()) return fail('empty')
    setText(value)
    check(value)
  }

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.importTextTitle}
      keyboardAware
      footer={
        <Button size="lg" block disabled={!text.trim()} onClick={() => check(text)}>
          {t.importTextConfirm}
        </Button>
      }
    >
      <div className="flex flex-col gap-4 pt-1">
        <TextArea
          ref={fieldRef}
          label={t.importTextLabel}
          hint={t.importTextHint}
          error={error ? t.importTextErrors[error] : null}
          value={text}
          rows={6}
          dir="ltr"
          spellCheck={false}
          autoCapitalize="off"
          autoCorrect="off"
          data-testid="backup-text"
          onValueChange={(v) => {
            setText(v)
            if (error) setError(null)
          }}
        />
        {canPaste && (
          <Button variant="secondary" block icon={<ClipboardTextIcon />} onClick={() => void paste()}>
            {t.pasteText}
          </Button>
        )}
      </div>
    </Sheet>
  )
}
