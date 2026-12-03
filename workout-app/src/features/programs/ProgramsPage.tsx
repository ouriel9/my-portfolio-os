/**
 * /programs — every program (active one first), tap to edit, per-program
 * actions (set active, duplicate, delete) in a sheet, and "New program"
 * (template or blank).
 */
import { useMemo, useState } from 'react'
import { Link, useLocation } from 'wouter'
import { duplicateProgram } from '@/core/repo'
import type { Program } from '@/core/types'
import { usePrograms } from '@/app/hooks'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { useStrings } from '@/i18n'
import {
  Button,
  ConfirmDialog,
  EmptyState,
  IconButton,
  ListGroup,
  ListRow,
  Num,
  PageHeader,
  Sheet,
  SkeletonGroup,
  SkeletonRow,
  toast,
  toastUndo,
} from '@/ui'
import { CheckCircleIcon, CopyIcon, DotsThreeIcon, PencilSimpleIcon, PlusIcon, TrashIcon } from '@/ui/icons'
import { cn } from '@/ui/cn'
import { archiveProgram, restoreProgram, setActiveProgram } from './data'
import { Interp } from './components/Interp'
import { metaParts } from '@/features/exercises/text'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { NewProgramSheet } from './components/NewProgramSheet'
import { splitLabel } from './model'
import { programStrings } from './strings'

export default function ProgramsPage() {
  const t = useStrings(programStrings)
  const programs = usePrograms()
  const { activeProgramId } = useSettings()
  const [, navigate] = useLocation()
  const [newOpen, setNewOpen] = useState(false)
  const [menuFor, setMenuFor] = useState<Program | null>(null)
  const [menuOpen, setMenuOpen] = useState(false)
  const [confirmOpen, setConfirmOpen] = useState(false)

  // Active first, then oldest first (stable while editing; updatedAt would reshuffle the list).
  const sorted = useMemo(
    () =>
      programs &&
      [...programs].sort(
        (a, b) => Number(b.id === activeProgramId) - Number(a.id === activeProgramId) || a.createdAt - b.createdAt,
      ),
    [programs, activeProgramId],
  )

  const openMenu = (p: Program) => {
    setMenuFor(p)
    setMenuOpen(true)
  }

  const onDuplicate = async (p: Program) => {
    setMenuOpen(false)
    const copy = await duplicateProgram(p.id, t.copySuffix)
    if (copy) toast(t.duplicated)
  }

  const onDelete = async (p: Program) => {
    const done = await archiveProgram(p.id)
    if (done) toastUndo(t.deleted(p.name), () => void restoreProgram(p.id, done.wasActive))
  }

  return (
    <>
      <PageHeader title={t.programs} back={routes.train} />

      {sorted === undefined ? (
        <SkeletonGroup className="border-y border-line">
          <SkeletonRow leading={false} />
          <SkeletonRow leading={false} />
        </SkeletonGroup>
      ) : sorted.length === 0 ? (
        <>
          <EmptyState fill title={t.emptyTitle} description={t.emptyBody} />
          {/* The one primary action sits in the thumb zone, under the centred message. */}
          <div className="mt-auto px-4 pb-4 pt-6">
            <Button size="lg" block icon={<PlusIcon weight="bold" />} onClick={() => setNewOpen(true)}>
              {t.newProgram}
            </Button>
          </div>
        </>
      ) : (
        <>
          <ul role="list" className="flex flex-col border-y border-line">
            {sorted.map((p) => (
              <ProgramRow key={p.id} program={p} active={p.id === activeProgramId} onMore={() => openMenu(p)} />
            ))}
          </ul>
          <div className="mt-6 px-4">
            <Button variant="secondary" block icon={<PlusIcon weight="bold" />} onClick={() => setNewOpen(true)}>
              {t.newProgram}
            </Button>
          </div>
        </>
      )}

      <NewProgramSheet
        open={newOpen}
        onOpenChange={setNewOpen}
        activate="if-none"
        onCreated={(p) => navigate(routes.program(p.id))}
      />

      {menuFor && (
        <Sheet open={menuOpen} onOpenChange={setMenuOpen} title={menuFor.name}>
          <ListGroup insetDividers={false} className="-mx-4">
            {menuFor.id !== activeProgramId && (
              <ListRow
                icon={<CheckCircleIcon />}
                label={t.setActiveProgram}
                onClick={() => {
                  setMenuOpen(false)
                  void setActiveProgram(menuFor.id)
                }}
              />
            )}
            <ListRow
              icon={<PencilSimpleIcon />}
              label={t.editProgram}
              onClick={() => {
                setMenuOpen(false)
                navigate(routes.program(menuFor.id))
              }}
            />
            <ListRow icon={<CopyIcon />} label={t.duplicate} onClick={() => void onDuplicate(menuFor)} />
            <ListRow
              icon={<TrashIcon />}
              label={t.delete}
              destructive
              onClick={() => {
                setMenuOpen(false)
                setConfirmOpen(true)
              }}
            />
          </ListGroup>
        </Sheet>
      )}

      {menuFor && (
        <ConfirmDialog
          open={confirmOpen}
          onOpenChange={setConfirmOpen}
          title={t.deleteTitle(menuFor.name)}
          description={t.deleteBody}
          confirmLabel={t.delete}
          onConfirm={() => onDelete(menuFor)}
        />
      )}
    </>
  )
}

function ProgramRow({ program, active, onMore }: { program: Program; active: boolean; onMore: () => void }) {
  const t = useStrings(programStrings)
  const exercises = program.workouts.reduce((n, w) => n + w.exercises.length, 0)
  return (
    <li
      className={cn(
        'relative flex items-center',
        "after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:start-4 after:h-px after:bg-line after:content-[''] last:after:hidden",
      )}
    >
      <Link
        href={routes.program(program.id)}
        className="flex min-h-14 min-w-0 flex-1 select-none flex-col justify-center py-2 ps-4 pe-2 outline-offset-[-2px] transition-colors duration-fast active:bg-press"
      >
        <span className="line-clamp-2 text-body font-medium text-ink [overflow-wrap:anywhere]">{program.name}</span>
        {/* Wraps instead of cutting the count at large text sizes. */}
        <MetaLine className="text-caption text-ink-2">
          {[
            active && (
              <span key="active" className="inline-flex items-center gap-1.5">
                <CheckCircleIcon size={16} weight="fill" className="shrink-0 text-ink" aria-hidden />
                <span className="font-semibold text-ink">{t.active}</span>
              </span>
            ),
            // "A/B · 21 exercises": each part is its own item, so a wrap never strands a "·".
            ...metaParts(t.programMeta(exercises)).map((part, i) => (
              <Interp
                key={i}
                text={part}
                values={{ split: <Num value={splitLabel(program.workouts)} />, n: <Num value={exercises} /> }}
              />
            )),
          ].filter(Boolean)}
        </MetaLine>
      </Link>
      <IconButton label={t.programActions(program.name)} icon={<DotsThreeIcon weight="bold" />} className="me-2" onClick={onMore} />
    </li>
  )
}
