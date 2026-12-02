/**
 * /programs — every program (active one first), tap to edit, per-program
 * actions (set active, duplicate, delete) in a sheet, and "New program"
 * (template or blank).
 */
import { useMemo, useState } from 'react'
import { Link, useLocation } from 'wouter'
import { deleteProgram, duplicateProgram } from '@/core/repo'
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
} from '@/ui'
import { CheckCircleIcon, CopyIcon, DotsThreeIcon, PencilSimpleIcon, PlusIcon, TrashIcon } from '@/ui/icons'
import { cn } from '@/ui/cn'
import { setActiveProgram } from './data'
import { Interp } from './components/Interp'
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
    await deleteProgram(p.id)
    toast(t.deleted(p.name))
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
        <EmptyState
          title={t.emptyTitle}
          description={t.emptyBody}
          action={{ label: t.newProgram, onClick: () => setNewOpen(true), icon: <PlusIcon weight="bold" /> }}
        />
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
        <span className="truncate text-body font-medium text-ink">{program.name}</span>
        <span className="flex min-w-0 items-center gap-1.5 text-caption text-ink-2">
          {active && (
            <>
              <CheckCircleIcon size={16} weight="fill" className="shrink-0 text-ink" aria-hidden />
              <span className="font-semibold text-ink">{t.active}</span>
              <span aria-hidden>·</span>
            </>
          )}
          <span className="truncate">
            <Interp
              text={t.programMeta(exercises)}
              values={{ split: <Num value={splitLabel(program.workouts)} />, n: <Num value={exercises} /> }}
            />
          </span>
        </span>
      </Link>
      <IconButton label={t.programActions(program.name)} icon={<DotsThreeIcon weight="bold" />} className="me-2" onClick={onMore} />
    </li>
  )
}
