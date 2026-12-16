/**
 * /stretching: the Stretching screen (V3-SPEC §9.2, §10.4 row 33). The routines (the six bundled
 * ones, the weekly whole-body one with its honest expect line (§9.8), and the lifter's own) with a still of their first items, this week's seconds per area and
 * side against a soft target (shown, never nagged), the progression offers of weeks 3 to 6, the
 * hidden routines and "New routine". A routine opens its own page (preview, days, start, editor).
 * V3-WORKOUT-UX §3.16: each routine row has its own ▶ (start without opening the page); "This week"
 * is one line until something is stretched, then a closed row ("2 of 8 areas at the target") over
 * the areas, each read right side first (the dominant side first for the shoulder).
 */
import { useMemo, useState, type ReactNode } from 'react'
import { Link, useLocation } from 'wouter'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { db } from '@/core/db'
import { STRETCH_TARGETS, WEEKLY_TARGET_SEC, type StretchTargetId } from '@/data/stretches'
import { useL, useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { Interp } from '@/features/programs/components/Interp'
import { Button, Duration, IconButton, ListGroup, ListRow, Num, PageHeader, Sheet, SkeletonGroup, SkeletonRow, TextField, toast } from '@/ui'
import { Collapsible } from '@/ui/Collapsible'
import { EyeIcon, BookOpenTextIcon, PlayIcon, PlusIcon } from '@/ui/icons'
import { STRETCH_LIBRARY } from '@/data/library'
import { exStrings } from '@/features/exercises/strings'
import { useStartStretch } from './useStartStretch'
import { routineWeekdays } from '@/features/schedule/plan'
import { usePlan } from '@/features/schedule/planData'
import { Thumb, useWeekdayNames } from './components/shared'
import { useProgressionOffers, useRoutines, useStretchWeek } from './hooks'
import { dominantSide } from './lib/expand'
import { blankRoutine, hiddenRoutines, routineMeta, shownRoutines, visibleSlots } from './lib/model'
import { applyOffer, clearTight, type ProgressionOffer } from './lib/progression'
import { routineBlurb, routineExpect, routineName } from './lib/seed'
import { targetShare } from './lib/weekly'
import { stretchStrings } from './strings'

export default function StretchingPage() {
  const t = useStrings(stretchStrings)
  const x = useStrings(exStrings)
  const { locale } = useL()
  const settings = useSettings()
  const [, go] = useLocation()
  const now = useMemo(() => Date.now(), [])
  const rows = useRoutines()
  const week = useStretchWeek(now)
  const offers = useProgressionOffers(rows, week, now)
  const days = useWeekdayNames()
  // 3.2: a routine's days are the weekly plan's (Library › Weekly plan changes them).
  const plan = usePlan()
  const [hiddenOpen, setHiddenOpen] = useState(false)
  const [newOpen, setNewOpen] = useState(false)
  const dominant = dominantSide(settings.dominantHand)
  const { start, starting, sheet: startSheet } = useStartStretch()

  const shown = rows ? shownRoutines(rows) : []
  const hidden = rows ? hiddenRoutines(rows) : []

  return (
    <>
      <PageHeader title={t.title} back={routes.exercises} subtitle={t.intro} />
      <div className="flex flex-col gap-6 pb-6" data-testid="stretching-page">

        {rows === undefined ? (
          <SkeletonGroup label={t.routines}>
            <SkeletonRow />
            <SkeletonRow />
            <SkeletonRow />
          </SkeletonGroup>
        ) : (
          <ListGroup title={t.routines}>
            {shown.map((r) => {
              const meta = routineMeta(r, dominant, settings.stretchSleeper)
              const slots = visibleSlots(r, settings.stretchSleeper)
              const name = routineName(r, locale)
              const dayLabel = routineWeekdays(plan?.week, r.id)
                .map((d) => days[d])
                .join(' ')
              const expect = routineExpect(r, locale)
              return (
                <RoutineRow
                  key={r.id}
                  href={routes.stretchRoutine(r.id)}
                  label={name}
                  play={
                    <IconButton
                      label={t.startRoutine(name)}
                      icon={<PlayIcon weight="fill" />}
                      disabled={starting || slots.length === 0}
                      onClick={() => start(r.id)}
                      className="-me-1"
                    />
                  }
                  description={
                    <>
                      <Interp text={t.min} values={{ n: <Num value={meta.min} /> }} />
                      {' · '}
                      {meta.items === 1 ? t.item1 : <Interp text={t.items} values={{ n: <Num value={meta.items} /> }} />}
                      {dayLabel && (
                        <>
                          {' '}
                          {' · '} {dayLabel}
                        </>
                      )}
                      {r.record === false && (
                        <>
                          {' '}
                          {' · '} {t.guideOnlyShort}
                        </>
                      )}
                      {expect && (
                        <span className="mt-1 block text-ink-3" data-testid="routine-expect">
                          {expect}
                        </span>
                      )}
                    </>
                  }
                  thumbs={
                    <span className="flex shrink-0 items-center gap-1 empty:hidden" aria-hidden>
                      {slots.slice(0, 2).map((s) => (
                        <Thumb key={s.id} item={s.exerciseId} label="" size={36} />
                      ))}
                    </span>
                  }
                />
              )
            })}
            <ListRow icon={<PlusIcon />} label={t.newRoutine} onClick={() => setNewOpen(true)} />
          </ListGroup>
        )}

        {/* 3.2: the catalog of every item lives here, stretching's one home (the Library has no chip). */}
        <ListGroup>
          <ListRow
            icon={<BookOpenTextIcon />}
            label={x.stretchCatalog}
            description={x.stretchCatalogHelp(STRETCH_LIBRARY.length)}
            href={routes.stretchCatalog}
          />
          {hidden.length > 0 && (
            <ListRow
              icon={<EyeIcon />}
              label={t.hidden}
              detail={<Interp text={t.hiddenCount} values={{ n: <Num value={hidden.length} /> }} />}
              onClick={() => setHiddenOpen(true)}
            />
          )}
        </ListGroup>

        {week && <WeekGroup week={week} />}

        {offers.length > 0 && (
          <ListGroup title={t.progress} footer={t.progressBody}>
            {offers.map((o) => (
              <OfferRow key={`${o.routineId}:${o.slotId}`} offer={o} />
            ))}
          </ListGroup>
        )}

      </div>

      <Sheet open={hiddenOpen} onOpenChange={setHiddenOpen} title={t.hidden}>
        <ListGroup>
          {hidden.map((r) => (
            <ListRow
              key={r.id}
              label={routineName(r, locale)}
              description={routineBlurb(r, locale)}
              detail={t.unhide}
              onClick={async () => {
                await db.routines.update(r.id, {
                  hidden: false,
                  updatedAt: Date.now(),
                })
                tap()
                if (hidden.length === 1) setHiddenOpen(false)
              }}
            />
          ))}
        </ListGroup>
      </Sheet>

      {startSheet}

      <NewRoutineSheet
        open={newOpen}
        onOpenChange={setNewOpen}
        onCreate={async (name) => {
          const r = blankRoutine(name, 'mobility')
          await db.routines.put(r)
          toast(t.created)
          setNewOpen(false)
          go(routes.stretchRoutine(r.id, true))
        }}
      />
    </>
  )
}

/** A routine row: the row opens its page; its ▶ starts it (a sibling, never a button inside the link). */
function RoutineRow({ href, label, description, thumbs, play }: { href: string; label: ReactNode; description: ReactNode; thumbs: ReactNode; play: ReactNode }) {
  return (
    <li className="relative flex items-center after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:start-4 after:h-px after:bg-line after:content-[''] last:after:hidden">
      <Link href={href} className="flex min-h-14 min-w-0 flex-1 select-none items-center gap-3 py-2 ps-4 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press">
        <span className="flex min-w-0 flex-1 flex-col">
          <span className="text-body break-words text-ink">{label}</span>
          <span className="text-caption text-ink-2 break-words">{description}</span>
        </span>
        {thumbs}
      </Link>
      <span className="shrink-0 pe-3 ps-1">{play}</span>
    </li>
  )
}

/**
 * "This week": nothing done reads as one line; otherwise a closed row ("2 of 8 areas at the target")
 * over one row per area. Every area reads right side first; the shoulder's dominant / other become
 * right / left once the dominant hand is known, so all rows share one order.
 */
function WeekGroup({ week }: { week: NonNullable<ReturnType<typeof useStretchWeek>> }) {
  const t = useStrings(stretchStrings)
  const { text } = useL()
  const { dominantHand } = useSettings()
  if (week.anySec <= 0) {
    return (
      <section aria-labelledby="stretch-week" className="flex flex-col">
        <h2 id="stretch-week" className="flex min-h-11 items-end px-4 pb-1 text-label text-ink-2">
          {t.week}
        </h2>
        <p className="border-y border-line px-4 py-3 text-body text-ink-2" data-testid="stretch-week-empty">
          {t.weekNone}
        </p>
      </section>
    )
  }
  const rows = STRETCH_TARGETS.map((tg) => {
    const row = week.totals[tg.id]
    // [label, seconds] pairs, right side first.
    let sides: Array<[string, number]>
    if (!tg.dominance) sides = [[t.side.right, row.right], [t.side.left, row.left]]
    else if (dominantHand === 'right') sides = [[t.side.right, row.dominant], [t.side.left, row.other]]
    else if (dominantHand === 'left') sides = [[t.side.right, row.other], [t.side.left, row.dominant]]
    else sides = [[t.side.dominant, row.dominant], [t.side.other, row.other]]
    const share = Math.min(targetShare(sides[0][1]), targetShare(sides[1][1]))
    return { tg, sides, share }
  })
  const atTarget = rows.filter((r) => r.share >= 1).length
  return (
    <section className="flex flex-col">
      <h2 className="flex min-h-11 items-end px-4 pb-1 text-label text-ink-2">{t.week}</h2>
      <Collapsible className="border-t" level={3} title={t.weekAtTarget(atTarget, rows.length)} panelClassName="pb-2">
        <ListGroup bare footer={t.weekFooter}>
          {rows.map(({ tg, sides, share }) => (
            <ListRow
              key={tg.id}
              label={text(tg.name)}
              description={
                <span className="flex flex-col gap-1">
                  <span>
                    {sides[0][0]} <Duration seconds={sides[0][1]} /> · {sides[1][0]} <Duration seconds={sides[1][1]} />
                  </span>
                  <span aria-hidden className="block h-1 w-full overflow-hidden rounded-full bg-sunk">
                    <span className="block h-full rounded-full bg-ink-2" style={{ width: `${Math.round(Math.min(1, share) * 100)}%` }} />
                  </span>
                </span>
              }
              detail={
                <Interp
                  text={t.targetOf}
                  values={{
                    sec: <Duration seconds={Math.min(sides[0][1], sides[1][1])} />,
                    goal: <Duration seconds={WEEKLY_TARGET_SEC} />,
                  }}
                />
              }
            />
          ))}
        </ListGroup>
      </Collapsible>
    </section>
  )
}

function OfferRow({ offer }: { offer: ProgressionOffer }) {
  const t = useStrings(stretchStrings)
  const { text } = useL()
  const target = STRETCH_TARGETS.find((x) => x.id === (offer.target as StretchTargetId))
  const apply = async () => {
    const r = await db.routines.get(offer.routineId)
    if (!r) return
    await db.routines.put({ ...applyOffer(r, offer), updatedAt: Date.now() })
    await clearTight(offer.target)
    toast(t.offerApplied)
  }
  return (
    <ListRow
      label={
        <Interp
          text={offer.kind === 'pnf' ? t.offerPnf : t.offerHold}
          values={{
            target: target ? text(target.name) : '',
            from: <Num value={offer.from} />,
            to: <Num value={offer.to} />,
          }}
        />
      }
      trailing={
        <Button size="md" variant="secondary" onClick={() => void apply()}>
          {t.accept}
        </Button>
      }
    />
  )
}

function NewRoutineSheet({ open, onOpenChange, onCreate }: { open: boolean; onOpenChange: (o: boolean) => void; onCreate: (name: string) => void }) {
  const t = useStrings(stretchStrings)
  const [name, setName] = useState('')
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.newRoutine}
      keyboardAware
      footer={
        <Button size="lg" block disabled={!name.trim()} onClick={() => onCreate(name)}>
          {t.newRoutine}
        </Button>
      }
    >
      <div className="pb-2">
        <TextField label={t.newName} value={name} onValueChange={setName} maxLength={40} />
      </div>
    </Sheet>
  )
}
