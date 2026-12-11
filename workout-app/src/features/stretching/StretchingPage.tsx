/**
 * /stretching: the Stretching screen (V3-SPEC §9.2, §10.4 row 33). The routines (the six bundled
 * ones, the weekly whole-body one with its honest expect line (§9.8), and the lifter's own) with a still of their first items, this week's seconds per area and
 * side against a soft target (shown, never nagged), the progression offers of weeks 3 to 6, the
 * hidden routines and "New routine". A routine opens its own page (preview, days, start, editor).
 */
import { useMemo, useState } from 'react'
import { useLocation } from 'wouter'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { db } from '@/core/db'
import { STRETCH_TARGETS, WEEKLY_TARGET_SEC, type StretchTargetId } from '@/data/stretches'
import { useL, useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { Interp } from '@/features/programs/components/Interp'
import { Button, Duration, ListGroup, ListRow, Num, PageHeader, Sheet, SkeletonGroup, SkeletonRow, TextField, toast } from '@/ui'
import { EyeIcon, PlusIcon } from '@/ui/icons'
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
  const { locale, text } = useL()
  const settings = useSettings()
  const [, go] = useLocation()
  const now = useMemo(() => Date.now(), [])
  const rows = useRoutines()
  const week = useStretchWeek(now)
  const offers = useProgressionOffers(rows, week, now)
  const days = useWeekdayNames()
  const [hiddenOpen, setHiddenOpen] = useState(false)
  const [newOpen, setNewOpen] = useState(false)
  const dominant = dominantSide(settings.dominantHand)

  const shown = rows ? shownRoutines(rows) : []
  const hidden = rows ? hiddenRoutines(rows) : []

  return (
    <>
      <PageHeader title={t.title} back={routes.train} />
      <div className="flex flex-col gap-6 pb-6" data-testid="stretching-page">
        <p className="px-4 text-body text-ink-2">{t.intro}</p>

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
              const dayLabel = (r.days ?? []).length ? (r.days ?? []).map((d) => days[d]).join(' ') : ''
              const expect = routineExpect(r, locale)
              return (
                <ListRow
                  key={r.id}
                  href={routes.stretchRoutine(r.id)}
                  label={name}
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
                          {' · '} {t.guideOnly}
                        </>
                      )}
                      {expect && (
                        <span className="mt-1 block text-ink-3" data-testid="routine-expect">
                          {expect}
                        </span>
                      )}
                    </>
                  }
                  trailing={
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

        {week && (
          <ListGroup title={t.week} footer={week.anySec > 0 ? t.weekFooter : t.weekEmpty}>
            {STRETCH_TARGETS.map((tg) => {
              const row = week.totals[tg.id]
              const a = tg.dominance ? row.dominant : row.left
              const b = tg.dominance ? row.other : row.right
              const la = tg.dominance ? t.side.dominant : t.side.left
              const lb = tg.dominance ? t.side.other : t.side.right
              const share = Math.min(targetShare(a), targetShare(b))
              return (
                <ListRow
                  key={tg.id}
                  label={text(tg.name)}
                  description={
                    <span className="flex flex-col gap-1">
                      <span>
                        {la} <Duration seconds={a} /> · {lb} <Duration seconds={b} />
                      </span>
                      <span aria-hidden className="block h-1 w-full overflow-hidden rounded-full bg-sunk">
                        <span className="block h-full rounded-full bg-ink-2" style={{ width: `${Math.round(share * 100)}%` }} />
                      </span>
                    </span>
                  }
                  detail={
                    <Interp
                      text={t.targetOf}
                      values={{
                        sec: <Duration seconds={Math.min(a, b)} />,
                        goal: <Duration seconds={WEEKLY_TARGET_SEC} />,
                      }}
                    />
                  }
                />
              )
            })}
          </ListGroup>
        )}

        {offers.length > 0 && (
          <ListGroup title={t.progress} footer={t.progressBody}>
            {offers.map((o) => (
              <OfferRow key={`${o.routineId}:${o.slotId}`} offer={o} />
            ))}
          </ListGroup>
        )}

        {hidden.length > 0 && (
          <ListGroup>
            <ListRow
              icon={<EyeIcon />}
              label={t.hidden}
              detail={<Interp text={t.hiddenCount} values={{ n: <Num value={hidden.length} /> }} />}
              onClick={() => setHiddenOpen(true)}
            />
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
