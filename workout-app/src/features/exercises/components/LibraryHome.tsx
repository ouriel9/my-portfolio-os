/**
 * The Library's own rows (3.2, requests §0): the one home of what the lifter has set up. The
 * program (straight to the active one; the list of all programs is one row inside it), the weekly
 * plan, stretching and the tools, each a row with one line on what is there. Shown while browsing;
 * a search or a filter is about exercises and hides them.
 */
import { routes } from '@/app/routes'
import type { Program } from '@/core/types'
import { useStrings } from '@/i18n'
import { ListGroup, ListRow, Num } from '@/ui'
import { CalculatorIcon, CalendarBlankIcon, NoteIcon, PersonSimpleTaiChiIcon } from '@/ui/icons'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { Interp } from '@/features/programs/components/Interp'
import { splitLabel } from '@/features/programs/model'
import { programStrings } from '@/features/programs/strings'
import { usePlanSummary } from '@/features/schedule/components/PlanSummary'
import { planStrings } from '@/features/schedule/planStrings'
import { useRoutines } from '@/features/stretching/hooks'
import { exStrings } from '../strings'

export function LibraryHome({ program }: { program: Program | null }) {
  const t = useStrings(planStrings)
  const p = useStrings(programStrings)
  const x = useStrings(exStrings)
  const routines = useRoutines()
  const shown = routines?.filter((r) => !r.hidden)
  const plan = usePlanSummary(program)
  const exercises = program?.workouts.reduce((n, w) => n + w.exercises.length, 0) ?? 0

  return (
    <div className="mt-3" data-testid="library-home">
      <ListGroup>
        <ListRow
          icon={<NoteIcon />}
          label={t.myProgram}
          description={
            program ? (
              <MetaLine>
                {[
                  // The default program is called "My program": its name would only repeat the label.
                  program.name.trim() !== t.myProgram && <bdi key="n">{program.name}</bdi>,
                  <span key="m">
                    <Interp text={p.programMeta(exercises)} values={{ split: <Num value={splitLabel(program.workouts)} />, n: <Num value={exercises} /> }} />
                  </span>,
                ].filter(Boolean)}
              </MetaLine>
            ) : (
              t.chooseProgram
            )
          }
          href={program ? routes.program(program.id) : routes.programs}
        />
        <ListRow
          icon={<CalendarBlankIcon />}
          label={t.weekPlan}
          description={plan}
          href={routes.schedule}
        />
        <ListRow
          icon={<PersonSimpleTaiChiIcon />}
          label={t.stretching}
          // The routines and the catalog of every item (its one home, 3.2).
          description={shown ? <MetaLine>{[t.routines(shown.length), x.stretchCatalog]}</MetaLine> : undefined}
          href={routes.stretching}
        />
        <ListRow icon={<CalculatorIcon />} label={t.tools} description={t.toolsHelp} href={routes.tools()} />
      </ListGroup>
    </div>
  )
}
