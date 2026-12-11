/**
 * The demo sheet of the focus screen (3.0.1): the exercise's 3D movement in a full-height sheet,
 * the viewer first and large (it plays at once and brings its own view and mode controls), the short
 * cues under it. It is a look, not a step: nothing here touches the workout controller, so the
 * timer, the rest countdown, the notification and the watch run on and undo is untouched.
 *
 * Loaded with React.lazy by FocusMain: the viewer (anatomy panels, the lazy three.js chunk) stays
 * out of the workout screen's own bundle until the first tap.
 */
import { useExerciseById } from '@/features/exercises/hooks'
import { hasCues, RichCues } from '@/features/exercises/components/RichCues'
import { TechniqueViewer } from '@/features/exercises/components/TechniqueViewer'
import { Sheet } from '@/ui/Sheet'

export default function DemoSheet({
  open,
  onOpenChange,
  exerciseId,
  name,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  exerciseId: string
  name: string
}) {
  const exercise = useExerciseById(exerciseId)
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={name} fullHeight contentClassName="pt-1">
      <div data-focus-demo="">
        {exercise && (
          <TechniqueViewer
            exercise={exercise}
            tall
            // The whole figure doing the movement, whatever look the device remembers (the work map zooms in on
            // the muscles, and the bar and hands of a bench press leave the frame at lockout).
            openMode="clay"
            // The cues come right under the viewer's own controls, before its long muscle list.
            below={
              hasCues(exerciseId) && (
                <div className="-mx-4">
                  <RichCues exerciseId={exerciseId} compact limit={4} />
                </div>
              )
            }
          />
        )}
      </div>
    </Sheet>
  )
}
