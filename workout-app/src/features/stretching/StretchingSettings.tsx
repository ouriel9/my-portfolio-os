/**
 * Settings › Stretching (V3-SPEC §10.4 rows 34 and 42): the dominant hand and the backhand (the
 * dominant side goes first and gets the extra shoulder sets; a one-handed backhand puts extra work
 * on the wrist items), the modified sleeper (opt-in, off, behind a safety sheet) and the 3-2-1
 * ticks. The integrator mounts `<StretchingSettings />` once in SettingsPage (docs/v3-requests/stretch.md).
 */
import { useState } from 'react'
import { setSettings, useSettings } from '@/app/settings'
import { routes } from '@/app/routes'
import { ChoiceSheet } from '@/features/settings/components/ChoiceSheet'
import { useStrings } from '@/i18n'
import { Button, ListGroup, ListRow, Sheet } from '@/ui'
import { PersonSimpleTaiChiIcon, TimerIcon, WarningCircleIcon } from '@/ui/icons'
import { syncSleeper } from './lib/seed'
import { stretchStrings } from './strings'

type Picker = 'hand' | 'backhand' | 'sleeper' | null

export function StretchingSettings() {
  const t = useStrings(stretchStrings)
  const s = useSettings()
  const [picker, setPicker] = useState<Picker>(null)
  const close = (open: boolean) => !open && setPicker(null)

  const setSleeper = async (on: boolean) => {
    await setSettings({ stretchSleeper: on })
    await syncSleeper(on)
  }

  return (
    <>
      <ListGroup title={t.settingsGroup} footer={t.settingsFooter}>
        <ListRow icon={<PersonSimpleTaiChiIcon />} label={t.openScreen} href={routes.stretching} />
        <ListRow label={t.settingsHand} detail={s.dominantHand ? t[s.dominantHand] : t.settingsNotAsked} onClick={() => setPicker('hand')} chevron />
        <ListRow
          label={t.settingsBackhand}
          detail={s.backhand ? (s.backhand === 'one' ? t.one : t.two) : t.settingsNotAsked}
          onClick={() => setPicker('backhand')}
          chevron
        />
        <ListRow
          icon={<WarningCircleIcon />}
          label={t.settingsSleeper}
          description={t.settingsSleeperHelp}
          switch={{ checked: s.stretchSleeper, onCheckedChange: (on) => (on ? setPicker('sleeper') : void setSleeper(false)) }}
        />
        <ListRow
          icon={<TimerIcon />}
          label={t.settingsTicks}
          description={t.settingsTicksHelp}
          switch={{ checked: s.guidedTicks, onCheckedChange: (guidedTicks) => void setSettings({ guidedTicks }) }}
        />
      </ListGroup>

      <ChoiceSheet<'right' | 'left'>
        open={picker === 'hand'}
        onOpenChange={close}
        title={t.settingsHand}
        value={s.dominantHand ?? 'right'}
        options={[
          { value: 'right', label: t.right },
          { value: 'left', label: t.left },
        ]}
        onChoose={(dominantHand) => void setSettings({ dominantHand })}
      />
      <ChoiceSheet<'one' | 'two'>
        open={picker === 'backhand'}
        onOpenChange={close}
        title={t.settingsBackhand}
        value={s.backhand ?? 'two'}
        options={[
          { value: 'two', label: t.two },
          { value: 'one', label: t.one },
        ]}
        onChoose={(backhand) => void setSettings({ backhand })}
      />
      <Sheet
        open={picker === 'sleeper'}
        onOpenChange={close}
        title={t.settingsSleeper}
        footer={
          <div className="flex flex-col gap-2">
            <Button
              size="lg"
              block
              onClick={() => {
                setPicker(null)
                void setSleeper(true)
              }}
            >
              {t.turnOn}
            </Button>
            <Button variant="ghost" block onClick={() => setPicker(null)}>
              {t.notNow}
            </Button>
          </div>
        }
      >
        <div className="flex flex-col gap-3 pb-2" data-testid="stretch-sleeper-sheet">
          <p className="text-body text-ink">{t.settingsSleeperHelp}</p>
          <p className="text-body text-ink-2">{t.safety}</p>
        </div>
      </Sheet>
    </>
  )
}
