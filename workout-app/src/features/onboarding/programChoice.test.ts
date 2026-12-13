import { beforeEach, describe, expect, it } from 'vitest'
import { db } from '@/core/db'
import { getMeta, getSettings, saveProgram, updateSettings } from '@/core/repo'
import { ACTIVE_PROGRAM_KEY, type ActiveRecord } from '@/features/schedule/schedule'
import { ensureSeed } from '@/app/seed'
import { TEMPLATES } from '@/data/programs'
import { applyProgramChoice, matchesTemplate } from './programChoice'

beforeEach(async () => {
  await Promise.all(db.tables.map((t) => t.clear()))
})

const active = async () => {
  const s = await getSettings()
  return s.activeProgramId ? db.programs.get(s.activeProgramId) : null
}

describe('matchesTemplate', () => {
  it('recognises an unedited template in either language', () => {
    const tpl = TEMPLATES.find((t) => t.id === 'my-ab')!
    expect(matchesTemplate(tpl.build('he'), 'my-ab')).toBe(true)
    expect(matchesTemplate(tpl.build('en'), 'ppl')).toBe(false)
    const edited = tpl.build('en')
    edited.workouts[0].exercises.pop()
    expect(matchesTemplate(edited, 'my-ab')).toBe(false)
  })
})

describe('applyProgramChoice', () => {
  it('keeps the seeded A/B and rebuilds it in the chosen language', async () => {
    await ensureSeed()
    const before = (await db.programs.toArray())[0]
    await saveProgram({ ...before, name: 'התוכנית שלי' })
    await applyProgramChoice('my-ab', 'en')
    const programs = await db.programs.toArray()
    expect(programs).toHaveLength(1)
    expect(programs[0].id).toBe(before.id)
    expect(programs[0].name).toBe('My program')
    expect((await active())?.id).toBe(before.id)
  })

  it('installs another template and removes the unused seed', async () => {
    await ensureSeed()
    await applyProgramChoice('ppl', 'en')
    const programs = await db.programs.toArray()
    expect(programs).toHaveLength(1)
    expect(matchesTemplate(programs[0], 'ppl')).toBe(true)
    expect((await active())?.id).toBe(programs[0].id)
  })

  it('"build my own later" leaves no program and none active', async () => {
    await ensureSeed()
    await applyProgramChoice('none', 'en')
    expect(await db.programs.count()).toBe(0)
    expect((await getSettings()).activeProgramId).toBeNull()
  })

  it('never deletes a seeded program that already has workouts', async () => {
    await ensureSeed()
    const seeded = (await db.programs.toArray())[0]
    await db.sessions.put({ id: 's1', programId: seeded.id, title: 'A', startedAt: 1, endedAt: 2, exercises: [] })
    await applyProgramChoice('full-body', 'en')
    const ids = (await db.programs.toArray()).map((p) => p.id)
    expect(ids).toContain(seeded.id)
    expect(ids).toHaveLength(2)
    expect((await active())?.id).not.toBe(seeded.id)
  })

  it('records the program that becomes active (schedule.active)', async () => {
    await ensureSeed()
    await applyProgramChoice('ppl', 'en')
    const ppl = (await active())!
    expect((await getMeta<ActiveRecord>(ACTIVE_PROGRAM_KEY))?.programId).toBe(ppl.id)
  })

  it('keeping the seeded A/B records it when it was not the active one yet', async () => {
    await ensureSeed()
    const seeded = (await db.programs.toArray())[0]
    await updateSettings({ activeProgramId: null })
    await db.meta.clear()
    await applyProgramChoice('my-ab', 'en')
    expect((await active())?.id).toBe(seeded.id)
    expect((await getMeta<ActiveRecord>(ACTIVE_PROGRAM_KEY))?.programId).toBe(seeded.id)
  })

  it('seeds first when the database was wiped', async () => {
    await applyProgramChoice('my-ab', 'he')
    const programs = await db.programs.toArray()
    expect(programs).toHaveLength(1)
    expect(programs[0].name).toBe('התוכנית שלי')
  })
})
