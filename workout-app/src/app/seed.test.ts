import { beforeEach, describe, expect, it } from 'vitest'
import { db } from '@/core/db'
import { ensureSeed, installTemplate } from './seed'

describe('ensureSeed', () => {
  beforeEach(async () => {
    await db.delete()
    await db.open()
  })
  it('is safe to call concurrently and installs exactly one program', async () => {
    await Promise.all([ensureSeed(), ensureSeed(), ensureSeed()])
    expect(await db.programs.count()).toBe(1)
    const s = await db.settings.get('app')
    expect(s?.activeProgramId).toBeTruthy()
  })
  it('records the template on the seeded program', async () => {
    await ensureSeed()
    const [p] = await db.programs.toArray()
    expect(p.templateId).toBe('my-ab')
  })
  it('installTemplate stores the template id on the new program', async () => {
    const p = await installTemplate('ppl', false)
    expect(p?.templateId).toBe('ppl')
    expect((await db.programs.get(p!.id))?.templateId).toBe('ppl')
    expect(await installTemplate('no-such-template')).toBeNull()
  })
  it('does not reinstall after onboarding', async () => {
    await db.settings.put({ ...(await db.settings.get('app')), id: 'app', onboarded: true } as never)
    await ensureSeed()
    expect(await db.programs.count()).toBe(0)
  })
})
