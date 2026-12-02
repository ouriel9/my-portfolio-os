import { beforeEach, describe, expect, it } from 'vitest'
import { db } from '@/core/db'
import { ensureSeed } from './seed'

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
  it('does not reinstall after onboarding', async () => {
    await db.settings.put({ ...(await db.settings.get('app')), id: 'app', onboarded: true } as never)
    await ensureSeed()
    expect(await db.programs.count()).toBe(0)
  })
})
