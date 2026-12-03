import { expect, test } from '@playwright/test'
import { onboard } from './support'

/** QA round 3 regressions (360 × 780, English). */
test('editor undo toast stays clear of Add exercise; custom form preselects a muscle', async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 780 })
  await onboard(page, { locale: 'en' })
  await page.goto('./#/programs')
  await page.getByRole('link', { name: /My program/ }).first().click()
  await page.getByRole('link', { name: /Workout A/ }).first().click()
  await page.getByRole('button', { name: 'Edit Decline Barbell Bench Press' }).click()
  await page.getByRole('button', { name: 'Remove exercise' }).click()
  const toast = page.locator('[data-sonner-toast]').filter({ hasText: 'Removed' })
  await expect(toast).toBeVisible()
  await page.waitForTimeout(600)
  const add = page.getByRole('button', { name: 'Add exercise' })
  const tb = (await toast.boundingBox())!
  const ab = (await add.boundingBox())!
  // The Undo toast of a removal never sits on the in-flow "Add exercise" (the natural next tap).
  expect(tb.y + tb.height <= ab.y || tb.y >= ab.y + ab.height).toBe(true)
  await add.click({ timeout: 3000 })
  const picker = page.getByRole('dialog')
  await picker.getByRole('searchbox').fill('Landmine press')
  await picker.getByRole('button', { name: /Create “Landmine press”/ }).click()
  const form = page.getByRole('dialog', { name: 'New exercise' })
  await form.getByRole('radio', { name: 'Shoulders' }).click()
  await page.waitForTimeout(300)
  const pressed = await form.locator('[aria-pressed="true"], [aria-checked="true"]').allInnerTexts()
  // A new custom exercise always counts toward a muscle: the group's main one is preselected.
  expect(pressed).toContain('Side delts')
})
