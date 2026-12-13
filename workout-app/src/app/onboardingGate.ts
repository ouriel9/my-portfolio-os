/**
 * First-run gate. Until settings.onboarded is true, every route except /onboarding
 * and /dev/* redirects to /onboarding (App's OnboardingGuard + a pre-render check in main.tsx).
 *
 * Tests and screenshot tooling can bypass it:
 *   localStorage.setItem('forma.dev.skipOnboarding', '1')
 */
export const SKIP_ONBOARDING_KEY = 'forma.dev.skipOnboarding'

export function shouldSkipOnboarding(path: string): boolean {
  if (path.startsWith('/onboarding') || path.startsWith('/dev')) return true
  try {
    return localStorage.getItem(SKIP_ONBOARDING_KEY) === '1'
  } catch {
    return false
  }
}
