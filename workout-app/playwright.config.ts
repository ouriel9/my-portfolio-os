import { defineConfig, devices } from '@playwright/test'

/**
 * E2E: builds the app and serves the production bundle on PORT (vite preview).
 * Run with `npm run e2e` (= `playwright test --trace off`).
 *
 * E2E_BASE_URL=http://localhost:5174/ points the suite at an already running
 * server (e.g. `vite --port 5174`) and skips the build, for quick iteration.
 */
const PORT = 4318
const external = process.env.E2E_BASE_URL

const phone = (width: number, height: number) => ({
  ...devices['Pixel 7'],
  viewport: { width, height },
  screen: { width, height },
  deviceScaleFactor: 1,
  locale: 'he-IL',
  timezoneId: 'Asia/Jerusalem',
})

export default defineConfig({
  testDir: './e2e',
  timeout: 90_000,
  expect: { timeout: 10_000 },
  fullyParallel: false,
  workers: 1,
  retries: 0,
  reporter: [['list']],
  use: {
    baseURL: external ?? `http://localhost:${PORT}/`,
    trace: 'off',
    screenshot: 'only-on-failure',
  },
  projects: [
    // The whole suite on a typical phone.
    { name: 'phone-390', use: phone(390, 844) },
    // The core logging loop again on a small phone (no horizontal overflow, keypad fits).
    { name: 'phone-360', use: phone(360, 780), grep: /@small/ },
  ],
  webServer: external
    ? undefined
    : {
        command: `npx vite build && npx vite preview --port ${PORT} --strictPort`,
        url: `http://localhost:${PORT}/`,
        reuseExistingServer: true,
        timeout: 180_000,
      },
})
