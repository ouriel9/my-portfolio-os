/**
 * Reads a committed FIT fixture (src/core/fit/fixtures, generated with Garmin's FIT SDK encoder from
 * made-up values). Tests run in Node from the app folder; the app never imports this. `node:fs` is
 * loaded by name so the app's type check (browser libs only) does not need Node's types.
 */
export async function readFitFixture(name: string): Promise<Uint8Array> {
  const fs = (await import(/* @vite-ignore */ `node:${'fs'}`)) as { readFileSync(p: string): Uint8Array }
  const cwd = (globalThis as unknown as { process: { cwd(): string } }).process.cwd()
  return new Uint8Array(fs.readFileSync(`${cwd}/src/core/fit/fixtures/${name}.fit`))
}
