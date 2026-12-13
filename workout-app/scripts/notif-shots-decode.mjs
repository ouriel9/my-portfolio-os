#!/usr/bin/env node
/**
 * Pulls the notification screenshots out of a job log of .github/workflows/notification-shots.yml.
 *
 *   node workout-app/scripts/notif-shots-decode.mjs <job-log.txt | -> [out-dir]
 *
 * The workflow prints every PNG as base64 between "=====BEGIN PNG <name>=====" and
 * "=====END PNG <name>=====" (after a "PNG-INFO <name> bytes=<n> sha256=<hex>" line), and its
 * text files (manifest_*.tsv, info_*.txt, instrument_r*.txt, logcat_r*.txt) between
 * "=====BEGIN TEXT <name>=====" and "=====END TEXT <name>=====". This writes each one to
 * out-dir (default ./notif-shots) under its own name.
 *
 * Accepts the raw job log (every line starts with an ISO timestamp), the output of
 * `gh run view --log` (job and step name, tab-separated, before the timestamp), plain text, and
 * several jobs' logs concatenated. Every PNG is checked for the PNG signature and, when its
 * PNG-INFO line is there, its size and SHA-256. Exit code 1 when a block is broken or no PNG was
 * found.
 */
import { createHash } from 'node:crypto'
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join, resolve } from 'node:path'

const [, , input, outArg] = process.argv
if (!input || input === '-h' || input === '--help') {
  console.error('usage: node notif-shots-decode.mjs <job-log.txt | -> [out-dir]')
  process.exit(2)
}
const outDir = resolve(outArg ?? 'notif-shots')
const log = readFileSync(input === '-' ? 0 : input, 'utf8')

/** Optional "job<TAB>step<TAB>" (gh run view --log), optional BOM, then "2026-12-09T10:00:00.1234567Z ". */
const PREFIX = /^(?:[^\t]*\t[^\t]*\t)?\uFEFF?\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z ?/
// eslint-disable-next-line no-control-regex
const ANSI = /\x1b\[[0-9;]*[A-Za-z]/g
const PNG_SIGNATURE = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a])

const strip = (raw) => raw.replace(/\r$/, '').replace(PREFIX, '').replace(ANSI, '')

/** Only a plain file name may come out of a log: no directories, no leading dot. */
function safeName(name) {
  const base = name.split(/[\\/]/).pop() ?? ''
  const clean = base.replace(/[^A-Za-z0-9._-]/g, '_').replace(/^\.+/, '')
  return clean.slice(0, 200) || 'unnamed'
}

const used = new Set()
function uniqueName(name) {
  let out = safeName(name)
  if (used.has(out)) {
    const dot = out.lastIndexOf('.')
    const [stem, ext] = dot > 0 ? [out.slice(0, dot), out.slice(dot)] : [out, '']
    let k = 2
    while (used.has(`${stem}-${k}${ext}`)) k++
    out = `${stem}-${k}${ext}`
  }
  used.add(out)
  return out
}

const info = new Map()
const problems = []
let pngs = 0
let texts = 0
let current = null

mkdirSync(outDir, { recursive: true })

function finish(block) {
  if (block.kind === 'TEXT') {
    const file = uniqueName(block.name)
    writeFileSync(join(outDir, file), block.lines.join('\n') + '\n', 'utf8')
    texts++
    return
  }
  const b64 = block.lines.join('').replace(/\s+/g, '')
  if (!/^[A-Za-z0-9+/]*={0,2}$/.test(b64)) {
    problems.push(`${block.name}: not base64 (a line was cut or mixed with other output)`)
    return
  }
  const data = Buffer.from(b64, 'base64')
  if (data.length < 8 || !data.subarray(0, 8).equals(PNG_SIGNATURE)) {
    problems.push(`${block.name}: not a PNG`)
    return
  }
  const expected = info.get(block.name)
  if (expected) {
    const sha = createHash('sha256').update(data).digest('hex')
    if (data.length !== expected.bytes || sha !== expected.sha256) {
      problems.push(`${block.name}: ${data.length} bytes, sha256 ${sha.slice(0, 12)}…; the log said ${expected.bytes} bytes, ${expected.sha256.slice(0, 12)}…`)
      return
    }
  }
  const file = uniqueName(block.name)
  writeFileSync(join(outDir, file), data)
  pngs++
}

for (const raw of log.split('\n')) {
  const line = strip(raw)
  let m
  if ((m = /^PNG-INFO (\S+) bytes=(\d+) sha256=([0-9a-f]{64})\s*$/.exec(line))) {
    info.set(m[1], { bytes: Number(m[2]), sha256: m[3] })
    continue
  }
  if ((m = /^=====BEGIN (PNG|TEXT) (.+?)=====\s*$/.exec(line))) {
    if (current) problems.push(`${current.name}: no END line before the next BEGIN`)
    current = { kind: m[1], name: m[2], lines: [] }
    continue
  }
  if ((m = /^=====END (PNG|TEXT) (.+?)=====\s*$/.exec(line))) {
    if (current && current.kind === m[1] && current.name === m[2]) finish(current)
    else problems.push(`END ${m[1]} ${m[2]} without its BEGIN`)
    current = null
    continue
  }
  if (current) current.lines.push(line)
}
if (current) problems.push(`${current.name}: the log ends inside the block (truncated?)`)

console.log(`${pngs} PNG and ${texts} text file(s) written to ${outDir}`)
for (const p of problems) console.error(`problem: ${p}`)
process.exit(problems.length > 0 || pngs === 0 ? 1 : 0)
