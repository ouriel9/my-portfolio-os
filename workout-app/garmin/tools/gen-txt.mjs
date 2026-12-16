#!/usr/bin/env node
// The watch's string tables: resources/txt/txt-<lang>.json, one per language (en, he, fr), made
// from the strings XML, which stays the source of truth (resources/strings, resources-heb/strings,
// resources-fre/strings: strings.xml and tennis.xml).
//
// Why tables: Connect IQ picks a language-qualified string resource by the watch's system language
// only (SDK doc Core_Topics/Resources, "Strings"). The watch shows its own words in the phone app's
// language (the `lg` of a state), so it chooses at run time and loads one of these JSON data
// resources instead (Application.loadResource(Rez.JsonData.TxtFr), a Dictionary keyed by string
// id; source/Txt.mc, Words). The FIT labels (Fit*) and LangCode stay out of the tables.
// Non-ASCII is written as \u escapes, so the files read the same whatever charset the resource
// compiler reads them in (it decodes the escapes: the .prg holds the words in UTF-8).
//
// Usage: node workout-app/garmin/tools/gen-txt.mjs   (tools/check.mjs fails when a table is stale)

import { readFileSync, writeFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const GARMIN = resolve(dirname(fileURLToPath(import.meta.url)), '..')

/** [code, strings folder, jsonData id] per language; the first is the base. */
export const LANGS = [
  ['en', 'resources', 'TxtEn'],
  ['he', 'resources-heb', 'TxtHe'],
  ['fr', 'resources-fre', 'TxtFr'],
]
export const TXT_DIR = 'resources/txt'
const FILES = ['strings.xml', 'tennis.xml']
const LEFT_OUT = (id) => /^Fit/.test(id) || id === 'LangCode'

const decode = (s) => s
  .replace(/&#x([0-9a-fA-F]+);/g, (_, h) => String.fromCodePoint(Number.parseInt(h, 16)))
  .replace(/&#(\d+);/g, (_, d) => String.fromCodePoint(Number(d)))
  .replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, '&')

/** The strings of one folder (strings.xml, then tennis.xml), id -> text, in file order. */
export function readStrings(dir, root = GARMIN) {
  const out = new Map()
  for (const f of FILES) {
    const xml = readFileSync(join(root, dir, 'strings', f), 'utf8').replace(/<!--[\s\S]*?-->/g, '')
    for (const m of xml.matchAll(/<string\s+id="(\w+)"[^>]*>([\s\S]*?)<\/string>/g)) out.set(m[1], decode(m[2]))
  }
  return out
}

/**
 * Every language's table, { en: {id: text}, he: ..., fr: ... }, in the base's order. Throws when a
 * language lacks a base id or has one the base does not.
 */
export function tables(root = GARMIN) {
  const base = [...readStrings(LANGS[0][1], root).keys()].filter((id) => !LEFT_OUT(id))
  const out = {}
  const problems = []
  for (const [code, dir] of LANGS) {
    const s = readStrings(dir, root)
    const t = {}
    for (const id of base) {
      if (!s.has(id)) problems.push(`${dir}: ${id} is missing`)
      else t[id] = s.get(id)
    }
    for (const id of s.keys()) if (!LEFT_OUT(id) && !base.includes(id)) problems.push(`${dir}: ${id} is not in ${LANGS[0][1]}`)
    out[code] = t
  }
  if (problems.length) throw new Error(`gen-txt: ${problems.join('; ')}`)
  return out
}

/** A table as its file: one id per line, ASCII only (\u escapes). */
export function tableJson(t) {
  return `${JSON.stringify(t, null, 2).replace(/[\u007f-￿]/g, (c) => `\\u${c.charCodeAt(0).toString(16).padStart(4, '0')}`)}\n`
}

/** The resource file that declares the tables. */
export function txtXml() {
  const rows = LANGS.map(([code, , id]) => `    <jsonData id="${id}" filename="txt-${code}.json"/>`).join('\n')
  return `<!-- Made by tools/gen-txt.mjs from the strings XML: do not edit. One table of the watch's words
     per language, loaded at run time in the phone app's language (source/Txt.mc, Words). -->
<resources>
${rows}
</resources>
`
}

/** Every file gen-txt writes, path (under garmin/) -> content. */
export function outputs(root = GARMIN) {
  const t = tables(root)
  const out = { [`${TXT_DIR}/txt.xml`]: txtXml() }
  for (const [code] of LANGS) out[`${TXT_DIR}/txt-${code}.json`] = tableJson(t[code])
  return out
}

if (process.argv[1] && resolve(process.argv[1]).toLowerCase() === fileURLToPath(import.meta.url).toLowerCase()) {
  try {
    const out = outputs()
    for (const [p, text] of Object.entries(out)) writeFileSync(join(GARMIN, p), text)
    console.log(`gen-txt: ${Object.keys(out).join(', ')}`)
  } catch (e) {
    console.error(e.message)
    process.exit(1)
  }
}
