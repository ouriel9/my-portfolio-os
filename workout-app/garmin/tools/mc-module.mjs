// Runs a plain Monkey C module (source/ButtonMap.mc, source/MenuModel.mc, source/Clock.mc ...)
// as JavaScript, for the Node tests next to this file. There is no Monkey C test runner; these
// modules are plain on purpose (constants, if / return, ==, &&, ||, !, ?:, arrays with add and
// size, dictionaries read and written with [ ]), and only their types, imports and the module
// wrapper are stripped. Array.size() becomes .length, Array.add() becomes .push().

import { readFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

export const GARMIN = resolve(dirname(fileURLToPath(import.meta.url)), '..')
export const read = (p) => readFileSync(join(GARMIN, p), 'utf8')

/** Proto's phase constants (PH_*) from Protocol.mc. */
export function phases() {
  const P = {}
  for (const m of read('source/Protocol.mc').matchAll(/\bconst\s+(PH_\w+)\s*=\s*(\d+)\s*;/g)) P[m[1]] = Number(m[2])
  return P
}

/**
 * `module <name>` of `file` as a JavaScript object. `scope` names the other modules it
 * may use (for example { Proto, ButtonMap }).
 */
export function loadModule(file, name, scope = {}) {
  const keys = Object.keys(scope)
  // eslint-disable-next-line no-new-func
  return new Function(...keys, moduleJs(file, name, keys))(...keys.map((k) => scope[k]))
}

/**
 * The body of the function loadModule runs: the module with the modules named in `keys` as
 * its parameters, returning its consts and functions. `fix` rewrites the translated body
 * last (tools/watch-render.mjs: Monkey C's integer division).
 */
export function moduleJs(file, name, keys = [], { fix = (js) => js } = {}) {
  let src = read(file)
    .replace(/\/\/.*$/gm, '')
    .replace(/^\s*import\s+[\w.]+\s*;\s*$/gm, '')
  // Return types (`) as Number {`), casts (`[] as Array<Number>`, `d[k] as Dictionary or Null`),
  // then parameter types.
  src = src.replace(/\)\s*as\s+[\w.<>]+(?:\s+or\s+[\w.<>]+)*\s*\{/g, ') {')
  src = src.replace(/\]\s*as\s+[\w.<>]+(?:\s+or\s+[\w.<>]+)*/g, ']')
  src = src.replace(/\b(\w+)\s+as\s+[\w.<>]+(?:\s+or\s+[\w.<>]+)*/g, '$1')
  const open = src.match(new RegExp(`\\bmodule\\s+${name}\\s*\\{`))
  if (!open) throw new Error(`module ${name} not found in ${file}`)
  const body = src.slice(open.index + open[0].length, src.lastIndexOf('}'))
  if (/\b(and|or|has|instanceof|new)\b/.test(body)) throw new Error(`${file} must stay plain: no and / or / has / instanceof / new`)
  if (/\.\s*(?!add\b|size\b)\w+\s*\(/.test(body.replace(/\b[A-Z]\w*\s*\.\s*\w+\s*\(/g, ''))) {
    throw new Error(`${file} must stay plain: no method calls but Array.add, Array.size and other modules' functions`)
  }
  if (/\.\s*size\s*\(\s*[^\s)]/.test(body)) throw new Error(`${file}: size() takes no arguments`)
  const names = [...body.matchAll(/\b(?:const|function)\s+(\w+)/g)].map((m) => m[1])
  // Another module's own function named add or size (Sync.add) stays a call.
  const notModule = keys.length ? `(?<!\\b(?:${keys.join('|')})\\s*)` : ''
  const js = body
    .replace(new RegExp(`${notModule}\\.add\\(`, 'g'), '.push(')
    .replace(new RegExp(`${notModule}\\.size\\(\\s*\\)`, 'g'), '.length')
  return `"use strict";\n${fix(js)}\nreturn { ${names.join(', ')} };`
}
