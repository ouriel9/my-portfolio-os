// Runs a Monkey C class or module with state (source/Link.mc, source/Session.mc; MainView, Ui,
// Menus and Gallery for tools/watch-render.mjs) as JavaScript,
// for the Node tests next to this file. tools/mc-module.mjs runs the plain modules; this one
// takes the rest of the language the two classes use: fields, `self`, `method(:x)`, `instanceof`,
// dictionaries, `has`, integer division by a constant (with `div`: every division, typed at run
// time) and the library calls listed in installLib.
// It is a test harness, not a compiler: a construct it does not know fails loudly in the test.

import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { GARMIN } from './mc-module.mjs'

/** The source without `//` comments (string literals kept whole). */
function stripComments(src) {
  let out = ''
  let inStr = false
  for (let i = 0; i < src.length; i++) {
    const c = src[i]
    if (inStr) {
      out += c
      if (c === '\\') out += src[++i]
      else if (c === '"') inStr = false
    } else if (c === '"') {
      inStr = true
      out += c
    } else if (c === '/' && src[i + 1] === '/') {
      while (i < src.length && src[i] !== '\n') i++
      out += '\n'
    } else out += c
  }
  return out
}

/** Drops every ` as <type>` (generics and `or` unions included). */
function stripTypes(src) {
  const re = /\s+as\s+(?=[A-Z])/g
  let out = ''
  let last = 0
  let m
  while ((m = re.exec(src))) {
    out += src.slice(last, m.index)
    let j = m.index + m[0].length
    const readType = () => {
      const t = /^[\w.]+/.exec(src.slice(j))
      if (!t) throw new Error(`mc-class: no type after "as" near ${src.slice(m.index, m.index + 40)}`)
      j += t[0].length
      if (src[j] === '<') {
        for (let depth = 0; j < src.length; j++) {
          if (src[j] === '<') depth++
          if (src[j] === '>' && --depth === 0) { j++; break }
        }
      }
    }
    readType()
    for (let o; (o = /^\s+or\s+/.exec(src.slice(j)));) {
      j += o[0].length
      readType()
    }
    last = j
    re.lastIndex = j
  }
  return out + src.slice(last)
}

function matchBrace(src, open) {
  for (let i = open, depth = 0; i < src.length; i++) {
    if (src[i] === '"') {
      for (i++; src[i] !== '"'; i++) if (src[i] === '\\') i++
      continue
    }
    if (src[i] === '{') depth++
    if (src[i] === '}' && --depth === 0) return i
  }
  throw new Error('mc-class: unbalanced braces')
}

const TOKEN = /\s+|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|0x[0-9a-fA-F]+|\d+(?:\.\d+)?(?:[eE][-+]?\d+)?[lLdf]?|[A-Za-z_$][\w$]*|=>|[=!]==?|[<>]=|&&|\|\||<<|>>|\+\+|--|[-+*/%&|^]=|[\s\S]/g
const OPERAND_WORDS = new Set(['this', 'null', 'true', 'false'])
const isWord = (t) => /^[A-Za-z_$]/.test(t) && (OPERAND_WORDS.has(t) || !KEYWORDS.has(t))
const isAtom = (t) => t != null && (isWord(t) || /^["'\d]/.test(t) || t.startsWith('\u0000'))

/**
 * Monkey C's `/`: an integer divided by an integer is truncated. Every division becomes
 * __div(a, b), which truncates when both values are integral, or stays `/` when an operand is
 * a float by its text (a float literal, toFloat(), Math). The operands are found by precedence:
 * the multiplicative chain on the left (a * b / c is (a * b) / c), one unary term on the right.
 */
export function divisions(code) {
  const t = code.match(TOKEN) ?? []
  const prev = (j) => { for (j--; j >= 0 && /^\s+$/.test(t[j]); j--); return j }
  const next = (j) => { for (j++; j < t.length && /^\s+$/.test(t[j]); j++); return j }
  const match = (j, dir) => {
    for (let depth = 0; j >= 0 && j < t.length; j += dir) {
      if (t[j] === '(' || t[j] === '[') depth += dir
      if (t[j] === ')' || t[j] === ']') depth -= dir
      if (depth === 0) return j
    }
    throw new Error('mc-class: unbalanced brackets around a division')
  }
  const fail = (i) => { throw new Error(`mc-class: cannot read the operands of "/" in: ${t.slice(Math.max(0, i - 12), i + 12).join('')}`) }
  const unary = (j) => (t[j] === '-' || t[j] === '!' || t[j] === '~' || t[j] === '+') && !(isAtom(t[prev(j)]) || t[prev(j)] === ')' || t[prev(j)] === ']')
  const termStart = (j, i) => {
    let start
    for (;;) {
      if (t[j] === ')' || t[j] === ']') {
        j = match(j, -1)
        const p = prev(j)
        if (p >= 0 && (isAtom(t[p]) || t[p] === ')' || t[p] === ']')) { j = p; continue } // a call or an index
        start = j
        break
      }
      if (!isAtom(t[j])) fail(i)
      start = j
      const p = prev(j)
      if (p >= 0 && t[p] === '.') { j = prev(p); continue }
      break
    }
    for (let p = prev(start); p >= 0 && unary(p); p = prev(p)) start = p
    if (t[prev(start)] === 'new') start = prev(start)
    return start
  }
  for (let i = 0; i < t.length; i++) {
    if (t[i] === '/=') throw new Error('mc-class: "/=" is not known to the harness')
    if (t[i] !== '/') continue
    let a = termStart(prev(i), i)
    for (let q = prev(a); q >= 0 && (t[q] === '*' || t[q] === '%'); q = prev(a)) a = termStart(prev(q), i)
    let b = next(i)
    while (t[b] === '-' || t[b] === '!' || t[b] === '~' || t[b] === '+') b = next(b)
    if (t[b] === 'new') b = next(b)
    if (t[b] === '(' || t[b] === '[') b = match(b, 1)
    else if (!isAtom(t[b])) fail(i)
    for (let n = next(b); n < t.length; n = next(b)) {
      if (t[n] === '.' && isAtom(t[next(n)])) b = next(n)
      else if (t[n] === '(' || t[n] === '[') b = match(n, 1)
      else break
    }
    const left = t.slice(a, i).join('').trim()
    const right = t.slice(i + 1, b + 1).join('').trim()
    const float = /\d\.\d|\.toFloat\(\)|\bMath\.\w+\(/.test(left + right)
    t.splice(a, b + 1 - a, `\u0000${float ? `(${left}) / (${right})` : `__div(${left}, ${right})`}`)
    i = a
  }
  return t.join('').replace(/\u0000/g, '')
}

/** The library and language bits of a method body, in JavaScript. With `div`, every `/` is Monkey C's (divisions). */
function fixLib(code, div = false) {
  const js = code
    .replace(/\.size\(\)/g, '.length')
    .replace(/\.length\(\)/g, '.length')
    .replace(/(?<!\b[A-Z]\w*)\.add\(/g, '.push(') // a module's own add (Sync.add) stays a call
    .replace(/\.slice\(([^,()]+),\s*null\)/g, '.slice($1)')
    .replace(/(=|return)\s*\{\s*\}/g, '$1 ({})')
    // Sized arrays: new [n]b (a ByteArray of zeros), new [n] (nulls).
    .replace(/\bnew\s+\[([^\]]+)\]b\b/g, 'new Array($1).fill(0)')
    .replace(/\bnew\s+\[([^\]]+)\]/g, 'new Array($1).fill(null)')
    // Dictionary literals (one level): { "a" => 1, :b => 2 }
    .replace(/\{([^{}]*=>[^{}]*)\}/g, (_, d) => `({${d.replace(/:(\w+)\s*=>/g, '"$1" =>').replace(/=>/g, ':')}})`)
    .replace(/([\w.\]\[]+)\s+instanceof\s+(?:Lang\.)?(\w+)/g, '__is($1, "$2")')
    .replace(/([\w.]+)\s+has\s+:(\w+)/g, '__has($1, "$2")')
  if (div) return divisions(js)
  // Integer division by a constant: (a + b) / 1000, x / 2. Float division (x.toFloat() / y) stays.
  return js
    .replace(/(?<![\w.)\]])(\((?:[^()]|\([^()]*\))*\))\s*\/\s*(\d+)\b/g, '__idiv($1, $2)')
    .replace(/(?<![\w.)\]])\b([A-Za-z_]\w*)\s*\/\s*(\d+)\b/g, '__idiv($1, $2)')
}

function prepare(file) {
  let src = stripComments(readFileSync(join(GARMIN, file), 'utf8'))
  src = src.replace(/^\s*import\s+[\w.]+\s*;\s*$/gm, '').replace(/^\s*\(:\w+\)\s*$/gm, '')
  return stripTypes(src)
}

/** The top-level consts, vars and functions of a class or module body. */
function members(body, where) {
  const out = { consts: [], fields: [], methods: [] }
  const mods = '(?:(?:private|public|hidden|protected|static)\\s+)*'
  for (let i = 0; i < body.length;) {
    const rest = body.slice(i)
    let m
    if ((m = /^\s+/.exec(rest))) i += m[0].length
    else if ((m = new RegExp(`^${mods}const\\s+(\\w+)\\s*=\\s*([^;]*);`).exec(rest))) {
      out.consts.push([m[1], m[2]])
      i += m[0].length
    } else if ((m = new RegExp(`^${mods}var\\s+(\\w+)\\s*(?:=\\s*([^;]*))?;`).exec(rest))) {
      out.fields.push([m[1], m[2] ?? 'null'])
      i += m[0].length
    } else if ((m = new RegExp(`^${mods}function\\s+(\\w+)\\s*\\(([^)]*)\\)\\s*\\{`).exec(rest))) {
      const open = i + m[0].length - 1
      const close = matchBrace(body, open)
      out.methods.push([m[1], m[2].replace(/\s+/g, ' ').trim(), body.slice(open + 1, close)])
      i = close + 1
    } else throw new Error(`mc-class: cannot read ${where} near: ${rest.slice(0, 80)}`)
  }
  return out
}

const KEYWORDS = new Set(['this', 'null', 'true', 'false', 'new', 'return', 'if', 'else', 'for', 'while', 'var', 'function', 'try', 'catch', 'break', 'continue', 'typeof'])

/**
 * `class <name>` of `file` as the source of a JavaScript class expression. With `extendsJs`,
 * the parent's calls (`Link.initialize()`) become super calls, and `initialize` runs once, from
 * the class that was instantiated. `div`: Monkey C's division everywhere (divisions).
 */
export function translateClass(file, name, { extendsJs = null, div = false } = {}) {
  const src = prepare(file)
  const head = new RegExp(`\\bclass\\s+${name}\\b[^{]*\\{`).exec(src)
  if (!head) throw new Error(`mc-class: class ${name} not found in ${file}`)
  const start = head.index + head[0].length
  const { consts, fields, methods } = members(src.slice(start, matchBrace(src, start - 1)), `${file} ${name}`)
  const names = new Set([...consts, ...fields, ...methods].map(([n]) => n))
  // Bare member names become this.x, except where a local or parameter hides them.
  const rewrite = (code, locals) => {
    code = code.replace(/\bself\b/g, 'this').replace(/\bmethod\(\s*:(\w+)\s*\)/g, 'this.$1.bind(this)')
    let out = ''
    const re = /"(?:\\.|[^"\\])*"|[A-Za-z_]\w*|[\s\S]/g
    for (let m; (m = re.exec(code));) {
      const t = m[0]
      const member = names.has(t) && !locals.has(t) && !KEYWORDS.has(t) && !/\.\s*$/.test(out) && !/^\s*=>/.test(code.slice(re.lastIndex))
      out += member ? `this.${t}` : t
    }
    return out
  }
  const localsOf = (params, code) => new Set([
    ...params.split(',').map((p) => p.trim()).filter(Boolean),
    ...[...code.matchAll(/\bvar\s+(\w+)/g)].map((m) => m[1]),
    ...[...code.matchAll(/catch\s*\(\s*(\w+)/g)].map((m) => m[1]),
  ])
  const parent = (code) => (extendsJs ? code.replace(new RegExp(`\\b${extendsJs}\\.(\\w+)\\(`, 'g'), 'super.$1(') : code)
  let js = `class ${name}${extendsJs ? ` extends ${extendsJs}` : ''} {\n  constructor(...a) {\n`
  if (extendsJs) js += '    super(...a);\n'
  for (const [n, v] of [...consts, ...fields]) js += `    this.${n} = ${fixLib(rewrite(v, new Set()), div)};\n`
  js += `    if (this.initialize && new.target === ${name}) this.initialize(...a);\n  }\n`
  for (const [n, params, code] of methods) js += `  ${n}(${params}) {${fixLib(parent(rewrite(code, localsOf(params, code))), div)}}\n`
  return `${js}}\n`
}

/**
 * `module <name>` of `file` (or only the functions in `only`) as the source of a JavaScript
 * object expression. Its vars are properties that read and write the module's own
 * (Modal.mode = Modal.KEYS). `div`: Monkey C's division everywhere (divisions).
 */
export function translateModule(file, name, { only = null, div = false } = {}) {
  const src = prepare(file)
  const head = new RegExp(`\\bmodule\\s+${name}\\s*\\{`).exec(src)
  if (!head) throw new Error(`mc-class: module ${name} not found in ${file}`)
  const start = head.index + head[0].length
  let { consts, fields, methods } = members(src.slice(start, matchBrace(src, start - 1)), `${file} ${name}`)
  if (only) {
    methods = methods.filter(([n]) => only.includes(n))
    fields = fields.filter(([n]) => only.includes(n)) // module vars the listed methods use
  }
  let js = '(() => {\n'
  for (const [n, v] of consts) js += `  const ${n} = ${fixLib(v, div)};\n`
  for (const [n, v] of fields) js += `  let ${n} = ${fixLib(v, div)};\n`
  for (const [n, params, code] of methods) js += `  function ${n}(${params}) {${fixLib(code, div)}}\n`
  const props = [...consts, ...methods].map(([n]) => `    ${n},\n`)
  for (const [n] of fields) props.push(`    get ${n}() { return ${n} },\n    set ${n}(v) { ${n} = v },\n`)
  return `${js}  return {\n${props.join('')}  };\n})()`
}

/**
 * The helpers translated code calls, and Monkey C's library methods on the JavaScript
 * prototypes (test processes only). JavaScript has one number type: an integral value is a
 * Number, any other a Float.
 */
export function installLib() {
  const g = globalThis
  if (g.__is) return
  g.__is = (v, type) => {
    switch (type) {
      case 'Number': return Number.isInteger(v)
      case 'Float': return typeof v === 'number' && !Number.isInteger(v)
      case 'Long': case 'Double': return false
      case 'String': return typeof v === 'string'
      case 'Boolean': return typeof v === 'boolean'
      case 'Array': return Array.isArray(v)
      case 'Dictionary': return v != null && typeof v === 'object' && !Array.isArray(v)
      default: throw new Error(`mc-class: instanceof ${type} is not known to the harness`)
    }
  }
  g.__has = (o, sym) => o != null && sym in o
  g.__idiv = (a, b) => Math.trunc(a / b)
  const def = (proto, name, value) => Object.defineProperty(proto, name, { value, writable: true, configurable: true })
  def(Object.prototype, 'put', function put(k, v) { this[k] = v })
  def(Object.prototype, 'hasKey', function hasKey(k) { return Object.prototype.hasOwnProperty.call(this, k) })
  def(Object.prototype, 'keys', function keys() { return Object.keys(this) })
  def(String.prototype, 'equals', function equals(o) { return typeof o === 'string' && o === String(this) })
  def(String.prototype, 'find', function find(s) { const i = this.indexOf(s); return i < 0 ? null : i })
  // A Char compares equal to its one-letter string ('.' == chars[i]) and toNumber() is its code.
  class Char {
    constructor(c) { this.c = c }
    toString() { return this.c }
    valueOf() { return this.c }
    toNumber() { return this.c.charCodeAt(0) }
  }
  def(String.prototype, 'toCharArray', function toCharArray() { return [...this].map((c) => new Char(c)) })
  def(String.prototype, 'toNumber', function toNumber() { const n = Number.parseInt(this, 10); return Number.isNaN(n) ? null : n })
  def(Number.prototype, 'toNumber', function toNumber() { return Math.trunc(this) })
  def(Number.prototype, 'toFloat', function toFloat() { return Number(this) })
  def(Number.prototype, 'toLong', function toLong() { return Math.trunc(this) })
  def(Number.prototype, 'abs', function abs() { return Math.abs(this) })
  def(Number.prototype, 'format', function format(f) {
    const m = /%0?(\d*)d/.exec(f)
    return m ? String(Math.trunc(this)).padStart(Number(m[1] || 0), '0') : String(this)
  })
}
