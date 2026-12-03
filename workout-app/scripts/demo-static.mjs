// Build the 3D dev harness (dev-demo.html) as a static site and serve it — no HMR,
// no Vite project lock, safe while other dev servers run.
// Usage: node scripts/demo-static.mjs <outDir> <port>
import { build } from 'vite'
import { createServer } from 'node:http'
import { readFile } from 'node:fs/promises'
import { extname, join, resolve } from 'node:path'

const [, , outDirArg, portArg = '5190'] = process.argv
const outDir = resolve(outDirArg ?? '.demo-static')
await build({
  configFile: resolve('vite.config.ts'),
  logLevel: 'warn',
  build: { outDir, emptyOutDir: true, rollupOptions: { input: { demo: resolve('dev-demo.html') } } },
})
const types = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml', '.png': 'image/png', '.woff2': 'font/woff2', '.json': 'application/json', '.webmanifest': 'application/manifest+json' }
createServer(async (req, res) => {
  const path = decodeURIComponent((req.url ?? '/').split('?')[0])
  const file = join(outDir, path === '/' ? 'dev-demo.html' : path)
  try {
    const body = await readFile(file)
    res.writeHead(200, { 'content-type': types[extname(file)] ?? 'application/octet-stream' })
    res.end(body)
  } catch {
    res.writeHead(404).end('not found')
  }
}).listen(Number(portArg), () => console.log(`demo harness: http://localhost:${portArg}/dev-demo.html`))
