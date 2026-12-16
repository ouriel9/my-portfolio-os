import 'fake-indexeddb/auto'

// Unit tests read the English strings. A fresh install opens in Hebrew (D74); the tests of that
// rule (src/i18n/locales.test.ts) clear this first.
try {
  localStorage.setItem('forma.locale', 'en')
} catch {
  /* a node-environment test has no storage */
}
