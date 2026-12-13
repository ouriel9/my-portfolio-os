# Spotter signing key

`spotter.p12` is the permanent signing key for every Spotter APK (debug and release), so a new
build installs over the previous one and keeps the app's data.

- Format PKCS12, alias `spotter`, store and key password `n6ysp99FOFgy7V6k2EAOzOpV`.
- Certificate SHA-256: `97:18:53:95:E7:67:C1:A2:54:99:92:80:81:1B:AF:28:30:89:4D:8E:4B:43:55:D1:09:36:B4:04:A8:BB:A8:9D`.
- Committed on purpose (owner's choice, `docs/DECISIONS.md` D18). The repository is public, so
  anyone could sign an APK that Android accepts as an update to Spotter. Install APKs only from the
  owner's own Telegram chat or this repository's Actions.
- Never replace this file: a new key means one more backup, uninstall, install and restore.
