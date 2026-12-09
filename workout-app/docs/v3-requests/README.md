# v3 change requests

One file per role: `docs/v3-requests/<role>.md` (for example `act.md`, `ana.md`). Append a request
when you need a change in a path you do not own (`docs/V3-CONTRACTS.md` §0). The integrator applies
them and notes the commit under each request.

Each request:

```md
## <short title>
- What: the change.
- Where: the file(s) and symbol(s).
- Why: the spec section or the bug it serves.
- Proposal: the exact code or signature.
- Status: open (the integrator writes "applied in <commit>" or "declined: <reason>").
```
