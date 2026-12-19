# Known bugs

Confirmed defects that are not fixed yet. Each entry records how to reproduce
the bug, what goes wrong, where in the code the cause is, and what a fix needs
to cover, so it can be picked up later without investigating it again.

When a bug is fixed, delete its entry in the same change and add a regression
test (`test/sql/tcNNN.sql`) for it.

## Entry template

```
## KB-NNN: <one-line summary>

- Found: <date>, on <PG version> / DB2 <version>, master <commit>
- Status: confirmed | suspected
- Severity: wrong results | error | crash
- Affects: <which queries / code paths>

### Reproduce
### Observed vs. expected
### Cause
### Fix outline
### Test to add
```

---

No open entries.
