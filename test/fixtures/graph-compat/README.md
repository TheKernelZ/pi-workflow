# Graph routing compatibility baselines

`main.tar.gz` and `enhanced.tar.gz` contain **unmodified** `src/` and `package.json` from these Git objects, respectively:

- main commit `6869b839821e0c2ba8254ab45966fca98013df5f`
- approved enhanced **tree** `29bc017c28e78538474d029cb6dfb09c91356573`

The test checks the archive digests, extracts into separate temporary directories, and attaches the current locked `node_modules`. Then separate Node processes exercise both historical implementations against a real newly created graph run. The ordinary test suite does not need those Git objects, a task artifact directory, or a second install. It uses local `tar` for extraction.

To recreate either baseline locally if the pinned object exists, run (with its corresponding label and object ID):

```sh
git archive --format=tar --mtime=2026-12-18T00:00:00Z "$object" -- src package.json | gzip -n -9 > "test/fixtures/graph-compat/$label.tar.gz"
```

The archives are not runtime dependencies; do not regenerate from current source.
