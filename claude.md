# pgtemp

- `.githooks/pre-commit` makes no network call. A check that needs the network goes in `probe.ts`, and `./status.ts`
  reads its stored result.
- The hook finishes in under 10 s on the Mac but not on pc. The floor is `mod.test.ts`: deno runs the tests of one file
  one at a time, and each test boots PGlite, which runs about 3x slower on pc's Ryzen 3700X. Time it with
  `time .githooks/pre-commit`.
