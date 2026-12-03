---
"effect-tar": patch
---

Honor Effect's built-in `FileSystem` and `Path` services across all `effect-tar/node` helpers (`extractTarToDir`, `tarDir`, `readTarFile`, `readTarGzFile`, `writeTarFile`, `writeTarGzFile`) when provided in context, with zero-requirement fallback to Node `fs`/`path`.
