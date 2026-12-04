---
"effect-tar": patch
---

Wrap `effect/encoding`'s `Tar` (`Tar.encode` / `Tar.decode`) underneath `effect-tar`'s DSL (preserving `.tar.gz`, Tar Slip/gzip-bomb limits, lazy backpressure, and PAX global headers), and honor Effect's built-in `FileSystem` and `Path` services across all `effect-tar/node` helpers.
