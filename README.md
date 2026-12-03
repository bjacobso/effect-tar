# effect-tar

Effect-native USTAR, PAX (POSIX.1-2001), and GNU `.tar` / `.tar.gz` archive reader, writer, and streaming engine built for **Effect v4**.

- **Zero runtime dependencies** (only peer dependency `effect ^4.2.0`).
- **100% browser-safe core**: zero Node.js built-ins and zero `Buffer` usage outside `effect-tar/node`.
- **Full format support**: USTAR (POSIX.1-1988), PAX per-file (`x`) & global (`g`) extended headers, GNU longname (`L`) & longlink (`K`) headers, octal & GNU base-256 numeric fields, unsigned & legacy signed checksum verification.
- **True streaming**: pull-driven `createTarStream` / `createTarGzStream` and incremental `parseTarStream` / `parseTarGzStream` over arbitrary chunk boundaries, plus Web `ReadableStream` and Node `Readable` adapters.
- **Security by default**: Tar Slip path traversal protection (`TarPathError`), symlink controls, configurable resource budgets via `TarLimitsService`, and streaming gzip-bomb abort (`TarLimitError`).

## Installation

```bash
pnpm add effect-tar effect
```

## Quickstart

```ts
import { Effect } from "effect";
import { createTarGz, readTarGz } from "effect-tar";

const program = Effect.gen(function* () {
  const archive = yield* createTarGz([
    { path: "hello.txt", data: "Hello, effect-tar!" },
    { path: "docs/🚀-unicode-path.txt", data: new TextEncoder().encode("PAX automatic!") },
  ]);

  const entries = yield* readTarGz(archive);
  return entries.map((e) => ({ path: e.path, size: e.size }));
});

const result = await Effect.runPromise(program);
```

## Streaming

```ts
import { Effect, Stream } from "effect";
import { createTarGzStream, parseTarGzStream } from "effect-tar";

const program = createTarGzStream([
  { path: "a.txt", data: "alpha" },
  { path: "b.txt", data: "beta" },
]).pipe(
  parseTarGzStream(),
  Stream.runCollect,
);
```

## Resource Limits & Tar Slip Protection

```ts
import { Effect } from "effect";
import { Limits, readTarGz } from "effect-tar";

const safeRead = (bytes: Uint8Array) =>
  readTarGz(bytes).pipe(
    Limits.withLimits({
      maxEntries: 500,
      maxTotalDecompressedBytes: 10 * 1024 * 1024,
      maxInflationRatio: 50,
      allowSymlinks: false,
    }),
  );
```

## Node.js Helpers

```ts
import { Effect } from "effect";
import { extractTarToDir, tarDir } from "effect-tar/node";

const program = Effect.gen(function* () {
  const tarBytes = yield* tarDir("./src", { gzip: true });
  yield* extractTarToDir(tarBytes, "./out", { gzip: true });
});
```

## License

MIT
