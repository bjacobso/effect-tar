import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { Effect, Stream } from "effect";
import { describe, expect, it } from "vitest";
import {
  collectBytes,
  createTar,
  createTarGzStream,
  createTarStream,
  fromReadableStream,
  parseTarGzStream,
  parseTarStream,
  TarLimitError,
  TarPathError,
  toReadableStream,
  type TarEntryInput,
} from "../src/index.js";
import {
  extractTarToDir,
  fromNodeReadable,
  readTarFile,
  readTarGzFile,
  tarDir,
  toNodeReadable,
  writeTarFile,
  writeTarGzFile,
} from "../src/node.js";

const textDecoder = new TextDecoder();

const rechunk = (bytes: Uint8Array, chunkSize: number): Stream.Stream<Uint8Array> =>
  Stream.unfold(0, (offset) =>
    Effect.sync((): readonly [Uint8Array, number] | undefined => {
      if (offset >= bytes.byteLength) {
        return undefined;
      }
      const next = Math.min(offset + chunkSize, bytes.byteLength);
      return [bytes.subarray(offset, next), next] as const;
    }),
  );

describe("effect-tar streaming & node helpers", () => {
  it("streams createTarStream -> parseTarStream across arbitrary 17-byte chunk boundaries", async () => {
    const rawBytes = await Effect.runPromise(
      collectBytes(
        createTarStream(
          [
            { path: "a.txt", data: "alpha content" },
            {
              path: `${"deep/".repeat(25)}🚀-pax-stream.txt`,
              data: "PAX streaming payload across 17-byte chunks!",
            },
            { path: "empty/", type: "directory" },
          ],
          { chunkSize: 17 },
        ),
      ),
    );

    const entries = await Effect.runPromise(
      rechunk(rawBytes, 17).pipe(parseTarStream(), Stream.runCollect),
    );

    expect(entries).toHaveLength(3);
    expect(entries[0]!.path).toBe("a.txt");
    expect(textDecoder.decode(entries[0]!.data)).toBe("alpha content");
    expect(entries[1]!.path).toContain("🚀-pax-stream.txt");
    expect(textDecoder.decode(entries[1]!.data)).toBe(
      "PAX streaming payload across 17-byte chunks!",
    );
    expect(entries[2]!.type).toBe("directory");
  });

  it("streams createTarGzStream -> parseTarGzStream across arbitrary 17-byte chunk boundaries", async () => {
    const gzBytes = await Effect.runPromise(
      collectBytes(
        createTarGzStream(
          [
            { path: "one.txt", data: "first gzipped entry ".repeat(30) },
            { path: "two.txt", data: "second gzipped entry ".repeat(30) },
          ],
          { chunkSize: 17 },
        ),
      ),
    );

    const entries = await Effect.runPromise(
      rechunk(gzBytes, 17).pipe(parseTarGzStream(), Stream.runCollect),
    );

    expect(entries).toHaveLength(2);
    expect(entries[0]!.path).toBe("one.txt");
    expect(textDecoder.decode(entries[0]!.data)).toBe("first gzipped entry ".repeat(30));
    expect(entries[1]!.path).toBe("two.txt");
    expect(textDecoder.decode(entries[1]!.data)).toBe("second gzipped entry ".repeat(30));
  });

  it("supports pull-driven backpressure and early interruption", async () => {
    let produced = 0;
    function* lazyEntries(): Generator<TarEntryInput> {
      for (let i = 0; i < 1000; i++) {
        produced += 1;
        yield {
          path: `file-${i}.txt`,
          data: new Uint8Array(2048).fill(i & 0xff),
        };
      }
    }

    const firstTwo = await Effect.runPromise(
      createTarStream(lazyEntries(), { chunkSize: 512 }).pipe(
        parseTarStream(),
        Stream.take(2),
        Stream.runCollect,
      ),
    );

    expect(firstTwo).toHaveLength(2);
    expect(firstTwo[0]!.path).toBe("file-0.txt");
    expect(firstTwo[1]!.path).toBe("file-1.txt");
    // Lazy generator should NOT have materialized anywhere near 1000 entries
    expect(produced).toBeLessThan(20);
  });

  it("round-trips through Web ReadableStream and Node Readable adapters", async () => {
    const sourceStream = createTarStream(
      [
        { path: "web.txt", data: "via web stream" },
        { path: "node.txt", data: "via node stream" },
      ],
      { chunkSize: 64 },
    );

    // Web ReadableStream round-trip
    const webReadable = toReadableStream(sourceStream);
    const webEntries = await Effect.runPromise(
      fromReadableStream(webReadable).pipe(parseTarStream(), Stream.runCollect),
    );
    expect(webEntries.map((e) => e.path)).toEqual(["web.txt", "node.txt"]);

    // Node Readable round-trip
    const nodeReadable = toNodeReadable(
      createTarStream(
        [
          { path: "n1.txt", data: "node-one" },
          { path: "n2.txt", data: "node-two" },
        ],
        { chunkSize: 64 },
      ),
    );
    const nodeEntries = await Effect.runPromise(
      fromNodeReadable(nodeReadable).pipe(parseTarStream(), Stream.runCollect),
    );
    expect(nodeEntries.map((e) => e.path)).toEqual(["n1.txt", "n2.txt"]);

    // collectBytes maxBytes enforcement
    const limitResult = await Effect.runPromise(
      Effect.result(collectBytes(createTarStream([{ path: "x.txt", data: "hello" }]), 100)),
    );
    expect(limitResult._tag).toBe("Failure");
    if (limitResult._tag === "Failure") {
      expect(limitResult.failure).toBeInstanceOf(TarLimitError);
    }
  });

  it("round-trips tarDir, extractTarToDir, readTarFile, writeTarFile, readTarGzFile, writeTarGzFile", async () => {
    const tmpRoot = await fs.mkdtemp(path.join(os.tmpdir(), "effect-tar-test-"));
    try {
      const srcDir = path.join(tmpRoot, "src");
      const outDir = path.join(tmpRoot, "out");
      await fs.mkdir(path.join(srcDir, "nested"), { recursive: true });
      await fs.writeFile(path.join(srcDir, "root.txt"), "root file");
      await fs.writeFile(path.join(srcDir, "nested", "inner.txt"), "inner file");
      await fs.symlink("root.txt", path.join(srcDir, "link.txt"));

      const gzBytes = await Effect.runPromise(tarDir(srcDir, { gzip: true }));
      await Effect.runPromise(extractTarToDir(gzBytes, outDir, { gzip: true }));

      expect(await fs.readFile(path.join(outDir, "root.txt"), "utf8")).toBe("root file");
      expect(await fs.readFile(path.join(outDir, "nested", "inner.txt"), "utf8")).toBe(
        "inner file",
      );
      expect(await fs.readlink(path.join(outDir, "link.txt"))).toBe("root.txt");

      // File helpers
      const tarFile = path.join(tmpRoot, "archive.tar");
      const tarGzFile = path.join(tmpRoot, "archive.tar.gz");

      await Effect.runPromise(writeTarFile(tarFile, [{ path: "f.txt", data: "plain" }]));
      const plainRead = await Effect.runPromise(readTarFile(tarFile));
      expect(textDecoder.decode(plainRead[0]!.data)).toBe("plain");

      await Effect.runPromise(writeTarGzFile(tarGzFile, [{ path: "g.txt", data: "gzipped" }]));
      const gzRead = await Effect.runPromise(readTarGzFile(tarGzFile));
      expect(textDecoder.decode(gzRead[0]!.data)).toBe("gzipped");
    } finally {
      await fs.rm(tmpRoot, { recursive: true, force: true });
    }
  });

  it("enforces Tar Slip and symlink escape confinement in extractTarToDir", async () => {
    const tmpRoot = await fs.mkdtemp(path.join(os.tmpdir(), "effect-tar-slip-"));
    try {
      const destDir = path.join(tmpRoot, "dest");

      // 1. Escaping relative symlink
      const escapeSymlinkTar = await Effect.runPromise(
        createTar([{ path: "bad-link", type: "symlink", linkname: "../../etc/passwd" }]),
      );
      const res1 = await Effect.runPromise(
        Effect.result(extractTarToDir(escapeSymlinkTar, destDir)),
      );
      expect(res1._tag).toBe("Failure");
      if (res1._tag === "Failure") {
        expect(res1.failure).toBeInstanceOf(TarPathError);
        expect((res1.failure as TarPathError).reason).toBe("symlink-escape");
      }

      // 2. Absolute symlink target
      const absSymlinkTar = await Effect.runPromise(
        createTar([{ path: "abs-link", type: "symlink", linkname: "/etc/passwd" }]),
      );
      const res2 = await Effect.runPromise(Effect.result(extractTarToDir(absSymlinkTar, destDir)));
      expect(res2._tag).toBe("Failure");
      if (res2._tag === "Failure") {
        expect(res2.failure).toBeInstanceOf(TarPathError);
      }

      // 3. Parent traversal file entry
      const traversalTar = await Effect.runPromise(
        createTar([{ path: "../pwned.txt", data: "escape" }]),
      );
      const res3 = await Effect.runPromise(Effect.result(extractTarToDir(traversalTar, destDir)));
      expect(res3._tag).toBe("Failure");
      if (res3._tag === "Failure") {
        expect(res3.failure).toBeInstanceOf(TarPathError);
      }
    } finally {
      await fs.rm(tmpRoot, { recursive: true, force: true });
    }
  });
});
