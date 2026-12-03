import { ByteSize, Effect, FileSystem, Layer, Option, Path } from "effect";
import { describe, expect, it } from "vitest";
import { createTar, readTar } from "../src/index.js";
import { extractTarToDir, tarDir } from "../src/node.js";

const makeInMemoryFs = () => {
  const dirs = new Set<string>(["/"]);
  const files = new Map<string, Uint8Array>();

  const makeInfo = (targetPath: string) => {
    const isDir = dirs.has(targetPath);
    const isFile = files.has(targetPath);
    if (!isDir && !isFile) throw new Error(`ENOENT: ${targetPath}`);
    return {
      type: (isDir ? "Directory" : "File") as FileSystem.File.Type,
      mtime: Option.some(new Date("2026-01-01T00:00:00Z")),
      atime: Option.none(),
      birthtime: Option.none(),
      dev: 0n,
      ino: Option.none(),
      mode: isDir ? 0o755 : 0o644,
      nlink: Option.none(),
      uid: Option.none(),
      gid: Option.none(),
      rdev: Option.none(),
      size: ByteSize.bytes(isFile ? files.get(targetPath)!.byteLength : 0),
      blksize: Option.none(),
      blocks: Option.none(),
    };
  };

  const layer = FileSystem.layerNoop({
    makeDirectory: (dirPath) =>
      Effect.sync(() => {
        const parts = dirPath.split("/").filter(Boolean);
        let cur = "";
        for (const p of parts) {
          cur += `/${p}`;
          dirs.add(cur);
        }
      }),
    realPath: (targetPath) => Effect.succeed(targetPath),
    writeFile: (filePath, data) =>
      Effect.sync(() => {
        files.set(filePath, new Uint8Array(data));
      }),
    readFile: (filePath) =>
      Effect.sync(() => {
        const data = files.get(filePath);
        if (!data) throw new Error(`ENOENT: ${filePath}`);
        return data;
      }),
    readDirectory: (dirPath) =>
      Effect.sync(() => {
        const prefix = dirPath === "/" ? "/" : `${dirPath}/`;
        const names = new Set<string>();
        for (const d of dirs) {
          if (d.startsWith(prefix)) {
            const rest = d.slice(prefix.length);
            if (rest && !rest.includes("/")) names.add(rest);
          }
        }
        for (const f of files.keys()) {
          if (f.startsWith(prefix)) {
            const rest = f.slice(prefix.length);
            if (rest && !rest.includes("/")) names.add(rest);
          }
        }
        return [...names];
      }),
    stat: (targetPath) => Effect.sync(() => makeInfo(targetPath)),
    lstat: (targetPath) => Effect.sync(() => makeInfo(targetPath)),
  });

  return { dirs, files, layer: Layer.merge(layer, Path.layer) };
};

describe("effect-tar/node Effect FileSystem & Path integration", () => {
  it("extractTarToDir and tarDir honor injected FileSystem and Path services without disk I/O", async () => {
    const mem = makeInMemoryFs();
    const archiveBytes = await Effect.runPromise(
      createTar([
        { path: "hello.txt", data: new TextEncoder().encode("hello effect tar") },
        { path: "nested/data.txt", data: new TextEncoder().encode("nested") },
      ]),
    );

    const extracted = await Effect.runPromise(
      extractTarToDir(archiveBytes, "/virtual/out").pipe(Effect.provide(mem.layer)),
    );
    expect(extracted.map((e) => e.path)).toEqual(["hello.txt", "nested/data.txt"]);
    expect(new TextDecoder().decode(mem.files.get("/virtual/out/hello.txt"))).toBe(
      "hello effect tar",
    );

    const repacked = await Effect.runPromise(
      tarDir("/virtual/out").pipe(Effect.provide(mem.layer)),
    );
    const entries = await Effect.runPromise(readTar(repacked));
    expect(entries.map((e) => e.path)).toEqual(["hello.txt", "nested/", "nested/data.txt"]);
  });
});
