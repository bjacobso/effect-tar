import * as fs from "node:fs/promises";
import * as path from "node:path";
import { Effect } from "effect";
import { rolldown } from "rolldown";
import { describe, expect, it } from "vitest";
import { createTarGz, readTarGz } from "../src/index.js";

interface ExportEntry {
  readonly types?: string;
  readonly import?: string;
}

interface PackageJson {
  readonly exports: Record<string, string | ExportEntry>;
}

const NODE_BUILTIN_PATTERN =
  /["']node:(fs|path|os|crypto|stream|zlib|buffer|http|https|net|tls|child_process|worker_threads|url|util)["']/;

const readPackageJson = async (): Promise<PackageJson> => {
  const raw = await fs.readFile(path.resolve("package.json"), "utf8");
  return JSON.parse(raw) as PackageJson;
};

describe("release checks", () => {
  it("verifies every package.json export points to existing built dist/*.js and dist/*.d.ts files", async () => {
    const pkg = await readPackageJson();
    const entries = Object.entries(pkg.exports);
    expect(entries.length).toBeGreaterThan(0);

    for (const [subpath, target] of entries) {
      if (subpath === "./package.json") {
        continue;
      }
      expect(typeof target).toBe("object");
      const entry = target as ExportEntry;

      expect(entry.import).toBeDefined();
      expect(entry.types).toBeDefined();
      expect(entry.import).toMatch(/^\.\/dist\/.*\.js$/);
      expect(entry.types).toMatch(/^\.\/dist\/.*\.d\.ts$/);

      const jsPath = path.resolve(entry.import!);
      const dtsPath = path.resolve(entry.types!);

      const [jsStat, dtsStat] = await Promise.all([fs.stat(jsPath), fs.stat(dtsPath)]);
      expect(jsStat.isFile()).toBe(true);
      expect(jsStat.size).toBeGreaterThan(0);
      expect(dtsStat.isFile()).toBe(true);
      expect(dtsStat.size).toBeGreaterThan(0);
    }
  });

  it("bundles every browser-safe public entrypoint with rolldown (platform: browser) with zero Node built-ins or warnings", async () => {
    const pkg = await readPackageJson();
    const browserExports = Object.entries(pkg.exports).filter(
      ([subpath]) => subpath !== "./node" && subpath !== "./package.json",
    );
    expect(browserExports.length).toBeGreaterThan(0);

    const browserSubpaths = browserExports.map(([subpath]) => subpath);
    for (const required of [
      ".",
      "./Diagnostic",
      "./Limits",
      "./Header",
      "./Gzip",
      "./Reader",
      "./Writer",
      "./StreamAdapter",
    ]) {
      expect(browserSubpaths, `missing browser-safe export ${required}`).toContain(required);
    }

    for (const [subpath, target] of browserExports) {
      const entry = target as ExportEntry;
      const entryFile = path.resolve(entry.import!);

      const warnings: Array<string> = [];
      const bundle = await rolldown({
        input: entryFile,
        platform: "browser",
        external: [/^effect(\/.*)?$/],
        onwarn: (warning) => {
          warnings.push(warning.message);
        },
      });
      try {
        const { output } = await bundle.generate({ format: "esm" });
        expect(warnings, `rolldown warnings for ${subpath}`).toEqual([]);
        const chunks = output.filter((item) => item.type === "chunk");
        expect(chunks).toHaveLength(1);

        const chunk = chunks[0]!;
        const nodeModuleIds = chunk.moduleIds.filter((id) => id.startsWith("node:"));
        expect(nodeModuleIds, `Node built-in inputs for ${subpath}`).toEqual([]);
        const nodeImports = chunk.imports.filter((imp) => imp.startsWith("node:"));
        expect(nodeImports, `Node built-in imports for ${subpath}`).toEqual([]);

        expect(chunk.code, `Node built-in reference in bundle for ${subpath}`).not.toMatch(
          NODE_BUILTIN_PATTERN,
        );
        expect(chunk.code, `Buffer usage in bundle for ${subpath}`).not.toMatch(/\bBuffer\./);
      } finally {
        await bundle.close();
      }
    }
  });

  it("executes a realistic README quickstart workflow end-to-end", async () => {
    const entries = await Effect.runPromise(
      Effect.gen(function* () {
        const archive = yield* createTarGz([
          { path: "hello.txt", data: "Hello, effect-tar!" },
          { path: "docs/🚀-unicode-path.txt", data: new TextEncoder().encode("PAX automatic!") },
        ]);
        return yield* readTarGz(archive);
      }),
    );

    expect(entries).toHaveLength(2);
    expect(entries[0]!.path).toBe("hello.txt");
    expect(new TextDecoder().decode(entries[0]!.data)).toBe("Hello, effect-tar!");
    expect(entries[1]!.path).toBe("docs/🚀-unicode-path.txt");
    expect(new TextDecoder().decode(entries[1]!.data)).toBe("PAX automatic!");
  });
});
