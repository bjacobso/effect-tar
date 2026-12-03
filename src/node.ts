import * as fs from "node:fs/promises";
import * as path from "node:path";
import { Readable } from "node:stream";
import { Cause, Data, Effect, Exit, Fiber, FileSystem, Option, Scope, Stream } from "effect";
import { TarCompressionError, TarLimitError, TarParseError, TarPathError } from "./Diagnostic.js";
import * as Limits from "./Limits.js";
import { readTar, readTarGz, type ReadTarOptions, type TarEntry } from "./Reader.js";
import { createTar, createTarGz, type CreateTarOptions, type TarEntryInput } from "./Writer.js";

const textEncoder = new TextEncoder();

export class TarNodeFsError extends Data.TaggedError("TarNodeFsError")<{
  readonly operation: "read" | "write" | "mkdir" | "stat" | "symlink" | "link" | "chmod" | "utimes";
  readonly path: string;
  readonly message: string;
  readonly cause?: unknown;
}> {}

const readFileBytes = (filePath: string): Effect.Effect<Uint8Array, TarNodeFsError> =>
  Effect.serviceOption(FileSystem.FileSystem).pipe(
    Effect.flatMap(
      Option.match({
        onSome: (fsService) =>
          fsService.readFile(filePath).pipe(
            Effect.mapError(
              (cause) =>
                new TarNodeFsError({
                  operation: "read",
                  path: filePath,
                  message: `Failed to read file at "${filePath}"`,
                  cause,
                }),
            ),
          ),
        onNone: () =>
          Effect.tryPromise({
            try: async () => {
              const buffer = await fs.readFile(filePath);
              return new Uint8Array(buffer.buffer, buffer.byteOffset, buffer.byteLength);
            },
            catch: (cause) =>
              new TarNodeFsError({
                operation: "read",
                path: filePath,
                message: `Failed to read file at "${filePath}"`,
                cause,
              }),
          }),
      }),
    ),
  );

const writeFileBytes = (filePath: string, bytes: Uint8Array): Effect.Effect<void, TarNodeFsError> =>
  Effect.serviceOption(FileSystem.FileSystem).pipe(
    Effect.flatMap(
      Option.match({
        onSome: (fsService) =>
          fsService.writeFile(filePath, bytes).pipe(
            Effect.mapError(
              (cause) =>
                new TarNodeFsError({
                  operation: "write",
                  path: filePath,
                  message: `Failed to write file at "${filePath}"`,
                  cause,
                }),
            ),
          ),
        onNone: () =>
          Effect.tryPromise({
            try: () => fs.writeFile(filePath, bytes),
            catch: (cause) =>
              new TarNodeFsError({
                operation: "write",
                path: filePath,
                message: `Failed to write file at "${filePath}"`,
                cause,
              }),
          }),
      }),
    ),
  );

export const readTarFile = (
  filePath: string,
  options?: ReadTarOptions,
): Effect.Effect<
  ReadonlyArray<TarEntry>,
  TarNodeFsError | TarParseError | TarLimitError | TarPathError
> => Effect.flatMap(readFileBytes(filePath), (bytes) => readTar(bytes, options));

export const readTarGzFile = (
  filePath: string,
  options?: ReadTarOptions,
): Effect.Effect<
  ReadonlyArray<TarEntry>,
  TarNodeFsError | TarCompressionError | TarParseError | TarLimitError | TarPathError
> => Effect.flatMap(readFileBytes(filePath), (bytes) => readTarGz(bytes, options));

export const writeTarFile = (
  filePath: string,
  entries: Iterable<TarEntryInput>,
  options?: CreateTarOptions,
): Effect.Effect<void, TarNodeFsError | TarLimitError> =>
  Effect.flatMap(createTar(entries, options), (bytes) => writeFileBytes(filePath, bytes));

export const writeTarGzFile = (
  filePath: string,
  entries: Iterable<TarEntryInput>,
  options?: CreateTarOptions,
): Effect.Effect<void, TarNodeFsError | TarLimitError | TarCompressionError> =>
  Effect.flatMap(createTarGz(entries, options), (bytes) => writeFileBytes(filePath, bytes));

export interface ExtractTarOptions extends ReadTarOptions {
  readonly gzip?: boolean | undefined;
  readonly preserveMode?: boolean | undefined;
  readonly preserveMtime?: boolean | undefined;
}

const isWithinDir = (rootDir: string, candidate: string): boolean => {
  const rel = path.relative(rootDir, candidate);
  return rel === "" || (!rel.startsWith("..") && !path.isAbsolute(rel));
};

export const extractTarToDir = (
  input: Uint8Array | ArrayBuffer,
  destDir: string,
  options?: ExtractTarOptions,
): Effect.Effect<
  ReadonlyArray<TarEntry>,
  TarNodeFsError | TarCompressionError | TarParseError | TarLimitError | TarPathError
> =>
  Effect.gen(function* () {
    const limits = yield* Limits.getLimits(options?.limits);
    const entries = options?.gzip
      ? yield* readTarGz(input, { limits })
      : yield* readTar(input, { limits });

    const resolvedDest = path.resolve(destDir);
    yield* Effect.tryPromise({
      try: () => fs.mkdir(resolvedDest, { recursive: true }),
      catch: (cause) =>
        new TarNodeFsError({
          operation: "mkdir",
          path: resolvedDest,
          message: `Failed to create destination directory "${resolvedDest}"`,
          cause,
        }),
    });

    const realDest = yield* Effect.tryPromise({
      try: () => fs.realpath(resolvedDest),
      catch: (cause) =>
        new TarNodeFsError({
          operation: "stat",
          path: resolvedDest,
          message: `Failed to resolve realpath for "${resolvedDest}"`,
          cause,
        }),
    });

    for (const entry of entries) {
      const sanitized = yield* Limits.sanitizeTarPath(entry.path, {
        ...limits,
        allowAbsolutePaths: false,
        allowParentTraversal: false,
      });

      const targetPath = path.resolve(realDest, sanitized);
      if (!isWithinDir(realDest, targetPath)) {
        return yield* Effect.fail(
          new TarPathError({
            message: `Tar entry "${entry.path}" escapes destination directory`,
            path: entry.path,
            reason: "destination-escape",
          }),
        );
      }

      if (entry.type === "directory") {
        yield* Effect.tryPromise({
          try: () => fs.mkdir(targetPath, { recursive: true }),
          catch: (cause) =>
            new TarNodeFsError({
              operation: "mkdir",
              path: targetPath,
              message: `Failed to create directory "${targetPath}"`,
              cause,
            }),
        });
        continue;
      }

      const parentDir = path.dirname(targetPath);
      yield* Effect.tryPromise({
        try: () => fs.mkdir(parentDir, { recursive: true }),
        catch: (cause) =>
          new TarNodeFsError({
            operation: "mkdir",
            path: parentDir,
            message: `Failed to create parent directory "${parentDir}"`,
            cause,
          }),
      });

      // Verify real parent directory is still confined inside realDest (guards against symlinked parents)
      const realParent = yield* Effect.tryPromise({
        try: () => fs.realpath(parentDir),
        catch: (cause) =>
          new TarNodeFsError({
            operation: "stat",
            path: parentDir,
            message: `Failed to resolve parent directory "${parentDir}"`,
            cause,
          }),
      });

      if (!isWithinDir(realDest, realParent)) {
        return yield* Effect.fail(
          new TarPathError({
            message: `Tar entry "${entry.path}" resolves outside destination directory via symlink`,
            path: entry.path,
            reason: "symlink-escape",
          }),
        );
      }

      if (entry.type === "symlink") {
        const linkTarget = entry.linkname ?? "";
        if (linkTarget.length === 0 || path.isAbsolute(linkTarget)) {
          return yield* Effect.fail(
            new TarPathError({
              message: `Symlink "${entry.path}" has unsafe target "${linkTarget}"`,
              path: entry.path,
              reason: "symlink-escape",
            }),
          );
        }
        const resolvedLinkTarget = path.resolve(realParent, linkTarget);
        if (!isWithinDir(realDest, resolvedLinkTarget)) {
          return yield* Effect.fail(
            new TarPathError({
              message: `Symlink "${entry.path}" -> "${linkTarget}" escapes destination directory`,
              path: entry.path,
              reason: "symlink-escape",
            }),
          );
        }
        yield* Effect.tryPromise({
          try: async () => {
            await fs.rm(targetPath, { force: true });
            await fs.symlink(linkTarget, targetPath);
          },
          catch: (cause) =>
            new TarNodeFsError({
              operation: "symlink",
              path: targetPath,
              message: `Failed to create symlink "${targetPath}" -> "${linkTarget}"`,
              cause,
            }),
        });
        continue;
      }

      if (entry.type === "link") {
        const rawLink = entry.linkname ?? "";
        const sanitizedLink = yield* Limits.sanitizeTarPath(rawLink, {
          ...limits,
          allowAbsolutePaths: false,
          allowParentTraversal: false,
        });
        const resolvedLink = path.resolve(realDest, sanitizedLink);
        if (!isWithinDir(realDest, resolvedLink)) {
          return yield* Effect.fail(
            new TarPathError({
              message: `Hardlink "${entry.path}" -> "${rawLink}" escapes destination directory`,
              path: entry.path,
              reason: "hardlink-escape",
            }),
          );
        }
        yield* Effect.tryPromise({
          try: async () => {
            await fs.rm(targetPath, { force: true });
            await fs.link(resolvedLink, targetPath);
          },
          catch: (cause) =>
            new TarNodeFsError({
              operation: "link",
              path: targetPath,
              message: `Failed to create hardlink "${targetPath}" -> "${resolvedLink}"`,
              cause,
            }),
        });
        continue;
      }

      if (entry.type === "file") {
        yield* Effect.tryPromise({
          try: () => fs.writeFile(targetPath, entry.data),
          catch: (cause) =>
            new TarNodeFsError({
              operation: "write",
              path: targetPath,
              message: `Failed to write extracted file "${targetPath}"`,
              cause,
            }),
        });

        if (options?.preserveMode && entry.mode > 0) {
          yield* Effect.tryPromise({
            try: () => fs.chmod(targetPath, entry.mode & 0o777),
            catch: (cause) =>
              new TarNodeFsError({
                operation: "chmod",
                path: targetPath,
                message: `Failed to set mode on "${targetPath}"`,
                cause,
              }),
          });
        }

        if (options?.preserveMtime && entry.mtime.getTime() > 0) {
          yield* Effect.tryPromise({
            try: () => fs.utimes(targetPath, entry.mtime, entry.mtime),
            catch: (cause) =>
              new TarNodeFsError({
                operation: "utimes",
                path: targetPath,
                message: `Failed to set mtime on "${targetPath}"`,
                cause,
              }),
          });
        }
      }
    }

    return entries;
  });

export interface TarDirOptions extends CreateTarOptions {
  readonly gzip?: boolean | undefined;
  readonly followSymlinks?: boolean | undefined;
}

const collectDirEntries = async (
  rootDir: string,
  currentDir: string,
  followSymlinks: boolean,
  out: Array<TarEntryInput>,
): Promise<void> => {
  const dirEntries = await fs.readdir(currentDir, { withFileTypes: true });
  dirEntries.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));

  for (const dirent of dirEntries) {
    const fullPath = path.join(currentDir, dirent.name);
    const relPath = path.relative(rootDir, fullPath).split(path.sep).join("/");
    const stat = followSymlinks ? await fs.stat(fullPath) : await fs.lstat(fullPath);

    if (stat.isSymbolicLink()) {
      const linkTarget = await fs.readlink(fullPath);
      out.push({
        path: relPath,
        type: "symlink",
        linkname: linkTarget,
        mode: stat.mode & 0o7777,
        mtime: stat.mtime,
      });
    } else if (stat.isDirectory()) {
      out.push({
        path: `${relPath}/`,
        type: "directory",
        mode: stat.mode & 0o7777,
        mtime: stat.mtime,
      });
      await collectDirEntries(rootDir, fullPath, followSymlinks, out);
    } else if (stat.isFile()) {
      const buf = await fs.readFile(fullPath);
      out.push({
        path: relPath,
        type: "file",
        data: new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength),
        mode: stat.mode & 0o7777,
        mtime: stat.mtime,
      });
    }
  }
};

export const tarDir = (
  sourceDir: string,
  options?: TarDirOptions,
): Effect.Effect<Uint8Array, TarNodeFsError | TarLimitError | TarCompressionError> =>
  Effect.gen(function* () {
    const resolvedSource = path.resolve(sourceDir);
    const entries = yield* Effect.tryPromise({
      try: async () => {
        const collected: Array<TarEntryInput> = [];
        await collectDirEntries(
          resolvedSource,
          resolvedSource,
          options?.followSymlinks ?? false,
          collected,
        );
        return collected;
      },
      catch: (cause) =>
        new TarNodeFsError({
          operation: "read",
          path: resolvedSource,
          message: `Failed to read directory "${resolvedSource}"`,
          cause,
        }),
    });

    return options?.gzip
      ? yield* createTarGz(entries, options)
      : yield* createTar(entries, options);
  });

export interface NodeReadableOptions {
  readonly highWaterMark?: number | undefined;
}

export const toNodeReadable = <E>(
  stream: Stream.Stream<Uint8Array, E>,
  options?: NodeReadableOptions,
): Readable => {
  let scope: Scope.Closeable | undefined = undefined;
  let pullEffect: Effect.Effect<ReadonlyArray<Uint8Array>, E | Cause.Done> | undefined = undefined;
  let activeFiber: Fiber.Fiber<ReadonlyArray<Uint8Array>, E | Cause.Done> | undefined = undefined;
  let buffered: Array<Uint8Array> = [];
  let bufferedIndex = 0;
  let pulling = false;
  let closed = false;
  let cleanupPromise: Promise<void> | undefined = undefined;

  const cleanup = (): Promise<void> => {
    if (cleanupPromise !== undefined) {
      return cleanupPromise;
    }
    closed = true;
    const fiber = activeFiber;
    activeFiber = undefined;
    const currentScope = scope;
    scope = undefined;
    pullEffect = undefined;
    buffered = [];
    bufferedIndex = 0;

    cleanupPromise = (async () => {
      if (fiber !== undefined) {
        await Effect.runPromise(Effect.asVoid(Fiber.interrupt(fiber)));
      }
      if (currentScope !== undefined) {
        await Effect.runPromise(Scope.close(currentScope, Exit.void));
      }
    })();

    return cleanupPromise;
  };

  const nextBuffered = (): Uint8Array | undefined => {
    while (bufferedIndex < buffered.length) {
      const next = buffered[bufferedIndex]!;
      bufferedIndex += 1;
      if (bufferedIndex >= buffered.length) {
        buffered = [];
        bufferedIndex = 0;
      }
      if (next.byteLength > 0) {
        return next;
      }
    }
    return undefined;
  };

  const readable = new Readable({
    ...(options?.highWaterMark !== undefined ? { highWaterMark: options.highWaterMark } : {}),
    read() {
      if (closed || pulling) {
        return;
      }

      const cached = nextBuffered();
      if (cached !== undefined) {
        readable.push(cached);
        return;
      }

      pulling = true;
      void (async () => {
        try {
          if (scope === undefined || pullEffect === undefined) {
            const createdScope = await Effect.runPromise(Scope.make());
            if (closed) {
              await Effect.runPromise(Scope.close(createdScope, Exit.void));
              return;
            }
            scope = createdScope;
            pullEffect = await Effect.runPromise(
              Stream.toPull(stream).pipe(Scope.provide(createdScope)),
            );
            if (closed) {
              await cleanup();
              return;
            }
          }

          for (;;) {
            if (closed || pullEffect === undefined) {
              return;
            }

            const fiber = Effect.runFork(pullEffect);
            activeFiber = fiber;
            const exit = await Effect.runPromise(Fiber.await(fiber));
            if (activeFiber === fiber) {
              activeFiber = undefined;
            }

            if (closed) {
              return;
            }

            if (Exit.isSuccess(exit)) {
              for (const item of exit.value) {
                if (item.byteLength > 0) {
                  buffered.push(item);
                }
              }
              const next = nextBuffered();
              if (next !== undefined) {
                pulling = false;
                readable.push(next);
                return;
              }
              continue;
            }

            const failure = Cause.findErrorOption(exit.cause);
            await cleanup();
            pulling = false;
            if (Option.isSome(failure)) {
              if (Cause.isDone(failure.value)) {
                readable.push(null);
                return;
              }
              const err = failure.value;
              readable.destroy(err instanceof Error ? err : new Error(String(err)));
              return;
            }
            if (Cause.hasInterruptsOnly(exit.cause)) {
              return;
            }
            const squashed = Cause.squash(exit.cause);
            readable.destroy(squashed instanceof Error ? squashed : new Error(String(squashed)));
            return;
          }
        } catch (err) {
          await cleanup();
          pulling = false;
          readable.destroy(err instanceof Error ? err : new Error(String(err)));
        } finally {
          if (closed) {
            pulling = false;
          }
        }
      })();
    },
    destroy(error, callback) {
      void cleanup().then(
        () => callback(error),
        (cleanupErr) =>
          callback(
            error ?? (cleanupErr instanceof Error ? cleanupErr : new Error(String(cleanupErr))),
          ),
      );
    },
  });

  return readable;
};

export const fromNodeReadable = (readable: Readable): Stream.Stream<Uint8Array, TarParseError> =>
  Stream.unwrap(
    Effect.acquireRelease(
      Effect.sync(() => ({
        iterator: readable[Symbol.asyncIterator](),
        finished: false,
      })),
      (state) =>
        Effect.promise(async () => {
          if (!state.finished) {
            if (!readable.destroyed) {
              readable.destroy();
            }
            try {
              await state.iterator.return?.();
            } catch {
              // Iterator may already be closed or errored.
            }
          }
        }),
    ).pipe(
      Effect.map((state) =>
        Stream.fromEffectRepeat(
          Effect.tryPromise({
            try: () => state.iterator.next(),
            catch: (cause) =>
              new TarParseError({
                message: `Failed to read from Node Readable stream: ${cause instanceof Error ? cause.message : String(cause)}`,
                cause,
              }),
          }).pipe(
            Effect.flatMap((result): Effect.Effect<Uint8Array, TarParseError | Cause.Done> => {
              if (result.done) {
                state.finished = true;
                return Effect.fail(Cause.Done());
              }
              const value: unknown = result.value;
              if (value instanceof Uint8Array) {
                return Effect.succeed(
                  new Uint8Array(value.buffer, value.byteOffset, value.byteLength),
                );
              }
              if (typeof value === "string") {
                return Effect.succeed(textEncoder.encode(value));
              }
              return Effect.fail(
                new TarParseError({
                  message: "Unsupported chunk type from Node Readable stream",
                  cause: value,
                }),
              );
            }),
          ),
        ),
      ),
    ),
  );
