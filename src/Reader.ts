import { Effect, Function as Fn, Stream } from "effect";
import { Tar } from "effect/encoding";
import { TarCompressionError, TarLimitError, TarParseError, TarPathError } from "./Diagnostic.js";
import * as Gzip from "./Gzip.js";
import * as Header from "./Header.js";
import * as Limits from "./Limits.js";
import { collectBytes } from "./StreamAdapter.js";

const isStream = Stream.isStream;

export interface TarEntry extends Header.TarHeader {
  readonly data: Uint8Array;
}

export interface ReadTarOptions {
  readonly limits?: Partial<Limits.TarLimits> | undefined;
}

const toUint8Array = (input: Uint8Array | ArrayBuffer): Uint8Array =>
  input instanceof Uint8Array
    ? new Uint8Array(input.buffer, input.byteOffset, input.byteLength)
    : new Uint8Array(input);

const mapEntryType = (type: Tar.EntryType): Header.TarEntryType => {
  switch (type) {
    case "Directory":
      return "directory";
    case "Symlink":
      return "symlink";
    case "Hardlink":
      return "link";
    case "CharDevice":
      return "character-device";
    case "BlockDevice":
      return "block-device";
    case "Fifo":
      return "fifo";
    default:
      return "file";
  }
};

const toTarParseError = (err: Tar.TarError): TarParseError =>
  new TarParseError({
    message: err.message,
    cause: err,
  });

const parseTarStreamImpl = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
  options?: ReadTarOptions,
): Stream.Stream<TarEntry, E | TarParseError | TarLimitError | TarPathError, R> =>
  Stream.unwrap(
    Effect.map(Limits.getLimits(options?.limits), (limits) => {
      let totalInputBytes = 0;
      let entryCount = 0;
      let totalDecompressedBytes = 0;

      const boundedInput = stream.pipe(
        Stream.mapEffect((chunk) => {
          totalInputBytes += chunk.byteLength;
          return Limits.checkMaxBytes(totalInputBytes, limits).pipe(Effect.as(chunk));
        }),
      );

      return boundedInput.pipe(
        Stream.pipeThroughChannel(Tar.decode()),
        Stream.mapError((err): E | TarParseError | TarLimitError =>
          Tar.isTarError(err) ? toTarParseError(err) : err,
        ),
        Stream.mapEffect((entry) =>
          Effect.gen(function* () {
            entryCount += 1;
            yield* Limits.checkMaxEntries(entryCount, limits);

            const type = mapEntryType(entry.header.type);
            const sanitizedPath = yield* Limits.sanitizeTarPath(entry.header.path, limits);

            if (type === "symlink") {
              yield* Limits.checkSymlinkAllowed(sanitizedPath, limits);
            }

            yield* Limits.checkMaxEntryBytes(entry.header.size, limits);
            totalDecompressedBytes += entry.header.size;
            yield* Limits.checkMaxTotalDecompressedBytes(totalDecompressedBytes, limits);

            const data = yield* collectBytes(entry.body, limits.maxEntryBytes).pipe(
              Effect.mapError((err): E | TarParseError | TarLimitError =>
                Tar.isTarError(err) ? toTarParseError(err) : err,
              ),
            );

            const hasPax = Object.keys(entry.header.pax).length > 0;
            return {
              path: sanitizedPath,
              type,
              size: entry.header.size,
              mode: entry.header.mode,
              uid: entry.header.uid,
              gid: entry.header.gid,
              mtime: entry.header.mtime,
              uname: entry.header.uname,
              gname: entry.header.gname,
              ...(entry.header.linkTarget !== undefined
                ? { linkname: entry.header.linkTarget }
                : {}),
              devmajor: entry.header.devMajor ?? 0,
              devminor: entry.header.devMinor ?? 0,
              ...(hasPax ? { pax: entry.header.pax } : {}),
              data,
            } satisfies TarEntry;
          }),
        ),
      );
    }),
  );

export const parseTarStream: {
  (
    options?: ReadTarOptions,
  ): <E, R>(
    self: Stream.Stream<Uint8Array, E, R>,
  ) => Stream.Stream<TarEntry, E | TarParseError | TarLimitError | TarPathError, R>;
  <E, R>(
    self: Stream.Stream<Uint8Array, E, R>,
    options?: ReadTarOptions,
  ): Stream.Stream<TarEntry, E | TarParseError | TarLimitError | TarPathError, R>;
} = Fn.dual((args) => isStream(args[0]), parseTarStreamImpl);

const parseTarGzStreamImpl = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
  options?: ReadTarOptions,
): Stream.Stream<
  TarEntry,
  E | TarCompressionError | TarParseError | TarLimitError | TarPathError,
  R
> => parseTarStreamImpl(Gzip.gzipDecodeStream(stream, options?.limits), options);

export const parseTarGzStream: {
  (
    options?: ReadTarOptions,
  ): <E, R>(
    self: Stream.Stream<Uint8Array, E, R>,
  ) => Stream.Stream<
    TarEntry,
    E | TarCompressionError | TarParseError | TarLimitError | TarPathError,
    R
  >;
  <E, R>(
    self: Stream.Stream<Uint8Array, E, R>,
    options?: ReadTarOptions,
  ): Stream.Stream<
    TarEntry,
    E | TarCompressionError | TarParseError | TarLimitError | TarPathError,
    R
  >;
} = Fn.dual((args) => isStream(args[0]), parseTarGzStreamImpl);

export const readTar = (
  input: Uint8Array | ArrayBuffer,
  options?: ReadTarOptions,
): Effect.Effect<ReadonlyArray<TarEntry>, TarParseError | TarLimitError | TarPathError> =>
  Effect.gen(function* () {
    const bytes = toUint8Array(input);
    const limits = yield* Limits.getLimits(options?.limits);
    yield* Limits.checkMaxBytes(bytes.byteLength, limits);
    return yield* Stream.runCollect(parseTarStreamImpl(Stream.make(bytes), { limits }));
  });

export const readTarGz = (
  input: Uint8Array | ArrayBuffer,
  options?: ReadTarOptions,
): Effect.Effect<
  ReadonlyArray<TarEntry>,
  TarCompressionError | TarParseError | TarLimitError | TarPathError
> =>
  Effect.gen(function* () {
    const bytes = toUint8Array(input);
    const limits = yield* Limits.getLimits(options?.limits);
    const decompressed = yield* Gzip.gzipDecode(bytes, limits);
    return yield* Stream.runCollect(
      parseTarStreamImpl(Stream.make(decompressed), {
        limits: {
          ...limits,
          maxBytes: Math.max(limits.maxBytes, limits.maxTotalDecompressedBytes),
        },
      }),
    );
  });
