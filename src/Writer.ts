import { Effect, Stream } from "effect";
import { Tar } from "effect/encoding";
import { TarCompressionError, TarLimitError } from "./Diagnostic.js";
import * as Gzip from "./Gzip.js";
import * as Header from "./Header.js";
import * as Limits from "./Limits.js";
import { collectBytes } from "./StreamAdapter.js";

const textEncoder = new TextEncoder();

export const DEFAULT_CHUNK_SIZE = 16 * 1024;

export interface TarEntryInput {
  readonly path: string;
  readonly type?: Header.TarEntryType | undefined;
  readonly data?: Uint8Array | string | undefined;
  readonly mode?: number | undefined;
  readonly uid?: number | undefined;
  readonly gid?: number | undefined;
  readonly mtime?: Date | number | undefined;
  readonly uname?: string | undefined;
  readonly gname?: string | undefined;
  readonly linkname?: string | undefined;
  readonly devmajor?: number | undefined;
  readonly devminor?: number | undefined;
  readonly pax?: Readonly<Record<string, string>> | undefined;
}

export interface CreateTarOptions {
  readonly chunkSize?: number | undefined;
  readonly globalPax?: Readonly<Record<string, string>> | undefined;
  readonly limits?: Partial<Limits.TarLimits> | undefined;
}

const resolveChunkSize = (chunkSize: number | undefined): number => {
  if (chunkSize === undefined || !Number.isFinite(chunkSize)) {
    return DEFAULT_CHUNK_SIZE;
  }
  return Math.max(1, Math.floor(chunkSize));
};

const normalizeEntryData = (
  type: Header.TarEntryType,
  data: Uint8Array | string | undefined,
): Uint8Array => {
  if (type !== "file" || data === undefined) {
    return new Uint8Array(0);
  }
  if (typeof data === "string") {
    return textEncoder.encode(data);
  }
  return data;
};

const normalizeMtime = (mtime: Date | number | undefined): Date | undefined => {
  if (mtime === undefined) {
    return undefined;
  }
  return mtime instanceof Date ? mtime : new Date(mtime * 1000);
};

const toEffectTarEntry = (entry: TarEntryInput, data: Uint8Array): Tar.Entry => {
  const type: Header.TarEntryType = entry.type ?? "file";
  const opts: Tar.EntryOptions = {
    ...(entry.mode !== undefined ? { mode: entry.mode } : {}),
    ...(entry.uid !== undefined ? { uid: entry.uid } : {}),
    ...(entry.gid !== undefined ? { gid: entry.gid } : {}),
    ...(entry.uname !== undefined ? { uname: entry.uname } : {}),
    ...(entry.gname !== undefined ? { gname: entry.gname } : {}),
    ...(entry.mtime !== undefined ? { mtime: normalizeMtime(entry.mtime) } : {}),
    ...(entry.pax !== undefined ? { pax: entry.pax } : {}),
  };

  switch (type) {
    case "directory":
      return Tar.directory(entry.path, opts);
    case "symlink":
      return Tar.symlink(entry.path, entry.linkname ?? "", opts);
    case "link":
      return Tar.hardlink(entry.path, entry.linkname ?? "", opts);
    case "character-device":
    case "block-device":
    case "fifo":
      return {
        header: {
          path: entry.path,
          type:
            type === "character-device"
              ? "CharDevice"
              : type === "block-device"
                ? "BlockDevice"
                : "Fifo",
          typeflag: type === "character-device" ? "3" : type === "block-device" ? "4" : "6",
          size: 0,
          mode: entry.mode ?? 0o644,
          uid: entry.uid ?? 0,
          gid: entry.gid ?? 0,
          uname: entry.uname ?? "",
          gname: entry.gname ?? "",
          mtime: normalizeMtime(entry.mtime) ?? new Date(0),
          ...(entry.devmajor !== undefined ? { devMajor: entry.devmajor } : {}),
          ...(entry.devminor !== undefined ? { devMinor: entry.devminor } : {}),
          pax: entry.pax ?? {},
        },
        body: Stream.empty,
      };
    default:
      return Tar.file(entry.path, data, opts);
  }
};

const sliceChunks = (chunk: Uint8Array, chunkSize: number): ReadonlyArray<Uint8Array> => {
  if (chunk.byteLength <= chunkSize) {
    return chunk.byteLength > 0 ? [chunk] : [];
  }
  const out: Array<Uint8Array> = [];
  for (let offset = 0; offset < chunk.byteLength; offset += chunkSize) {
    out.push(chunk.subarray(offset, Math.min(offset + chunkSize, chunk.byteLength)));
  }
  return out;
};

export const createTarStream = (
  entries: Iterable<TarEntryInput>,
  options?: CreateTarOptions,
): Stream.Stream<Uint8Array, TarLimitError> =>
  Stream.unwrap(
    Effect.map(Limits.getLimits(options?.limits), (limits) => {
      const chunkSize = resolveChunkSize(options?.chunkSize);
      let entryCount = 0;
      let totalProducedBytes = 0;

      const effectEntries = Stream.fromIteratorSucceed(
        (function* () {
          yield* entries;
        })(),
        1,
      ).pipe(
        Stream.mapEffect((entry) =>
          Effect.gen(function* () {
            entryCount += 1;
            yield* Limits.checkMaxEntries(entryCount, limits);

            const type: Header.TarEntryType = entry.type ?? "file";
            const data = normalizeEntryData(type, entry.data);
            yield* Limits.checkMaxEntryBytes(data.byteLength, limits);

            return toEffectTarEntry(entry, data);
          }),
        ),
      );

      const encodedTar = effectEntries.pipe(
        Stream.pipeThroughChannel(Tar.encode()),
        Stream.catch((err) => (Tar.isTarError(err) ? Stream.die(err) : Stream.fail(err))),
      );

      const withGlobalPax =
        options?.globalPax !== undefined && Object.keys(options.globalPax).length > 0
          ? Stream.concat(
              Stream.make(Header.encodePaxGlobalHeaderBlocks(options.globalPax)),
              encodedTar,
            )
          : encodedTar;

      return withGlobalPax.pipe(
        Stream.flatMap((chunk) => Stream.fromIterable(sliceChunks(chunk, chunkSize))),
        Stream.mapEffect((chunk) => {
          totalProducedBytes += chunk.byteLength;
          return Limits.checkMaxBytes(totalProducedBytes, limits).pipe(Effect.as(chunk));
        }),
      );
    }),
  );

export const createTarGzStream = (
  entries: Iterable<TarEntryInput>,
  options?: CreateTarOptions,
): Stream.Stream<Uint8Array, TarLimitError | TarCompressionError> =>
  Gzip.gzipEncodeStream(createTarStream(entries, options));

export const createTar = (
  entries: Iterable<TarEntryInput>,
  options?: CreateTarOptions,
): Effect.Effect<Uint8Array, TarLimitError> => collectBytes(createTarStream(entries, options));

export const createTarGz = (
  entries: Iterable<TarEntryInput>,
  options?: CreateTarOptions,
): Effect.Effect<Uint8Array, TarLimitError | TarCompressionError> =>
  Effect.flatMap(createTar(entries, options), (tarBytes) => Gzip.gzipEncode(tarBytes));
