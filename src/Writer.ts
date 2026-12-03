import { Effect, Stream } from "effect";
import { TarCompressionError, TarLimitError } from "./Diagnostic.js";
import * as Gzip from "./Gzip.js";
import * as Header from "./Header.js";
import * as Limits from "./Limits.js";
import { collectBytes } from "./StreamAdapter.js";

const textEncoder = new TextEncoder();

export const DEFAULT_CHUNK_SIZE = 16 * 1024;
const EOF_MARKER = new Uint8Array(Header.TAR_BLOCK_SIZE * 2);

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

export const createTarStream = (
  entries: Iterable<TarEntryInput>,
  options?: CreateTarOptions,
): Stream.Stream<Uint8Array, TarLimitError> =>
  Stream.unwrap(
    Effect.map(Limits.getLimits(options?.limits), (limits) => {
      const chunkSize = resolveChunkSize(options?.chunkSize);
      const iterator = entries[Symbol.iterator]();

      let phase: "global-pax" | "entries" | "eof" | "done" =
        options?.globalPax !== undefined && Object.keys(options.globalPax).length > 0
          ? "global-pax"
          : "entries";
      let entryCount = 0;
      let totalProducedBytes = 0;

      const queue: Array<Uint8Array> = [];
      let queueHeadOffset = 0;
      let queuedBytes = 0;

      const enqueue = (bytes: Uint8Array): void => {
        if (bytes.byteLength === 0) {
          return;
        }
        queue.push(bytes);
        queuedBytes += bytes.byteLength;
        totalProducedBytes += bytes.byteLength;
      };

      const dequeueChunk = (size: number): Uint8Array => {
        const head = queue[0];
        if (head !== undefined && head.byteLength - queueHeadOffset >= size) {
          const out = head.slice(queueHeadOffset, queueHeadOffset + size);
          queueHeadOffset += size;
          if (queueHeadOffset >= head.byteLength) {
            queue.shift();
            queueHeadOffset = 0;
          }
          queuedBytes -= size;
          return out;
        }

        const out = new Uint8Array(size);
        let written = 0;
        while (written < size) {
          const current = queue[0]!;
          const available = current.byteLength - queueHeadOffset;
          const toCopy = Math.min(size - written, available);
          out.set(current.subarray(queueHeadOffset, queueHeadOffset + toCopy), written);
          written += toCopy;
          queueHeadOffset += toCopy;
          if (queueHeadOffset >= current.byteLength) {
            queue.shift();
            queueHeadOffset = 0;
          }
        }
        queuedBytes -= size;
        return out;
      };

      return Stream.unfold(undefined as undefined, () =>
        Effect.suspend(
          (): Effect.Effect<readonly [Uint8Array, undefined] | undefined, TarLimitError> => {
            while (queuedBytes < chunkSize && phase !== "done") {
              if (phase === "global-pax") {
                enqueue(Header.encodePaxGlobalHeaderBlocks(options!.globalPax!));
                phase = "entries";
              } else if (phase === "entries") {
                const next = iterator.next();
                if (next.done) {
                  phase = "eof";
                } else {
                  const entry = next.value;
                  entryCount += 1;
                  if (entryCount > limits.maxEntries) {
                    return Limits.checkMaxEntries(entryCount, limits).pipe(Effect.as(undefined));
                  }

                  const type: Header.TarEntryType = entry.type ?? "file";
                  const data = normalizeEntryData(type, entry.data);
                  if (data.byteLength > limits.maxEntryBytes) {
                    return Limits.checkMaxEntryBytes(data.byteLength, limits).pipe(
                      Effect.as(undefined),
                    );
                  }

                  const headerBlocks = Header.encodeHeaderBlocks({
                    path: entry.path,
                    type,
                    size: data.byteLength,
                    mode: entry.mode,
                    uid: entry.uid,
                    gid: entry.gid,
                    mtime: entry.mtime,
                    uname: entry.uname,
                    gname: entry.gname,
                    linkname: entry.linkname,
                    devmajor: entry.devmajor,
                    devminor: entry.devminor,
                    pax: entry.pax,
                  });

                  enqueue(headerBlocks);
                  if (data.byteLength > 0) {
                    enqueue(data);
                    const padLen = Header.paddedSize(data.byteLength) - data.byteLength;
                    if (padLen > 0) {
                      enqueue(new Uint8Array(padLen));
                    }
                  }
                }
              } else {
                enqueue(EOF_MARKER);
                phase = "done";
              }

              if (totalProducedBytes > limits.maxBytes) {
                return Limits.checkMaxBytes(totalProducedBytes, limits).pipe(Effect.as(undefined));
              }
            }

            if (queuedBytes === 0) {
              return Effect.succeed(undefined);
            }

            const takeSize = Math.min(chunkSize, queuedBytes);
            const chunk = dequeueChunk(takeSize);
            return Effect.succeed([chunk, undefined] as const);
          },
        ),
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
