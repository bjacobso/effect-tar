import { Cause, Effect, Function as Fn, Option, Scope, Stream } from "effect";
import { TarCompressionError, TarLimitError, TarParseError, TarPathError } from "./Diagnostic.js";
import * as Gzip from "./Gzip.js";
import * as Header from "./Header.js";
import * as Limits from "./Limits.js";

const textDecoder = new TextDecoder("utf-8", { fatal: false });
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

class ByteQueue {
  private readonly chunks: Array<Uint8Array> = [];
  private headOffset = 0;
  private totalLength = 0;

  get length(): number {
    return this.totalLength;
  }

  push(chunk: Uint8Array): void {
    if (chunk.byteLength === 0) {
      return;
    }
    this.chunks.push(chunk);
    this.totalLength += chunk.byteLength;
  }

  take(size: number): Uint8Array {
    if (size === 0) {
      return new Uint8Array(0);
    }
    const head = this.chunks[0];
    if (head !== undefined && head.byteLength - this.headOffset >= size) {
      const out = head.slice(this.headOffset, this.headOffset + size);
      this.headOffset += size;
      if (this.headOffset >= head.byteLength) {
        this.chunks.shift();
        this.headOffset = 0;
      }
      this.totalLength -= size;
      return out;
    }

    const out = new Uint8Array(size);
    let written = 0;
    while (written < size) {
      const current = this.chunks[0]!;
      const available = current.byteLength - this.headOffset;
      const toCopy = Math.min(size - written, available);
      out.set(current.subarray(this.headOffset, this.headOffset + toCopy), written);
      written += toCopy;
      this.headOffset += toCopy;
      if (this.headOffset >= current.byteLength) {
        this.chunks.shift();
        this.headOffset = 0;
      }
    }
    this.totalLength -= size;
    return out;
  }

  skip(size: number): void {
    let remaining = size;
    while (remaining > 0) {
      const current = this.chunks[0]!;
      const available = current.byteLength - this.headOffset;
      if (available <= remaining) {
        remaining -= available;
        this.chunks.shift();
        this.headOffset = 0;
      } else {
        this.headOffset += remaining;
        remaining = 0;
      }
    }
    this.totalLength -= size;
  }
}

const stripTrailingNul = (bytes: Uint8Array): string => {
  let end = bytes.byteLength;
  while (end > 0 && bytes[end - 1] === 0) {
    end -= 1;
  }
  return textDecoder.decode(bytes.subarray(0, end));
};

const parseTarStreamImpl = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
  options?: ReadTarOptions,
): Stream.Stream<TarEntry, E | TarParseError | TarLimitError | TarPathError, R> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const limits = yield* Limits.getLimits(options?.limits);
      const scope = yield* Scope.Scope;
      const pull = yield* Stream.toPull(stream).pipe(Scope.provide(scope));

      const queue = new ByteQueue();
      let inputDone = false;
      let totalInputBytes = 0;
      let offset = 0;
      let consecutiveZeroBlocks = 0;
      let entryCount = 0;
      let totalDecompressedBytes = 0;

      const paxGlobal: Record<string, string> = {};
      let paxLocal: Record<string, string> = {};
      let gnuLongName: string | undefined = undefined;
      let gnuLongLink: string | undefined = undefined;

      const ensureBytes = (needed: number): Effect.Effect<boolean, E | TarLimitError> =>
        Effect.gen(function* () {
          while (queue.length < needed && !inputDone) {
            const pulled = yield* Effect.result(pull);
            if (pulled._tag === "Failure") {
              if (Cause.isDone(pulled.failure)) {
                inputDone = true;
                break;
              }
              return yield* Effect.fail(pulled.failure);
            }
            for (const chunk of pulled.success) {
              if (chunk.byteLength > 0) {
                totalInputBytes += chunk.byteLength;
                yield* Limits.checkMaxBytes(totalInputBytes, limits);
                queue.push(chunk);
              }
            }
          }
          return queue.length >= needed;
        });

      const readNextEntry = (): Effect.Effect<
        Option.Option<TarEntry>,
        E | TarParseError | TarLimitError | TarPathError
      > =>
        Effect.gen(function* () {
          for (;;) {
            const hasHeader = yield* ensureBytes(Header.TAR_BLOCK_SIZE);
            if (!hasHeader) {
              if (queue.length === 0 || consecutiveZeroBlocks > 0) {
                return Option.none();
              }
              return yield* Effect.fail(
                new TarParseError({
                  message: `Truncated tar archive: expected ${Header.TAR_BLOCK_SIZE}-byte header, got ${queue.length} trailing bytes`,
                  offset,
                }),
              );
            }

            const headerOffset = offset;
            const block = queue.take(Header.TAR_BLOCK_SIZE);
            offset += Header.TAR_BLOCK_SIZE;

            if (Header.isZeroBlock(block)) {
              consecutiveZeroBlocks += 1;
              if (consecutiveZeroBlocks >= 2) {
                return Option.none();
              }
              continue;
            }
            consecutiveZeroBlocks = 0;

            const raw = yield* Header.decodeRawHeader(block, headerOffset);

            // Handle PAX and GNU extended metadata headers
            if (
              raw.rawType === "pax-header" ||
              raw.rawType === "pax-global-header" ||
              raw.rawType === "gnu-long-name" ||
              raw.rawType === "gnu-long-link"
            ) {
              yield* Limits.checkMaxEntryBytes(raw.size, limits);
              const totalBlockBytes = Header.paddedSize(raw.size);
              const hasPayload = yield* ensureBytes(totalBlockBytes);
              if (!hasPayload) {
                return yield* Effect.fail(
                  new TarParseError({
                    message: `Truncated ${raw.rawType} payload: expected ${totalBlockBytes} bytes`,
                    offset: headerOffset,
                    entryPath: raw.path,
                  }),
                );
              }
              const payload = queue.take(raw.size);
              const padBytes = totalBlockBytes - raw.size;
              if (padBytes > 0) {
                queue.skip(padBytes);
              }
              offset += totalBlockBytes;

              if (raw.rawType === "pax-header") {
                const decoded = yield* Header.decodePaxRecords(payload, headerOffset);
                Object.assign(paxLocal, decoded);
              } else if (raw.rawType === "pax-global-header") {
                const decoded = yield* Header.decodePaxRecords(payload, headerOffset);
                Object.assign(paxGlobal, decoded);
              } else if (raw.rawType === "gnu-long-name") {
                gnuLongName = stripTrailingNul(payload);
              } else {
                gnuLongLink = stripTrailingNul(payload);
              }
              continue;
            }

            const header = yield* Header.applyMetadataOverrides(
              raw,
              paxGlobal,
              paxLocal,
              gnuLongName,
              gnuLongLink,
              headerOffset,
            );

            // Reset per-entry extended headers after applying
            paxLocal = {};
            gnuLongName = undefined;
            gnuLongLink = undefined;

            entryCount += 1;
            yield* Limits.checkMaxEntries(entryCount, limits);

            const sanitizedPath = yield* Limits.sanitizeTarPath(header.path, limits);

            if (header.type === "symlink") {
              yield* Limits.checkSymlinkAllowed(sanitizedPath, limits);
            }

            yield* Limits.checkMaxEntryBytes(header.size, limits);
            totalDecompressedBytes += header.size;
            yield* Limits.checkMaxTotalDecompressedBytes(totalDecompressedBytes, limits);

            let data: Uint8Array;
            if (header.size > 0) {
              const totalBlockBytes = Header.paddedSize(header.size);
              const hasBody = yield* ensureBytes(totalBlockBytes);
              if (!hasBody) {
                return yield* Effect.fail(
                  new TarParseError({
                    message: `Truncated tar entry "${sanitizedPath}": expected ${header.size} bytes`,
                    offset: headerOffset,
                    entryPath: sanitizedPath,
                  }),
                );
              }
              data = queue.take(header.size);
              const padBytes = totalBlockBytes - header.size;
              if (padBytes > 0) {
                queue.skip(padBytes);
              }
              offset += totalBlockBytes;
            } else {
              data = new Uint8Array(0);
            }

            return Option.some({
              ...header,
              path: sanitizedPath,
              data,
            });
          }
        });

      return Stream.unfold(undefined as undefined, () =>
        Effect.map(readNextEntry(), (opt) =>
          Option.isSome(opt) ? ([opt.value, undefined] as const) : undefined,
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
