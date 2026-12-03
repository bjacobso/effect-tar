import { Cause, Effect, Stream } from "effect";
import { TarCompressionError, TarLimitError } from "./Diagnostic.js";
import * as Limits from "./Limits.js";
import { concatBytes, toReadableStreamEffect } from "./StreamAdapter.js";

const STREAM_CHUNK_SIZE = 65_536;

const createChunkedSource = (data: Uint8Array): ReadableStream<Uint8Array<ArrayBuffer>> => {
  let offset = 0;
  return new ReadableStream<Uint8Array<ArrayBuffer>>({
    pull(controller) {
      if (offset >= data.byteLength) {
        controller.close();
        return;
      }
      const end = Math.min(offset + STREAM_CHUNK_SIZE, data.byteLength);
      const slice = new Uint8Array(end - offset);
      slice.set(data.subarray(offset, end));
      offset = end;
      controller.enqueue(slice);
    },
  });
};

const checkGzipLimits = (
  decompressedBytes: number,
  compressedBytes: number,
  limits: Limits.TarLimits,
): TarLimitError | undefined => {
  if (decompressedBytes > limits.maxTotalDecompressedBytes) {
    return new TarLimitError({
      message: `Decompressed size ${decompressedBytes} bytes exceeds limit of ${limits.maxTotalDecompressedBytes} bytes`,
      limit: "maxTotalDecompressedBytes",
      actual: decompressedBytes,
      max: limits.maxTotalDecompressedBytes,
    });
  }
  if (compressedBytes > 0 && decompressedBytes > 0) {
    const ratio = decompressedBytes / compressedBytes;
    if (ratio > limits.maxInflationRatio) {
      return new TarLimitError({
        message: `Gzip inflation ratio ${ratio.toFixed(2)} exceeds limit of ${limits.maxInflationRatio}`,
        limit: "maxInflationRatio",
        actual: ratio,
        max: limits.maxInflationRatio,
      });
    }
  }
  return undefined;
};

export const gzipEncode = (data: Uint8Array): Effect.Effect<Uint8Array, TarCompressionError> =>
  Effect.tryPromise({
    try: async () => {
      const source = createChunkedSource(data);
      const stream = source.pipeThrough(new CompressionStream("gzip"));
      const reader = stream.getReader();
      const chunks: Array<Uint8Array> = [];
      let total = 0;
      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) {
            break;
          }
          if (value.byteLength > 0) {
            chunks.push(value);
            total += value.byteLength;
          }
        }
      } finally {
        reader.releaseLock();
      }
      return concatBytes(chunks, total);
    },
    catch: (cause) =>
      new TarCompressionError({
        message: `Gzip compression failed: ${cause instanceof Error ? cause.message : String(cause)}`,
        cause,
      }),
  });

export const gzipDecode = (
  data: Uint8Array,
  limitsOverrides?: Partial<Limits.TarLimits>,
): Effect.Effect<Uint8Array, TarCompressionError | TarLimitError> =>
  Effect.gen(function* () {
    const limits = yield* Limits.getLimits(limitsOverrides);
    yield* Limits.checkMaxBytes(data.byteLength, limits);

    const compressedBytes = data.byteLength;
    return yield* Effect.tryPromise({
      try: async () => {
        const source = createChunkedSource(data);
        const stream = source.pipeThrough(new DecompressionStream("gzip"));
        const reader = stream.getReader();
        const chunks: Array<Uint8Array> = [];
        let totalBytes = 0;
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) {
              break;
            }
            totalBytes += value.byteLength;
            const limitError = checkGzipLimits(totalBytes, compressedBytes, limits);
            if (limitError !== undefined) {
              await reader.cancel(limitError);
              throw limitError;
            }
            if (value.byteLength > 0) {
              chunks.push(value);
            }
          }
        } finally {
          reader.releaseLock();
        }
        return concatBytes(chunks, totalBytes);
      },
      catch: (cause) =>
        cause instanceof TarLimitError
          ? cause
          : new TarCompressionError({
              message: `Gzip decompression failed: ${cause instanceof Error ? cause.message : String(cause)}`,
              cause,
            }),
    });
  });

export const gzipEncodeStream = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
): Stream.Stream<Uint8Array, E | TarCompressionError, R> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const readable = yield* toReadableStreamEffect(stream);
      const compressed = readable.pipeThrough(new CompressionStream("gzip"));
      const reader = yield* Effect.acquireRelease(
        Effect.try({
          try: () => compressed.getReader(),
          catch: (cause) =>
            new TarCompressionError({
              message: `Failed to initialize gzip compression stream: ${cause instanceof Error ? cause.message : String(cause)}`,
              cause,
            }),
        }),
        (r) =>
          Effect.promise(async () => {
            try {
              await r.cancel();
            } catch {
              // Ignore cancel errors on already-closed streams.
            } finally {
              try {
                r.releaseLock();
              } catch {
                // Ignore already released lock.
              }
            }
          }),
      );

      return Stream.fromEffectRepeat(
        Effect.tryPromise({
          try: () => reader.read(),
          catch: (cause) =>
            new TarCompressionError({
              message: `Gzip stream compression failed: ${cause instanceof Error ? cause.message : String(cause)}`,
              cause,
            }),
        }).pipe(
          Effect.flatMap((result) =>
            result.done
              ? Effect.fail(Cause.Done())
              : Effect.succeed(
                  new Uint8Array(
                    result.value.buffer,
                    result.value.byteOffset,
                    result.value.byteLength,
                  ),
                ),
          ),
        ),
      );
    }),
  );

export const gzipDecodeStream = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
  limitsOverrides?: Partial<Limits.TarLimits>,
): Stream.Stream<Uint8Array, E | TarCompressionError | TarLimitError, R> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const limits = yield* Limits.getLimits(limitsOverrides);
      let compressedBytes = 0;
      let decompressedBytes = 0;

      const trackedStream = stream.pipe(
        Stream.mapEffect((chunk) => {
          compressedBytes += chunk.byteLength;
          return Limits.checkMaxBytes(compressedBytes, limits).pipe(Effect.as(chunk));
        }),
      );

      const readable = yield* toReadableStreamEffect(trackedStream);
      const decompressed = readable.pipeThrough(new DecompressionStream("gzip"));
      const reader = yield* Effect.acquireRelease(
        Effect.try({
          try: () => decompressed.getReader(),
          catch: (cause) =>
            new TarCompressionError({
              message: `Failed to initialize gzip decompression stream: ${cause instanceof Error ? cause.message : String(cause)}`,
              cause,
            }),
        }),
        (r) =>
          Effect.promise(async () => {
            try {
              await r.cancel();
            } catch {
              // Ignore cancel errors on already-closed streams.
            } finally {
              try {
                r.releaseLock();
              } catch {
                // Ignore already released lock.
              }
            }
          }),
      );

      return Stream.fromEffectRepeat(
        Effect.tryPromise({
          try: () => reader.read(),
          catch: (cause) =>
            cause instanceof TarLimitError
              ? cause
              : new TarCompressionError({
                  message: `Gzip stream decompression failed: ${cause instanceof Error ? cause.message : String(cause)}`,
                  cause,
                }),
        }).pipe(
          Effect.flatMap((result): Effect.Effect<Uint8Array, TarLimitError | Cause.Done> => {
            if (result.done) {
              return Effect.fail(Cause.Done());
            }
            const chunk = new Uint8Array(
              result.value.buffer,
              result.value.byteOffset,
              result.value.byteLength,
            );
            decompressedBytes += chunk.byteLength;
            const limitError = checkGzipLimits(decompressedBytes, compressedBytes, limits);
            if (limitError !== undefined) {
              return Effect.promise(async () => {
                try {
                  await reader.cancel(limitError);
                } catch {
                  // Ignore cancel errors.
                }
              }).pipe(Effect.flatMap(() => Effect.fail(limitError)));
            }
            return Effect.succeed(chunk);
          }),
        ),
      );
    }),
  );
