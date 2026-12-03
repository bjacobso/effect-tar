import { Context, Effect, Function as Fn, Layer, Option } from "effect";
import { TarLimitError, TarPathError } from "./Diagnostic.js";

export interface TarLimits {
  readonly maxBytes: number;
  readonly maxEntries: number;
  readonly maxEntryBytes: number;
  readonly maxTotalDecompressedBytes: number;
  readonly maxInflationRatio: number;
  readonly maxPathLength: number;
  readonly allowAbsolutePaths: boolean;
  readonly allowParentTraversal: boolean;
  readonly allowSymlinks: boolean;
}

export type TarLimitName = keyof TarLimits;

export const DEFAULT_TAR_LIMITS: TarLimits = {
  maxBytes: 100 * 1024 * 1024,
  maxEntries: 100_000,
  maxEntryBytes: 100 * 1024 * 1024,
  maxTotalDecompressedBytes: 256 * 1024 * 1024,
  maxInflationRatio: 100,
  maxPathLength: 4096,
  allowAbsolutePaths: false,
  allowParentTraversal: false,
  allowSymlinks: true,
};

export const resolveLimits = (overrides?: Partial<TarLimits>): TarLimits => ({
  maxBytes: overrides?.maxBytes ?? DEFAULT_TAR_LIMITS.maxBytes,
  maxEntries: overrides?.maxEntries ?? DEFAULT_TAR_LIMITS.maxEntries,
  maxEntryBytes: overrides?.maxEntryBytes ?? DEFAULT_TAR_LIMITS.maxEntryBytes,
  maxTotalDecompressedBytes:
    overrides?.maxTotalDecompressedBytes ?? DEFAULT_TAR_LIMITS.maxTotalDecompressedBytes,
  maxInflationRatio: overrides?.maxInflationRatio ?? DEFAULT_TAR_LIMITS.maxInflationRatio,
  maxPathLength: overrides?.maxPathLength ?? DEFAULT_TAR_LIMITS.maxPathLength,
  allowAbsolutePaths: overrides?.allowAbsolutePaths ?? DEFAULT_TAR_LIMITS.allowAbsolutePaths,
  allowParentTraversal: overrides?.allowParentTraversal ?? DEFAULT_TAR_LIMITS.allowParentTraversal,
  allowSymlinks: overrides?.allowSymlinks ?? DEFAULT_TAR_LIMITS.allowSymlinks,
});

export class TarLimitsService extends Context.Service<TarLimitsService, TarLimits>()(
  "effect-tar/TarLimitsService",
) {
  static readonly Default: Layer.Layer<TarLimitsService> = Layer.succeed(
    TarLimitsService,
    DEFAULT_TAR_LIMITS,
  );

  static readonly layer = (overrides: Partial<TarLimits>): Layer.Layer<TarLimitsService> =>
    Layer.succeed(TarLimitsService, resolveLimits(overrides));
}

export const getLimits = (overrides?: Partial<TarLimits>): Effect.Effect<TarLimits> =>
  Effect.serviceOption(TarLimitsService).pipe(
    Effect.map((option) => {
      const base = Option.getOrElse(option, () => DEFAULT_TAR_LIMITS);
      if (overrides === undefined) {
        return base;
      }
      return {
        maxBytes: overrides.maxBytes ?? base.maxBytes,
        maxEntries: overrides.maxEntries ?? base.maxEntries,
        maxEntryBytes: overrides.maxEntryBytes ?? base.maxEntryBytes,
        maxTotalDecompressedBytes:
          overrides.maxTotalDecompressedBytes ?? base.maxTotalDecompressedBytes,
        maxInflationRatio: overrides.maxInflationRatio ?? base.maxInflationRatio,
        maxPathLength: overrides.maxPathLength ?? base.maxPathLength,
        allowAbsolutePaths: overrides.allowAbsolutePaths ?? base.allowAbsolutePaths,
        allowParentTraversal: overrides.allowParentTraversal ?? base.allowParentTraversal,
        allowSymlinks: overrides.allowSymlinks ?? base.allowSymlinks,
      };
    }),
  );

export const withLimits: {
  (
    overrides: Partial<TarLimits>,
  ): <A, E, R>(self: Effect.Effect<A, E, R>) => Effect.Effect<A, E, Exclude<R, TarLimitsService>>;
  <A, E, R>(
    self: Effect.Effect<A, E, R>,
    overrides: Partial<TarLimits>,
  ): Effect.Effect<A, E, Exclude<R, TarLimitsService>>;
} = Fn.dual(
  2,
  <A, E, R>(
    self: Effect.Effect<A, E, R>,
    overrides: Partial<TarLimits>,
  ): Effect.Effect<A, E, Exclude<R, TarLimitsService>> =>
    Effect.flatMap(getLimits(overrides), (limits) =>
      Effect.provideService(self, TarLimitsService, limits),
    ),
);

const checkNumericLimit = (
  limit: TarLimitName,
  actual: number,
  max: number,
): Effect.Effect<void, TarLimitError> =>
  actual > max
    ? Effect.fail(
        new TarLimitError({
          message: `Tar ${limit} limit exceeded: ${actual} > ${max}`,
          limit,
          actual,
          max,
        }),
      )
    : Effect.void;

export const checkMaxBytes = (
  actual: number,
  limits: TarLimits | number = DEFAULT_TAR_LIMITS,
): Effect.Effect<void, TarLimitError> =>
  checkNumericLimit("maxBytes", actual, typeof limits === "number" ? limits : limits.maxBytes);

export const checkMaxEntries = (
  actual: number,
  limits: TarLimits | number = DEFAULT_TAR_LIMITS,
): Effect.Effect<void, TarLimitError> =>
  checkNumericLimit("maxEntries", actual, typeof limits === "number" ? limits : limits.maxEntries);

export const checkMaxEntryBytes = (
  actual: number,
  limits: TarLimits | number = DEFAULT_TAR_LIMITS,
): Effect.Effect<void, TarLimitError> =>
  checkNumericLimit(
    "maxEntryBytes",
    actual,
    typeof limits === "number" ? limits : limits.maxEntryBytes,
  );

export const checkMaxTotalDecompressedBytes = (
  actual: number,
  limits: TarLimits | number = DEFAULT_TAR_LIMITS,
): Effect.Effect<void, TarLimitError> =>
  checkNumericLimit(
    "maxTotalDecompressedBytes",
    actual,
    typeof limits === "number" ? limits : limits.maxTotalDecompressedBytes,
  );

export const checkInflationRatio = (
  compressedSize: number,
  decompressedSize: number,
  limits: TarLimits | number = DEFAULT_TAR_LIMITS,
): Effect.Effect<void, TarLimitError> => {
  const max = typeof limits === "number" ? limits : limits.maxInflationRatio;
  if (compressedSize <= 0) {
    if (decompressedSize <= 0) {
      return Effect.void;
    }
    return checkNumericLimit("maxInflationRatio", Number.POSITIVE_INFINITY, max);
  }
  const ratio = decompressedSize / compressedSize;
  return checkNumericLimit("maxInflationRatio", ratio, max);
};

export const checkPathLength = (
  path: string,
  limits: TarLimits | number = DEFAULT_TAR_LIMITS,
): Effect.Effect<void, TarLimitError> =>
  checkNumericLimit(
    "maxPathLength",
    path.length,
    typeof limits === "number" ? limits : limits.maxPathLength,
  );

export const checkSymlinkAllowed = (
  path: string,
  limits: TarLimits = DEFAULT_TAR_LIMITS,
): Effect.Effect<void, TarPathError> =>
  limits.allowSymlinks
    ? Effect.void
    : Effect.fail(
        new TarPathError({
          message: `Symlink entry "${path}" is not allowed by TarLimits`,
          path,
          reason: "symlink-disallowed",
        }),
      );

const WINDOWS_DRIVE_RE = /^[A-Za-z]:/;

export const sanitizeTarPath = (
  rawPath: string,
  limits: TarLimits = DEFAULT_TAR_LIMITS,
): Effect.Effect<string, TarPathError> => {
  if (rawPath.includes("\0")) {
    return Effect.fail(
      new TarPathError({
        message: `Tar entry path contains NUL byte`,
        path: rawPath,
        reason: "nul-byte",
      }),
    );
  }

  if (rawPath.length === 0) {
    return Effect.fail(
      new TarPathError({
        message: "Tar entry path must not be empty",
        path: rawPath,
        reason: "empty-path",
      }),
    );
  }

  if (rawPath.length > limits.maxPathLength) {
    return Effect.fail(
      new TarPathError({
        message: `Tar entry path length ${rawPath.length} exceeds limit of ${limits.maxPathLength}`,
        path: rawPath,
        reason: "path-too-long",
      }),
    );
  }

  const normalizedSlashes = rawPath.replace(/\\/g, "/");
  const isAbsolute = normalizedSlashes.startsWith("/") || WINDOWS_DRIVE_RE.test(normalizedSlashes);

  if (isAbsolute && !limits.allowAbsolutePaths) {
    return Effect.fail(
      new TarPathError({
        message: `Absolute tar entry path "${rawPath}" is not allowed`,
        path: rawPath,
        reason: "absolute-path",
      }),
    );
  }

  const hadTrailingSlash = normalizedSlashes.length > 1 && normalizedSlashes.endsWith("/");
  const segments = normalizedSlashes.split("/");
  const cleaned: Array<string> = [];

  for (const segment of segments) {
    if (segment === "" || segment === ".") {
      continue;
    }
    if (segment === "..") {
      if (!limits.allowParentTraversal) {
        return Effect.fail(
          new TarPathError({
            message: `Parent directory traversal in tar entry path "${rawPath}" is not allowed`,
            path: rawPath,
            reason: "parent-traversal",
          }),
        );
      }
      cleaned.push(segment);
      continue;
    }
    cleaned.push(segment);
  }

  let result: string;
  if (isAbsolute && normalizedSlashes.startsWith("/")) {
    result = `/${cleaned.join("/")}`;
  } else {
    result = cleaned.join("/");
  }

  if (result.length === 0) {
    if (normalizedSlashes === "." || normalizedSlashes === "./") {
      return Effect.succeed(".");
    }
    return Effect.fail(
      new TarPathError({
        message: `Tar entry path "${rawPath}" resolves to empty path`,
        path: rawPath,
        reason: "empty-path",
      }),
    );
  }

  if (hadTrailingSlash && !result.endsWith("/")) {
    result = `${result}/`;
  }

  return Effect.succeed(result);
};
