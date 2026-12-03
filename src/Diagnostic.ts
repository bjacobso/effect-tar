import { Data } from "effect";

export class TarParseError extends Data.TaggedError("TarParseError")<{
  readonly message: string;
  readonly offset?: number | undefined;
  readonly entryPath?: string | undefined;
  readonly cause?: unknown;
}> {}

export class TarCompressionError extends Data.TaggedError("TarCompressionError")<{
  readonly message: string;
  readonly cause?: unknown;
}> {}

export class TarLimitError extends Data.TaggedError("TarLimitError")<{
  readonly message: string;
  readonly limit: string;
  readonly actual: number;
  readonly max: number;
}> {}

export class TarPathError extends Data.TaggedError("TarPathError")<{
  readonly message: string;
  readonly path: string;
  readonly reason: string;
}> {}

export type TarError = TarParseError | TarCompressionError | TarLimitError | TarPathError;
