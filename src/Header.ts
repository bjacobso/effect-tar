import { Effect } from "effect";
import { TarParseError } from "./Diagnostic.js";

export const TAR_BLOCK_SIZE = 512;
export const MAX_USTAR_OCTAL_SIZE = 0o77777777777; // 8 GiB - 1 (8589934591)
export const MAX_USTAR_OCTAL_ID = 0o7777777; // 2097151

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: false });

export type TarEntryType =
  | "file"
  | "directory"
  | "symlink"
  | "link"
  | "fifo"
  | "character-device"
  | "block-device";

export type RawTarHeaderType =
  | TarEntryType
  | "pax-header"
  | "pax-global-header"
  | "gnu-long-name"
  | "gnu-long-link";

export interface TarHeader {
  readonly path: string;
  readonly type: TarEntryType;
  readonly size: number;
  readonly mode: number;
  readonly uid: number;
  readonly gid: number;
  readonly mtime: Date;
  readonly uname: string;
  readonly gname: string;
  readonly linkname?: string | undefined;
  readonly devmajor?: number | undefined;
  readonly devminor?: number | undefined;
  readonly pax?: Readonly<Record<string, string>> | undefined;
}

export interface DecodedRawHeader {
  readonly path: string;
  readonly rawType: RawTarHeaderType;
  readonly size: number;
  readonly mode: number;
  readonly uid: number;
  readonly gid: number;
  readonly mtimeSeconds: number;
  readonly uname: string;
  readonly gname: string;
  readonly linkname: string;
  readonly devmajor: number;
  readonly devminor: number;
  readonly magic: string;
}

export interface EncodeHeaderInput {
  readonly path: string;
  readonly type?: TarEntryType | undefined;
  readonly size: number;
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

export const isZeroBlock = (block: Uint8Array, offset = 0): boolean => {
  const end = offset + TAR_BLOCK_SIZE;
  if (block.byteLength < end) {
    return false;
  }
  for (let i = offset; i < end; i++) {
    if (block[i] !== 0) {
      return false;
    }
  }
  return true;
};

export const paddedSize = (size: number): number => {
  const remainder = size % TAR_BLOCK_SIZE;
  return remainder === 0 ? size : size + (TAR_BLOCK_SIZE - remainder);
};

export const computeChecksum = (
  block: Uint8Array,
  offset = 0,
): { readonly unsigned: number; readonly signed: number } => {
  let unsigned = 0;
  let signed = 0;
  for (let i = 0; i < TAR_BLOCK_SIZE; i++) {
    const byte = i >= 148 && i < 156 ? 0x20 : block[offset + i]!;
    unsigned += byte;
    signed += byte < 128 ? byte : byte - 256;
  }
  return { unsigned, signed };
};

const readCString = (block: Uint8Array, offset: number, length: number): string => {
  let end = offset;
  const max = offset + length;
  while (end < max && block[end] !== 0) {
    end += 1;
  }
  if (end === offset) {
    return "";
  }
  return textDecoder.decode(block.subarray(offset, end));
};

const writeString = (block: Uint8Array, offset: number, length: number, value: string): void => {
  const encoded = textEncoder.encode(value);
  const count = Math.min(encoded.byteLength, length);
  block.set(encoded.subarray(0, count), offset);
};

const isAscii = (value: string): boolean => {
  for (let i = 0; i < value.length; i++) {
    if (value.charCodeAt(i) > 0x7f) {
      return false;
    }
  }
  return true;
};

export const parseTarNumber = (
  block: Uint8Array,
  offset: number,
  length: number,
  fieldName: string,
  headerOffset?: number,
): Effect.Effect<number, TarParseError> => {
  const first = block[offset]!;

  // GNU base-256 encoding (high bit set)
  if ((first & 0x80) !== 0) {
    const negative = (first & 0x40) !== 0;
    let value = BigInt(negative ? first - 0x100 : first & 0x7f);
    for (let i = 1; i < length; i++) {
      value = (value << 8n) | BigInt(block[offset + i]!);
    }
    const asNumber = Number(value);
    if (!Number.isSafeInteger(asNumber)) {
      return Effect.fail(
        new TarParseError({
          message: `Tar header field "${fieldName}" base-256 value exceeds safe integer range`,
          offset: headerOffset,
        }),
      );
    }
    return Effect.succeed(asNumber);
  }

  // Standard octal encoding
  let start = offset;
  let end = offset + length;
  while (start < end && (block[start] === 0x20 || block[start] === 0x00)) {
    start += 1;
  }
  while (end > start && (block[end - 1] === 0x20 || block[end - 1] === 0x00)) {
    end -= 1;
  }

  if (start >= end) {
    return Effect.succeed(0);
  }

  let result = 0;
  for (let i = start; i < end; i++) {
    const byte = block[i]!;
    if (byte === 0x00 || byte === 0x20) {
      break;
    }
    if (byte < 0x30 || byte > 0x37) {
      return Effect.fail(
        new TarParseError({
          message: `Invalid octal digit in tar header field "${fieldName}"`,
          offset: headerOffset,
        }),
      );
    }
    result = result * 8 + (byte - 0x30);
  }

  return Effect.succeed(result);
};

export const writeTarNumber = (
  block: Uint8Array,
  offset: number,
  length: number,
  value: number,
): void => {
  const maxOctalDigits = length - 1;
  const maxOctal = Math.pow(8, maxOctalDigits) - 1;

  if (value >= 0 && Number.isInteger(value) && value <= maxOctal) {
    const oct = value.toString(8).padStart(maxOctalDigits, "0");
    for (let i = 0; i < maxOctalDigits; i++) {
      block[offset + i] = oct.charCodeAt(i);
    }
    block[offset + maxOctalDigits] = 0x00;
    return;
  }

  // GNU base-256 encoding
  let v = BigInt(Math.trunc(value));
  const negative = v < 0n;
  if (negative) {
    const mask = (1n << BigInt(length * 8)) - 1n;
    v = (v + (mask + 1n)) & mask;
  }
  for (let i = length - 1; i >= 0; i--) {
    block[offset + i] = Number(v & 0xffn);
    v >>= 8n;
  }
  block[offset] = negative ? block[offset]! | 0xc0 : block[offset]! | 0x80;
};

const typeflagToRawType = (
  flag: number,
  path: string,
  headerOffset?: number,
): Effect.Effect<RawTarHeaderType, TarParseError> => {
  switch (flag) {
    case 0x00:
    case 0x30: // '0'
    case 0x37: // '7' contiguous file
      return Effect.succeed(path.endsWith("/") ? "directory" : "file");
    case 0x31: // '1'
      return Effect.succeed("link");
    case 0x32: // '2'
      return Effect.succeed("symlink");
    case 0x33: // '3'
      return Effect.succeed("character-device");
    case 0x34: // '4'
      return Effect.succeed("block-device");
    case 0x35: // '5'
      return Effect.succeed("directory");
    case 0x36: // '6'
      return Effect.succeed("fifo");
    case 0x78: // 'x'
      return Effect.succeed("pax-header");
    case 0x67: // 'g'
      return Effect.succeed("pax-global-header");
    case 0x4c: // 'L'
      return Effect.succeed("gnu-long-name");
    case 0x4b: // 'K'
      return Effect.succeed("gnu-long-link");
    default:
      return Effect.fail(
        new TarParseError({
          message: `Unsupported tar typeflag 0x${flag.toString(16).padStart(2, "0")}`,
          offset: headerOffset,
          entryPath: path,
        }),
      );
  }
};

const entryTypeToFlag = (type: RawTarHeaderType): number => {
  switch (type) {
    case "file":
      return 0x30; // '0'
    case "link":
      return 0x31; // '1'
    case "symlink":
      return 0x32; // '2'
    case "character-device":
      return 0x33; // '3'
    case "block-device":
      return 0x34; // '4'
    case "directory":
      return 0x35; // '5'
    case "fifo":
      return 0x36; // '6'
    case "pax-header":
      return 0x78; // 'x'
    case "pax-global-header":
      return 0x67; // 'g'
    case "gnu-long-name":
      return 0x4c; // 'L'
    case "gnu-long-link":
      return 0x4b; // 'K'
  }
};

export const decodeRawHeader = (
  block: Uint8Array,
  headerOffset = 0,
): Effect.Effect<DecodedRawHeader, TarParseError> =>
  Effect.gen(function* () {
    if (block.byteLength < TAR_BLOCK_SIZE) {
      return yield* Effect.fail(
        new TarParseError({
          message: `Truncated tar header: expected ${TAR_BLOCK_SIZE} bytes, got ${block.byteLength}`,
          offset: headerOffset,
        }),
      );
    }

    const storedChecksum = yield* parseTarNumber(block, 148, 8, "chksum", headerOffset);
    const { unsigned, signed } = computeChecksum(block, 0);
    if (storedChecksum !== unsigned && storedChecksum !== signed) {
      return yield* Effect.fail(
        new TarParseError({
          message: `Invalid tar header checksum: expected ${unsigned} (or signed ${signed}), got ${storedChecksum}`,
          offset: headerOffset,
        }),
      );
    }

    const rawName = readCString(block, 0, 100);
    const mode = yield* parseTarNumber(block, 100, 8, "mode", headerOffset);
    const uid = yield* parseTarNumber(block, 108, 8, "uid", headerOffset);
    const gid = yield* parseTarNumber(block, 116, 8, "gid", headerOffset);
    const size = yield* parseTarNumber(block, 124, 12, "size", headerOffset);
    if (size < 0) {
      return yield* Effect.fail(
        new TarParseError({
          message: `Negative tar entry size: ${size}`,
          offset: headerOffset,
          entryPath: rawName,
        }),
      );
    }
    const mtimeSeconds = yield* parseTarNumber(block, 136, 12, "mtime", headerOffset);
    const typeflag = block[156]!;
    const linkname = readCString(block, 157, 100);
    const magic = readCString(block, 257, 6);
    const uname = readCString(block, 265, 32);
    const gname = readCString(block, 297, 32);
    const devmajor = yield* parseTarNumber(block, 329, 8, "devmajor", headerOffset);
    const devminor = yield* parseTarNumber(block, 337, 8, "devminor", headerOffset);
    const prefix = magic === "ustar" ? readCString(block, 345, 155) : "";

    const path = prefix.length > 0 ? `${prefix}/${rawName}` : rawName;
    const rawType = yield* typeflagToRawType(typeflag, path, headerOffset);

    return {
      path,
      rawType,
      size,
      mode,
      uid,
      gid,
      mtimeSeconds,
      uname,
      gname,
      linkname,
      devmajor,
      devminor,
      magic,
    };
  });

export const encodePaxRecords = (records: Readonly<Record<string, string>>): Uint8Array => {
  const chunks: Array<Uint8Array> = [];
  let total = 0;

  for (const [key, value] of Object.entries(records)) {
    const body = textEncoder.encode(` ${key}=${value}\n`);
    let len = body.byteLength + 1;
    for (;;) {
      const digits = String(len).length;
      const nextLen = digits + body.byteLength;
      if (nextLen === len) {
        break;
      }
      len = nextLen;
    }
    const prefix = textEncoder.encode(String(len));
    const record = new Uint8Array(len);
    record.set(prefix, 0);
    record.set(body, prefix.byteLength);
    chunks.push(record);
    total += record.byteLength;
  }

  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
};

export const decodePaxRecords = (
  bytes: Uint8Array,
  headerOffset?: number,
): Effect.Effect<Record<string, string>, TarParseError> =>
  Effect.suspend(() => {
    const records: Record<string, string> = {};
    let pos = 0;

    while (pos < bytes.byteLength) {
      // Find space terminating length
      let spaceIdx = pos;
      while (spaceIdx < bytes.byteLength && bytes[spaceIdx] !== 0x20) {
        spaceIdx += 1;
      }
      if (spaceIdx === pos || spaceIdx >= bytes.byteLength) {
        return Effect.fail(
          new TarParseError({
            message: "Malformed PAX extended header: missing record length separator",
            offset: headerOffset,
          }),
        );
      }

      const lenStr = textDecoder.decode(bytes.subarray(pos, spaceIdx));
      if (!/^\d+$/.test(lenStr)) {
        return Effect.fail(
          new TarParseError({
            message: `Malformed PAX extended header: invalid record length "${lenStr}"`,
            offset: headerOffset,
          }),
        );
      }
      const recordLen = Number.parseInt(lenStr, 10);
      if (!Number.isSafeInteger(recordLen) || recordLen <= spaceIdx - pos + 1) {
        return Effect.fail(
          new TarParseError({
            message: `Malformed PAX extended header: record length ${recordLen} is too small`,
            offset: headerOffset,
          }),
        );
      }
      const recordEnd = pos + recordLen;
      if (recordEnd > bytes.byteLength) {
        return Effect.fail(
          new TarParseError({
            message: `Truncated PAX extended header record: expected ${recordLen} bytes`,
            offset: headerOffset,
          }),
        );
      }
      if (bytes[recordEnd - 1] !== 0x0a) {
        return Effect.fail(
          new TarParseError({
            message: "Malformed PAX extended header: record missing trailing newline",
            offset: headerOffset,
          }),
        );
      }

      const content = bytes.subarray(spaceIdx + 1, recordEnd - 1);
      const eqIdx = content.indexOf(0x3d); // '='
      if (eqIdx <= 0) {
        return Effect.fail(
          new TarParseError({
            message: "Malformed PAX extended header: missing '=' in key=value record",
            offset: headerOffset,
          }),
        );
      }

      const key = textDecoder.decode(content.subarray(0, eqIdx));
      const value = textDecoder.decode(content.subarray(eqIdx + 1));
      records[key] = value;
      pos = recordEnd;
    }

    return Effect.succeed(records);
  });

export const applyMetadataOverrides = (
  raw: DecodedRawHeader,
  paxGlobal: Readonly<Record<string, string>>,
  paxLocal: Readonly<Record<string, string>>,
  gnuLongName: string | undefined,
  gnuLongLink: string | undefined,
  headerOffset?: number,
): Effect.Effect<TarHeader, TarParseError> =>
  Effect.gen(function* () {
    const mergedPax: Record<string, string> = { ...paxGlobal, ...paxLocal };
    const hasPax = Object.keys(mergedPax).length > 0;

    let path = raw.path;
    if (gnuLongName !== undefined) {
      path = gnuLongName;
    }
    if (mergedPax["path"] !== undefined) {
      path = mergedPax["path"];
    }

    let linkname = raw.linkname;
    if (gnuLongLink !== undefined) {
      linkname = gnuLongLink;
    }
    if (mergedPax["linkpath"] !== undefined) {
      linkname = mergedPax["linkpath"];
    }

    let size = raw.size;
    if (mergedPax["size"] !== undefined) {
      const parsedSize = Number(mergedPax["size"]);
      if (!Number.isSafeInteger(parsedSize) || parsedSize < 0) {
        return yield* Effect.fail(
          new TarParseError({
            message: `Invalid PAX size value "${mergedPax["size"]}"`,
            offset: headerOffset,
            entryPath: path,
          }),
        );
      }
      size = parsedSize;
    }

    let uid = raw.uid;
    if (mergedPax["uid"] !== undefined) {
      const parsedUid = Number(mergedPax["uid"]);
      if (Number.isSafeInteger(parsedUid)) {
        uid = parsedUid;
      }
    }

    let gid = raw.gid;
    if (mergedPax["gid"] !== undefined) {
      const parsedGid = Number(mergedPax["gid"]);
      if (Number.isSafeInteger(parsedGid)) {
        gid = parsedGid;
      }
    }

    const uname = mergedPax["uname"] ?? raw.uname;
    const gname = mergedPax["gname"] ?? raw.gname;

    let mtimeMs = raw.mtimeSeconds * 1000;
    if (mergedPax["mtime"] !== undefined) {
      const parsedMtime = Number(mergedPax["mtime"]);
      if (Number.isFinite(parsedMtime)) {
        mtimeMs = Math.round(parsedMtime * 1000);
      }
    }

    const type: TarEntryType =
      raw.rawType === "pax-header" ||
      raw.rawType === "pax-global-header" ||
      raw.rawType === "gnu-long-name" ||
      raw.rawType === "gnu-long-link"
        ? "file"
        : raw.rawType;

    return {
      path,
      type,
      size,
      mode: raw.mode,
      uid,
      gid,
      mtime: new Date(mtimeMs),
      uname,
      gname,
      ...(linkname.length > 0 ? { linkname } : {}),
      ...(raw.devmajor !== 0 ? { devmajor: raw.devmajor } : {}),
      ...(raw.devminor !== 0 ? { devminor: raw.devminor } : {}),
      ...(hasPax ? { pax: mergedPax } : {}),
    };
  });

const encodeSingleUstarBlock = (params: {
  readonly name: string;
  readonly prefix: string;
  readonly type: RawTarHeaderType;
  readonly size: number;
  readonly mode: number;
  readonly uid: number;
  readonly gid: number;
  readonly mtimeSeconds: number;
  readonly uname: string;
  readonly gname: string;
  readonly linkname: string;
  readonly devmajor: number;
  readonly devminor: number;
}): Uint8Array => {
  const block = new Uint8Array(TAR_BLOCK_SIZE);

  writeString(block, 0, 100, params.name);
  writeTarNumber(block, 100, 8, params.mode & 0o7777);
  writeTarNumber(block, 108, 8, params.uid);
  writeTarNumber(block, 116, 8, params.gid);
  writeTarNumber(block, 124, 12, params.size);
  writeTarNumber(block, 136, 12, Math.trunc(params.mtimeSeconds));

  // Fill checksum field with spaces prior to calculation
  block.fill(0x20, 148, 156);

  block[156] = entryTypeToFlag(params.type);
  writeString(block, 157, 100, params.linkname);

  // USTAR magic ("ustar\0") + version ("00")
  writeString(block, 257, 6, "ustar");
  block[262] = 0x00;
  block[263] = 0x30; // '0'
  block[264] = 0x30; // '0'

  writeString(block, 265, 32, params.uname);
  writeString(block, 297, 32, params.gname);
  writeTarNumber(block, 329, 8, params.devmajor);
  writeTarNumber(block, 337, 8, params.devminor);
  if (params.prefix.length > 0) {
    writeString(block, 345, 155, params.prefix);
  }

  const { unsigned } = computeChecksum(block, 0);
  const checksumStr = unsigned.toString(8).padStart(6, "0");
  for (let i = 0; i < 6; i++) {
    block[148 + i] = checksumStr.charCodeAt(i);
  }
  block[154] = 0x00;
  block[155] = 0x20;

  return block;
};

const truncateAscii = (value: string, maxBytes: number): string => {
  const encoded = textEncoder.encode(value);
  if (encoded.byteLength <= maxBytes) {
    return value;
  }
  return textDecoder.decode(encoded.subarray(0, maxBytes));
};

export const encodeHeaderBlocks = (input: EncodeHeaderInput): Uint8Array => {
  const type: TarEntryType = input.type ?? "file";
  const defaultMode = type === "directory" ? 0o755 : type === "symlink" ? 0o777 : 0o644;
  const mode = input.mode ?? defaultMode;
  const uid = input.uid ?? 0;
  const gid = input.gid ?? 0;
  const mtimeMs =
    input.mtime instanceof Date
      ? input.mtime.getTime()
      : typeof input.mtime === "number"
        ? input.mtime
        : 0;
  const mtimeSeconds = Math.floor(mtimeMs / 1000);
  const uname = input.uname ?? "";
  const gname = input.gname ?? "";
  const linkname = input.linkname ?? "";
  const devmajor = input.devmajor ?? 0;
  const devminor = input.devminor ?? 0;
  const size = type === "file" ? input.size : 0;

  const paxRecords: Record<string, string> = input.pax !== undefined ? { ...input.pax } : {};

  const pathBytes = textEncoder.encode(input.path);
  if (pathBytes.byteLength > 100 || !isAscii(input.path)) {
    paxRecords["path"] = input.path;
  }

  const linkBytes = textEncoder.encode(linkname);
  if (linkBytes.byteLength > 100 || !isAscii(linkname)) {
    paxRecords["linkpath"] = linkname;
  }

  if (size > MAX_USTAR_OCTAL_SIZE) {
    paxRecords["size"] = String(size);
  }

  if (uid > MAX_USTAR_OCTAL_ID || uid < 0) {
    paxRecords["uid"] = String(uid);
  }

  if (gid > MAX_USTAR_OCTAL_ID || gid < 0) {
    paxRecords["gid"] = String(gid);
  }

  if (textEncoder.encode(uname).byteLength > 32 || !isAscii(uname)) {
    paxRecords["uname"] = uname;
  }

  if (textEncoder.encode(gname).byteLength > 32 || !isAscii(gname)) {
    paxRecords["gname"] = gname;
  }

  const ustarBlock = encodeSingleUstarBlock({
    name: truncateAscii(input.path, 100),
    prefix: "",
    type,
    size: size > MAX_USTAR_OCTAL_SIZE ? 0 : size,
    mode,
    uid: uid > MAX_USTAR_OCTAL_ID || uid < 0 ? 0 : uid,
    gid: gid > MAX_USTAR_OCTAL_ID || gid < 0 ? 0 : gid,
    mtimeSeconds,
    uname: truncateAscii(uname, 32),
    gname: truncateAscii(gname, 32),
    linkname: truncateAscii(linkname, 100),
    devmajor,
    devminor,
  });

  if (Object.keys(paxRecords).length === 0) {
    return ustarBlock;
  }

  const paxData = encodePaxRecords(paxRecords);
  const paxPaddedLen = paddedSize(paxData.byteLength);
  const paxHeaderBlock = encodeSingleUstarBlock({
    name: truncateAscii(`PaxHeaders.0/${input.path}`, 100),
    prefix: "",
    type: "pax-header",
    size: paxData.byteLength,
    mode: 0o644,
    uid: 0,
    gid: 0,
    mtimeSeconds,
    uname: "",
    gname: "",
    linkname: "",
    devmajor: 0,
    devminor: 0,
  });

  const combined = new Uint8Array(TAR_BLOCK_SIZE + paxPaddedLen + TAR_BLOCK_SIZE);
  combined.set(paxHeaderBlock, 0);
  combined.set(paxData, TAR_BLOCK_SIZE);
  combined.set(ustarBlock, TAR_BLOCK_SIZE + paxPaddedLen);
  return combined;
};

export const encodePaxGlobalHeaderBlocks = (
  records: Readonly<Record<string, string>>,
): Uint8Array => {
  const paxData = encodePaxRecords(records);
  const paxPaddedLen = paddedSize(paxData.byteLength);
  const paxHeaderBlock = encodeSingleUstarBlock({
    name: "pax_global_header",
    prefix: "",
    type: "pax-global-header",
    size: paxData.byteLength,
    mode: 0o644,
    uid: 0,
    gid: 0,
    mtimeSeconds: 0,
    uname: "",
    gname: "",
    linkname: "",
    devmajor: 0,
    devminor: 0,
  });

  const out = new Uint8Array(TAR_BLOCK_SIZE + paxPaddedLen);
  out.set(paxHeaderBlock, 0);
  out.set(paxData, TAR_BLOCK_SIZE);
  return out;
};
