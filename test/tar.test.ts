import { Effect, Exit } from "effect";
import { describe, expect, it } from "vitest";
import {
  createTar,
  createTarGz,
  gzipEncode,
  Header,
  Limits,
  readTar,
  readTarGz,
  TarLimitError,
  TarParseError,
  TarPathError,
} from "../src/index.js";

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

const buildRawBlock = (params: {
  name: string;
  typeflag: number;
  size: number;
  linkname?: string;
  signedChecksum?: boolean;
}): Uint8Array => {
  const block = new Uint8Array(512);
  block.set(textEncoder.encode(params.name).subarray(0, 100), 0);
  block.set(textEncoder.encode("0000644\0"), 100);
  block.set(textEncoder.encode("0000000\0"), 108);
  block.set(textEncoder.encode("0000000\0"), 116);
  block.set(textEncoder.encode(`${params.size.toString(8).padStart(11, "0")}\0`), 124);
  block.set(textEncoder.encode("00000000000\0"), 136);
  block.fill(0x20, 148, 156);
  block[156] = params.typeflag;
  if (params.linkname !== undefined) {
    block.set(textEncoder.encode(params.linkname).subarray(0, 100), 157);
  }
  block.set(textEncoder.encode("ustar\0"), 257);
  block.set(textEncoder.encode("00"), 263);

  const { unsigned, signed } = Header.computeChecksum(block, 0);
  const sum = params.signedChecksum ? signed : unsigned;
  const sumStr = sum.toString(8).padStart(6, "0");
  block.set(textEncoder.encode(sumStr), 148);
  block[154] = 0x00;
  block[155] = 0x20;
  return block;
};

describe("effect-tar core", () => {
  it("round-trips USTAR files, dirs, symlinks, hardlinks, metadata, empty and 512-byte boundary files", async () => {
    const exact512 = new Uint8Array(512);
    for (let i = 0; i < 512; i++) {
      exact512[i] = i & 0xff;
    }
    const over512 = new Uint8Array(513).fill(0x42);
    const mtime = new Date("2025-06-15T12:34:56.000Z");

    const archive = await Effect.runPromise(
      createTar([
        {
          path: "dir/",
          type: "directory",
          mode: 0o755,
          uid: 1000,
          gid: 1000,
          uname: "alice",
          gname: "staff",
          mtime,
        },
        {
          path: "dir/hello.txt",
          type: "file",
          data: "Hello USTAR!",
          mode: 0o640,
          uid: 1000,
          gid: 1000,
          uname: "alice",
          gname: "staff",
          mtime,
        },
        {
          path: "dir/empty.txt",
          type: "file",
          data: new Uint8Array(0),
          mode: 0o644,
          mtime,
        },
        {
          path: "dir/exact512.bin",
          type: "file",
          data: exact512,
          mode: 0o600,
          mtime,
        },
        {
          path: "dir/over512.bin",
          type: "file",
          data: over512,
          mtime,
        },
        {
          path: "dir/link-to-hello",
          type: "symlink",
          linkname: "hello.txt",
          mode: 0o777,
          mtime,
        },
        {
          path: "dir/hardlink-to-hello",
          type: "link",
          linkname: "dir/hello.txt",
          mtime,
        },
      ]),
    );

    // Must be multiple of 512 and end with two zero blocks
    expect(archive.byteLength % 512).toBe(0);
    expect(Header.isZeroBlock(archive, archive.byteLength - 1024)).toBe(true);
    expect(Header.isZeroBlock(archive, archive.byteLength - 512)).toBe(true);

    // Also test ArrayBuffer input
    const ab = new ArrayBuffer(archive.byteLength);
    new Uint8Array(ab).set(archive);
    const entries = await Effect.runPromise(readTar(ab));

    expect(entries).toHaveLength(7);

    expect(entries[0]!.path).toBe("dir/");
    expect(entries[0]!.type).toBe("directory");
    expect(entries[0]!.mode).toBe(0o755);
    expect(entries[0]!.uid).toBe(1000);
    expect(entries[0]!.gid).toBe(1000);
    expect(entries[0]!.uname).toBe("alice");
    expect(entries[0]!.gname).toBe("staff");
    expect(entries[0]!.mtime.getTime()).toBe(mtime.getTime());

    expect(entries[1]!.path).toBe("dir/hello.txt");
    expect(entries[1]!.type).toBe("file");
    expect(textDecoder.decode(entries[1]!.data)).toBe("Hello USTAR!");
    expect(entries[1]!.mode).toBe(0o640);

    expect(entries[2]!.path).toBe("dir/empty.txt");
    expect(entries[2]!.size).toBe(0);
    expect(entries[2]!.data.byteLength).toBe(0);

    expect(entries[3]!.path).toBe("dir/exact512.bin");
    expect(entries[3]!.size).toBe(512);
    expect(entries[3]!.data).toEqual(exact512);

    expect(entries[4]!.path).toBe("dir/over512.bin");
    expect(entries[4]!.size).toBe(513);
    expect(entries[4]!.data).toEqual(over512);

    expect(entries[5]!.path).toBe("dir/link-to-hello");
    expect(entries[5]!.type).toBe("symlink");
    expect(entries[5]!.linkname).toBe("hello.txt");

    expect(entries[6]!.path).toBe("dir/hardlink-to-hello");
    expect(entries[6]!.type).toBe("link");
    expect(entries[6]!.linkname).toBe("dir/hello.txt");
  });

  it("auto-emits and decodes PAX headers for long (>150 chars) and UTF-8 emoji/CJK paths", async () => {
    const longDir = "a/".repeat(40);
    const longPath = `${longDir}${"very-long-segment-".repeat(6)}file.txt`;
    expect(longPath.length).toBeGreaterThan(150);

    const unicodePath = "docs/🚀-日本語-中文-한국어/café.txt";
    const longLinkTarget = `${"nested/".repeat(25)}target-🚀.txt`;
    expect(longLinkTarget.length).toBeGreaterThan(150);

    const archive = await Effect.runPromise(
      createTar([
        { path: longPath, data: "long path content" },
        { path: unicodePath, data: "unicode content" },
        { path: "sym-long", type: "symlink", linkname: longLinkTarget },
      ]),
    );

    const entries = await Effect.runPromise(readTar(archive));
    expect(entries).toHaveLength(3);
    expect(entries[0]!.path).toBe(longPath);
    expect(textDecoder.decode(entries[0]!.data)).toBe("long path content");
    expect(entries[1]!.path).toBe(unicodePath);
    expect(textDecoder.decode(entries[1]!.data)).toBe("unicode content");
    expect(entries[2]!.path).toBe("sym-long");
    expect(entries[2]!.linkname).toBe(longLinkTarget);
  });

  it("supports PAX global (g) and per-file (x) extended headers with proper precedence", async () => {
    const archive = await Effect.runPromise(
      createTar(
        [
          {
            path: "first.txt",
            data: "one",
          },
          {
            path: "second.txt",
            data: "two",
            pax: {
              "EFFECT.author": "override-bob",
              "EFFECT.custom": "only-second",
            },
          },
        ],
        {
          globalPax: {
            "EFFECT.author": "global-alice",
            "EFFECT.repo": "effect-tar",
          },
        },
      ),
    );

    const entries = await Effect.runPromise(readTar(archive));
    expect(entries).toHaveLength(2);

    expect(entries[0]!.pax?.["EFFECT.author"]).toBe("global-alice");
    expect(entries[0]!.pax?.["EFFECT.repo"]).toBe("effect-tar");
    expect(entries[0]!.pax?.["EFFECT.custom"]).toBeUndefined();

    expect(entries[1]!.pax?.["EFFECT.author"]).toBe("override-bob");
    expect(entries[1]!.pax?.["EFFECT.repo"]).toBe("effect-tar");
    expect(entries[1]!.pax?.["EFFECT.custom"]).toBe("only-second");
  });

  it("decodes GNU longname (L) and longlink (K) headers", async () => {
    const longName = `${"gnu-dir/".repeat(22)}long-file-name.txt`;
    const longLink = `${"gnu-target/".repeat(20)}destination.txt`;

    const longNameBytes = textEncoder.encode(`${longName}\0`);
    const longLinkBytes = textEncoder.encode(`${longLink}\0`);

    const lHeader = buildRawBlock({
      name: "././@LongLink",
      typeflag: 0x4c, // 'L'
      size: longNameBytes.byteLength,
    });
    const lPayload = new Uint8Array(Header.paddedSize(longNameBytes.byteLength));
    lPayload.set(longNameBytes);

    const kHeader = buildRawBlock({
      name: "././@LongLink",
      typeflag: 0x4b, // 'K'
      size: longLinkBytes.byteLength,
    });
    const kPayload = new Uint8Array(Header.paddedSize(longLinkBytes.byteLength));
    kPayload.set(longLinkBytes);

    const entryHeader = buildRawBlock({
      name: "truncated",
      typeflag: 0x32, // '2' symlink
      size: 0,
      linkname: "truncated-link",
    });

    const eof = new Uint8Array(1024);
    const total =
      lHeader.byteLength +
      lPayload.byteLength +
      kHeader.byteLength +
      kPayload.byteLength +
      entryHeader.byteLength +
      eof.byteLength;
    const rawArchive = new Uint8Array(total);
    let offset = 0;
    for (const part of [lHeader, lPayload, kHeader, kPayload, entryHeader, eof]) {
      rawArchive.set(part, offset);
      offset += part.byteLength;
    }

    const entries = await Effect.runPromise(readTar(rawArchive));
    expect(entries).toHaveLength(1);
    expect(entries[0]!.path).toBe(longName);
    expect(entries[0]!.type).toBe("symlink");
    expect(entries[0]!.linkname).toBe(longLink);
  });

  it("supports GNU base-256 numeric encoding/decoding and legacy signed checksum fallback", async () => {
    const block = new Uint8Array(512);
    Header.writeTarNumber(block, 124, 12, 9_000_000_000); // > 8 GiB octal max
    const parsedLarge = await Effect.runPromise(Header.parseTarNumber(block, 124, 12, "size"));
    expect(parsedLarge).toBe(9_000_000_000);

    // Build a header with a high-bit byte in name and legacy signed checksum
    const signedBlock = new Uint8Array(512);
    signedBlock[0] = 0x61; // 'a'
    signedBlock[1] = 0x80; // high bit triggers difference between unsigned and signed sum
    signedBlock.set(textEncoder.encode("0000644\0"), 100);
    signedBlock.set(textEncoder.encode("0000000\0"), 108);
    signedBlock.set(textEncoder.encode("0000000\0"), 116);
    signedBlock.set(textEncoder.encode("00000000000\0"), 124);
    signedBlock.set(textEncoder.encode("00000000000\0"), 136);
    signedBlock.fill(0x20, 148, 156);
    signedBlock[156] = 0x30;
    const { unsigned, signed } = Header.computeChecksum(signedBlock, 0);
    expect(unsigned).not.toBe(signed);
    signedBlock.set(textEncoder.encode(signed.toString(8).padStart(6, "0")), 148);
    signedBlock[154] = 0x00;
    signedBlock[155] = 0x20;

    const decoded = await Effect.runPromise(Header.decodeRawHeader(signedBlock));
    expect(decoded.size).toBe(0);
  });

  it("round-trips .tar.gz archives", async () => {
    const payload = "effect-tar gzip round-trip ".repeat(100);
    const gz = await Effect.runPromise(
      createTarGz([
        { path: "readme.md", data: payload },
        { path: "sub/data.json", data: JSON.stringify({ ok: true }) },
      ]),
    );

    // Gzip magic bytes 0x1f 0x8b
    expect(gz[0]).toBe(0x1f);
    expect(gz[1]).toBe(0x8b);

    const entries = await Effect.runPromise(readTarGz(gz));
    expect(entries).toHaveLength(2);
    expect(entries[0]!.path).toBe("readme.md");
    expect(textDecoder.decode(entries[0]!.data)).toBe(payload);
    expect(entries[1]!.path).toBe("sub/data.json");
    expect(JSON.parse(textDecoder.decode(entries[1]!.data))).toEqual({ ok: true });
  });

  it("rejects corrupted checksum with TarParseError", async () => {
    const archive = await Effect.runPromise(createTar([{ path: "ok.txt", data: "hello" }]));
    const corrupted = archive.slice();
    corrupted[0] = corrupted[0]! ^ 0xff; // mutate name without updating checksum

    const exit = await Effect.runPromiseExit(readTar(corrupted));
    expect(Exit.isFailure(exit)).toBe(true);
    if (Exit.isFailure(exit)) {
      const err = exit.cause.reasons[0];
      expect(err?._tag).toBe("Fail");
      if (err?._tag === "Fail") {
        expect(err.error).toBeInstanceOf(TarParseError);
      }
    }
  });

  it("rejects Tar Slip paths (../evil, /etc/passwd, a/../../b, NUL) with TarPathError", async () => {
    const badPaths = ["../evil.txt", "/etc/passwd", "a/../../b.txt"];

    for (const badPath of badPaths) {
      const archive = await Effect.runPromise(createTar([{ path: badPath, data: "nope" }]));
      const result = await Effect.runPromise(Effect.result(readTar(archive)));
      expect(result._tag).toBe("Failure");
      if (result._tag === "Failure") {
        expect(result.failure).toBeInstanceOf(TarPathError);
      }
    }

    // Direct NUL byte test via sanitizeTarPath
    const nulResult = await Effect.runPromise(
      Effect.result(Limits.sanitizeTarPath("foo\0bar.txt")),
    );
    expect(nulResult._tag).toBe("Failure");
    if (nulResult._tag === "Failure") {
      expect(nulResult.failure).toBeInstanceOf(TarPathError);
      expect(nulResult.failure.reason).toBe("nul-byte");
    }
  });

  it("rejects symlinks when allowSymlinks is false", async () => {
    const archive = await Effect.runPromise(
      createTar([{ path: "sym", type: "symlink", linkname: "target.txt" }]),
    );

    const result = await Effect.runPromise(
      Effect.result(readTar(archive).pipe(Limits.withLimits({ allowSymlinks: false }))),
    );
    expect(result._tag).toBe("Failure");
    if (result._tag === "Failure") {
      expect(result.failure).toBeInstanceOf(TarPathError);
      expect((result.failure as TarPathError).reason).toBe("symlink-disallowed");
    }
  });

  it("aborts gzip bombs with TarLimitError (maxInflationRatio and maxTotalDecompressedBytes)", async () => {
    // 2 MiB of zeros compresses to ~2 KiB -> inflation ratio ~1000x
    const zeros = new Uint8Array(2 * 1024 * 1024);
    const bomb = await Effect.runPromise(gzipEncode(zeros));
    expect(bomb.byteLength).toBeLessThan(10_000);

    // Ratio limit triggered by default (100x)
    const ratioResult = await Effect.runPromise(Effect.result(readTarGz(bomb)));
    expect(ratioResult._tag).toBe("Failure");
    if (ratioResult._tag === "Failure") {
      expect(ratioResult.failure).toBeInstanceOf(TarLimitError);
      expect((ratioResult.failure as TarLimitError).limit).toBe("maxInflationRatio");
    }

    // Total decompressed bytes limit triggered when ratio is relaxed
    const sizeResult = await Effect.runPromise(
      Effect.result(
        readTarGz(bomb).pipe(
          Limits.withLimits({
            maxInflationRatio: 100_000,
            maxTotalDecompressedBytes: 512 * 1024,
          }),
        ),
      ),
    );
    expect(sizeResult._tag).toBe("Failure");
    if (sizeResult._tag === "Failure") {
      expect(sizeResult.failure).toBeInstanceOf(TarLimitError);
      expect((sizeResult.failure as TarLimitError).limit).toBe("maxTotalDecompressedBytes");
    }
  });

  it("respects TarLimitsService layer and withLimits overrides", async () => {
    const archive = await Effect.runPromise(
      createTar([
        { path: "1.txt", data: "a" },
        { path: "2.txt", data: "b" },
        { path: "3.txt", data: "c" },
      ]),
    );

    const viaLayer = await Effect.runPromise(
      Effect.result(
        readTar(archive).pipe(Effect.provide(Limits.TarLimitsService.layer({ maxEntries: 2 }))),
      ),
    );
    expect(viaLayer._tag).toBe("Failure");
    if (viaLayer._tag === "Failure") {
      expect(viaLayer.failure).toBeInstanceOf(TarLimitError);
      expect((viaLayer.failure as TarLimitError).limit).toBe("maxEntries");
    }

    const viaWithLimits = await Effect.runPromise(
      readTar(archive).pipe(Limits.withLimits({ maxEntries: 5 })),
    );
    expect(viaWithLimits).toHaveLength(3);
  });
});
