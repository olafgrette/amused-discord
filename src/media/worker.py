"""One image per isolated process. stdout carries only the result protocol."""

import ctypes as C
import io
import math
import re
import resource
import struct
import sys
import warnings
import zlib
from dataclasses import dataclass, field

def cap(resource_id, limit):
    inherited = resource.getrlimit(resource_id)
    resource.setrlimit(resource_id, tuple(limit if n == resource.RLIM_INFINITY else min(n, limit)
                                          for n in inherited))


cap(resource.RLIMIT_AS, 512 << 20)
cap(resource.RLIMIT_CPU, 10)
cap(resource.RLIMIT_CORE, 0)

from PIL import Image, ImageCms, PngImagePlugin

MAX_SOURCE, LIMIT, MAX_PIXELS = map(int, sys.argv[1:4])
Image.MAX_IMAGE_PIXELS = MAX_PIXELS
warnings.simplefilter("error")
PNG = b"\x89PNG\r\n\x1a\n"
JPEG = b"\xff\xd8"
JFIF = b"JFIF\0\x01\x01\x00\x00\x01\x00\x01\x00\x00"
ADOBE = b"Adobe\x00\x64\x00\x00\x00\x00"
ICC = b"ICC_PROFILE\0"
MAX_PROFILE = MAX_SOURCE


class TooLarge(Exception):
    pass


def require(ok):
    if not ok:
        raise ValueError("invalid image")


def dimensions(width, height):
    require(width and height)
    if width * height > MAX_PIXELS:
        raise TooLarge
    return width, height


@dataclass
class Parsed:
    format: str
    size: tuple = ()
    clean: bytes = b""
    first_idat: int = 0
    orientation: int = 1
    profile: bytes | None = None
    color: dict = field(default_factory=dict)


def orientation(data):
    require(data[:4] in (b"II*\x00", b"MM\x00*"))
    tags = Image.Exif()
    tags.load(data)
    value = tags.get(274, 1)
    require(value in range(1, 9))
    return value


def raw_png_length(size, bits, interlaced):
    # Count the filter byte and the byte-aligned samples of every Adam7 row.
    passes = ((0, 0, 8, 8), (4, 0, 8, 8), (0, 4, 4, 8), (2, 0, 4, 4),
              (0, 2, 2, 4), (1, 0, 2, 2), (0, 1, 1, 2)) if interlaced else ((0, 0, 1, 1),)
    total = 0
    for x, y, dx, dy in passes:
        width = max(0, (size[0] - x + dx - 1) // dx)
        height = max(0, (size[1] - y + dy - 1) // dy)
        if width:
            total += height * (1 + (width * bits + 7) // 8)
    return total


def png(source):
    result = Parsed("PNG")
    clean = bytearray(PNG)
    pos = len(PNG)
    seen = set()
    inflater = zlib.decompressobj()
    raw_size = 0
    palette = 0
    previous = None
    depths = {0: (1, 2, 4, 8, 16), 2: (8, 16), 3: (1, 2, 4, 8), 4: (8, 16), 6: (8, 16)}
    while pos + 12 <= len(source):
        length, kind = struct.unpack_from(">I4s", source, pos)
        end = pos + length + 12
        require(end <= len(source) and re.fullmatch(rb"[A-Za-z]{2}[A-Z][A-Za-z]", kind))
        data = memoryview(source)[pos + 8:end - 4]
        require(zlib.crc32(memoryview(source)[pos + 4:end - 4]) == struct.unpack_from(">I", source, end - 4)[0])
        if kind in (b"IHDR", b"PLTE", b"tRNS", b"eXIf", b"iCCP", b"gAMA", b"cHRM", b"sRGB", b"cICP"):
            require(kind not in seen)
        keep = True
        if kind == b"IHDR":
            require(not seen and length == 13)
            w, h, depth, color, compression, filters, interlace = struct.unpack(">IIBBBBB", data)
            result.size = dimensions(w, h)
            require(depth in depths.get(color, ()) and compression == filters == 0 and interlace <= 1)
            channels = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}[color]
            expected = raw_png_length(result.size, depth * channels, interlace)
        elif not result.size:
            raise ValueError("missing header")
        elif kind == b"PLTE":
            require(b"IDAT" not in seen and b"tRNS" not in seen and color in (2, 3, 6))
            require(0 < length <= 768 and length % 3 == 0)
            palette = length // 3
            require(color != 3 or palette <= 1 << depth)
            keep = color == 3  # Suggested truecolor palettes do not supply pixels.
        elif kind == b"tRNS":
            require(b"IDAT" not in seen and color in (0, 2, 3))
            if color == 3:
                require(0 < length <= palette)
            else:
                require(length == (2 if color == 0 else 6))
                require(all(v < 1 << depth for (v,) in struct.iter_unpack(">H", data)))
        elif kind == b"IDAT":
            require(color != 3 or palette)
            require(kind not in seen or previous == kind)
            if kind not in seen:
                result.first_idat = len(clean)
            # Pillow can stop after enough rows, even when the compressed stream
            # is unfinished or contains extra bytes. Verify its exact extent.
            while data:
                block = inflater.decompress(data, min(1 << 18, expected + 1 - raw_size))
                raw_size += len(block)
                require(raw_size <= expected and not inflater.unused_data)
                data = inflater.unconsumed_tail
        elif kind == b"IEND":
            require(length == 0 and inflater.eof and raw_size == expected and b"IDAT" in seen)
            clean.extend(source[pos:end])
            result.clean = bytes(clean)
            if b"cICP" in seen:
                # cICP has precedence over the fallback profiles. The accepted
                # tuple is sRGB. Use its widely supported tag on re-encoding.
                result.profile = None
                result.color = {b"sRGB": b"\0"}
            return result
        elif kind in (b"gAMA", b"cHRM", b"sRGB", b"iCCP", b"cICP"):
            require(b"IDAT" not in seen and b"PLTE" not in seen)
            if kind == b"cICP":
                require(data == b"\x01\x0d\x00\x01")  # BT.709 primaries, sRGB, identity matrix, full range
            elif kind == b"iCCP":
                require(b"sRGB" not in seen)
                name, sep, profile = bytes(data).partition(b"\0")
                require(1 <= len(name) <= 79 and sep and profile[:1] == b"\0")
                unpack = zlib.decompressobj()
                result.profile = unpack.decompress(profile[1:], MAX_PROFILE + 1)
                if len(result.profile) > MAX_PROFILE:
                    raise TooLarge
                require(unpack.eof and not unpack.unused_data and result.profile)
                keep = False
            else:
                if kind == b"sRGB":
                    require(length == 1 and data[0] <= 3 and b"iCCP" not in seen)
                elif kind == b"gAMA":
                    require(length == 4 and int.from_bytes(data, "big") > 0)
                else:
                    require(length == 32)
                    for x, y in struct.iter_unpack(">II", data):
                        require(x + y <= 100000 and y > 0)
                result.color[kind] = bytes(data)
        elif kind == b"eXIf":
            result.orientation = orientation(bytes(data))
            keep = False
        else:
            # Reject animation, unknown critical chunks and HDR transfer
            # functions the preview encoder cannot reproduce. Strip other metadata.
            require(kind[0] & 32 and kind not in (b"acTL", b"fcTL", b"fdAT", b"mDCV", b"cLLI"))
            keep = False
        if keep:
            clean.extend(memoryview(source)[pos:end])
        seen.add(kind)
        previous = kind
        pos = end
    raise ValueError("missing IEND")


# libjpeg normally recovers from malformed scan data. Pillow's load() does
# not expose those warnings. TurboJPEG's public ABI can treat them as errors.
turbo = C.CDLL("libturbojpeg.so.0")
point = C.c_void_p
integer = C.c_int
turbo.tjInitDecompress.restype = point
turbo.tjDestroy.argtypes = [point]
turbo.tjDecompressHeader3.argtypes = [point, point, C.c_ulong] + [C.POINTER(integer)] * 4
turbo.tjDecompress2.argtypes = [point, point, C.c_ulong, point] + [integer] * 5


def verify_jpeg(data, size):
    decoder = turbo.tjInitDecompress()
    if not decoder:
        raise MemoryError
    try:
        w, h, sampling, space = (integer() for _ in range(4))
        require(turbo.tjDecompressHeader3(decoder, data, len(data), C.byref(w), C.byref(h),
                                         C.byref(sampling), C.byref(space)) == 0)
        require(dimensions(w.value, h.value) == size)
        cmyk = space.value in (3, 4)  # TJCS_CMYK, TJCS_YCCK
        pitch = w.value * (4 if cmyk else 3)
        pixels = C.create_string_buffer(pitch * h.value)
        flags = 8192 | 32768  # TJFLAG_STOPONWARNING | TJFLAG_LIMITSCANS
        require(turbo.tjDecompress2(decoder, data, len(data), pixels, w.value, pitch, h.value,
                                    11 if cmyk else 0, flags) == 0)  # TJPF_CMYK or TJPF_RGB
    finally:
        turbo.tjDestroy(decoder)


def jpeg(source):
    result = Parsed("JPEG")
    clean = bytearray(JPEG)
    pos = len(JPEG)
    exif = False
    profile = {}
    part_count = 0
    profile_size = 0
    scan = False
    scans = 0
    markers = re.compile(rb"\xff+[^\xff]|\xff+$")
    while pos < len(source):
        if scan:
            # Skip stuffed FF bytes and restart markers inside entropy data.
            for match in markers.finditer(source, pos):
                code = source[match.end() - 1]
                if code and not 0xD0 <= code <= 0xD7:
                    clean.extend(memoryview(source)[pos:match.start()])
                    pos = match.start()
                    break
            else:
                raise ValueError("unfinished scan")
            scan = False
        marker = markers.match(source, pos)
        require(marker)
        start, pos = pos, marker.end()
        code = source[pos - 1]
        if code == 0xD9:
            require(result.size and scans and len(profile) == part_count)
            clean.extend(memoryview(source)[start:pos])
            result.clean = bytes(clean)
            if profile:
                result.profile = b"".join(profile[i] for i in range(1, part_count + 1))
                require(result.profile)
            verify_jpeg(result.clean, result.size)
            return result
        length = struct.unpack_from(">H", source, pos)[0]
        end = pos + length
        require(length >= 2 and end <= len(source))
        payload = source[pos + 2:end]
        if 0xE0 <= code <= 0xEF or code == 0xFE:
            if code == 0xE0 and payload.startswith(b"JFIF\0"):
                require(len(payload) >= 14)
                require(len(payload) == 14 + 3 * payload[12] * payload[13])
                clean.extend(source[start:pos] + b"\x00\x10" + JFIF)
            elif code == 0xEE and payload.startswith(b"Adobe"):
                require(len(payload) == 12 and payload[-1] <= 2)
                clean.extend(source[start:pos] + b"\x00\x0e" + ADOBE + payload[-1:])
            elif code == 0xE1 and payload.startswith(b"Exif\0\0"):
                require(not exif)
                result.orientation = orientation(payload[6:])
                exif = True
            elif code == 0xE2 and payload.startswith(ICC):
                require(len(payload) > 14)
                index, count = payload[12:14]
                require(1 <= index <= count and index not in profile and part_count in (0, count))
                profile_size += len(payload) - 14
                if profile_size > MAX_PROFILE:
                    raise TooLarge
                profile[index] = payload[14:]
                part_count = count
            elif code == 0xE2 and payload.startswith(b"MPF\0"):
                raise ValueError("multiple pictures")
        else:
            require(code in (0xC0, 0xC1, 0xC2, 0xC4, 0xDA, 0xDB, 0xDD))
            if code in (0xC0, 0xC1, 0xC2):
                depth, h, w, n = struct.unpack_from(">BHHB", payload)
                require(not result.size and depth == 8 and n in (1, 3, 4) and length == 8 + 3 * n)
                result.size = dimensions(w, h)
            elif code == 0xDA:
                require(result.size and payload and length == 6 + 2 * payload[0])
                scans += 1
                require(scans <= 100)
                scan = True
            elif code == 0xDD:
                require(length == 4)
            clean.extend(memoryview(source)[start:end])
        pos = end
    raise ValueError("missing end of image")


def parse(source):
    if source.startswith(PNG):
        parsed = png(source)
    else:
        require(source.startswith(JPEG))
        parsed = jpeg(source)
    image = Image.open(io.BytesIO(parsed.clean), formats=[parsed.format])
    require(image.size == parsed.size and getattr(image, "n_frames", 1) == 1)
    image.load()
    if image.mode == "P":
        require(image.getextrema()[1] < len(image.palette.palette) // 3)
    return parsed, image


# png_image is libpng 1.6's public simplified-read ABI (png.h).
class PngImage(C.Structure):
    _fields_ = [
        ("opaque", point), ("version", C.c_uint32),
        ("width", C.c_uint32), ("height", C.c_uint32),
        ("format", C.c_uint32), ("flags", C.c_uint32),
        ("colormap_entries", C.c_uint32), ("warning_or_error", C.c_uint32),
        ("message", C.c_char * 64),
    ]


libpng = C.CDLL("libpng16.so.16")
libpng.png_image_begin_read_from_memory.argtypes = [C.POINTER(PngImage), point, C.c_size_t]
libpng.png_image_finish_read.argtypes = [C.POINTER(PngImage), point, point, C.c_int32, point]
libpng.png_image_free.argtypes = [C.POINTER(PngImage)]
libpng.png_image_free.restype = None


def keyed_alpha(parsed):
    # libpng compares tRNS against source samples at their original precision.
    # Pillow has already reduced 16-bit RGB to 8 bits by the time convert() runs.
    desc = PngImage(version=1)
    ptr = C.byref(desc)
    try:
        require(libpng.png_image_begin_read_from_memory(ptr, parsed.clean, len(parsed.clean)))
        require(dimensions(desc.width, desc.height) == parsed.size)
        desc.format = 3  # PNG_FORMAT_RGBA, one byte per channel
        pixels = bytearray(desc.width * desc.height * 4)
        buf = (C.c_ubyte * len(pixels)).from_buffer(pixels)
        require(libpng.png_image_finish_read(ptr, None, buf, 0, None))
        return Image.frombytes("L", parsed.size, bytes(pixels[3::4]))
    finally:
        libpng.png_image_free(ptr)


def oriented(image, orientation):
    if orientation == 1:
        return image
    transpose = (Image.Transpose.FLIP_LEFT_RIGHT, Image.Transpose.ROTATE_180,
                 Image.Transpose.FLIP_TOP_BOTTOM, Image.Transpose.TRANSPOSE,
                 Image.Transpose.ROTATE_270, Image.Transpose.TRANSVERSE, Image.Transpose.ROTATE_90)
    return image.transpose(transpose[orientation - 2])


def display(parsed, image):
    if image.mode == "P" and "transparency" in image.info:
        image = image.convert("RGBA")  # Expand both the color and per-entry alpha tables.
    alpha = None
    if parsed.format == "PNG" and "transparency" in image.info:
        alpha = keyed_alpha(parsed)
    elif "A" in image.getbands():
        alpha = image.getchannel("A")
    if image.mode.startswith("I;16"):
        # Pillow clamps a direct 16-to-8 conversion. Scale the grayscale
        # samples before expanding them or applying an ICC transformation.
        image = image.convert("I").point(lambda x: x * (1 / 256)).convert("L")
    if parsed.profile is not None:
        mode = {"1": "L", "L": "L", "LA": "L", "CMYK": "CMYK"}.get(image.mode, "RGB")
        profile = ImageCms.ImageCmsProfile(io.BytesIO(parsed.profile))
        image = ImageCms.profileToProfile(image.convert(mode), profile, ImageCms.createProfile("sRGB"),
                                          renderingIntent=ImageCms.getDefaultIntent(profile), outputMode="RGB")
        parsed.color.clear()
    else:
        image = image.convert("RGB")
    if alpha is not None:
        image.putalpha(alpha)
    image.info.clear()
    return oriented(image, parsed.orientation)


class BoundedBuffer(io.BytesIO):
    def __init__(self, limit=LIMIT):
        super().__init__()
        self.limit = limit

    def write(self, data):
        if self.tell() + len(data) > self.limit:
            raise TooLarge
        return super().write(data)


def encode(image, fmt, color, quality=90, subsampling=0):
    out = BoundedBuffer()
    if fmt == "PNG":
        info = PngImagePlugin.PngInfo()
        for kind, data in color.items():
            info.add(kind, data)
        image.save(out, "PNG", pnginfo=info)
    else:
        image.save(out, "JPEG", quality=quality, subsampling=subsampling)
    return out.getvalue()


def rotated_indexed_png(parsed, image):
    rotated = oriented(image, parsed.orientation)
    rotated.info.clear()
    # Pillow may pad PLTE or shorten tRNS. Reserve their maximum framed size
    # while encoding indices, then restore the verified display chunks exactly.
    scratch = BoundedBuffer(LIMIT + 768 + 256 + 2 * 12)
    rotated.save(scratch, "PNG", bits=parsed.clean[24])
    encoded = png(scratch.getvalue())
    # Pillow can pack the same indices at a smaller depth when PLTE is short.
    # The final parse checks that the restored PLTE fits that depth.
    require(encoded.clean[25] == 3)
    out = BoundedBuffer()
    header_end = 33  # Eight-byte signature and the fixed-size IHDR chunk.
    out.write(memoryview(encoded.clean)[:header_end])
    out.write(memoryview(parsed.clean)[header_end:parsed.first_idat])
    out.write(memoryview(encoded.clean)[encoded.first_idat:])
    return validated_output(out.getvalue(), rotated.size)


def prepare(source):
    if len(source) > MAX_SOURCE:
        raise TooLarge
    parsed, image = parse(source)
    transform = parsed.orientation != 1 or parsed.profile is not None
    if not transform and len(parsed.clean) <= LIMIT:
        return parsed, False
    if image.mode == "P" and parsed.orientation != 1 and parsed.profile is None:
        try:
            return rotated_indexed_png(parsed, image)
        except TooLarge:
            pass
    image = display(parsed, image)
    # Preserve the decoded pixels of oriented/profiled pictures losslessly
    # when possible. A large JPEG preview stays JPEG; alpha always stays PNG.
    fmt = parsed.format
    if transform:
        try:
            data = encode(image, "PNG", parsed.color)
        except TooLarge:
            pass
        else:
            return validated_output(data, image.size)
        # A rotated 4:2:0 JPEG can grow past either byte limit at full chroma
        # resolution. Try bounded full-size encodings before reducing pixels.
        if fmt == "JPEG":
            for quality, subsampling in ((90, 0), (85, 2), (70, 2), (50, 2)):
                try:
                    data = encode(image, fmt, parsed.color, quality, subsampling)
                except TooLarge:
                    continue
                return validated_output(data, image.size)
    if LIMIT == MAX_SOURCE:
        raise TooLarge
    original = image.size
    scale = min(0.9, math.sqrt(LIMIT / len(parsed.clean)) * 0.88)
    while True:
        size = tuple(max(1, round(axis * scale)) for axis in original)
        resized = image.resize(size, Image.Resampling.LANCZOS)
        try:
            data = encode(resized, fmt, parsed.color)
        except TooLarge:
            if size == (1, 1):
                raise
            scale *= 0.7
        else:
            return validated_output(data, size)


def validated_output(data, size):
    checked, _ = parse(data)
    require(checked.size == size and checked.clean == data and len(data) <= LIMIT)
    return checked, True


def self_test():
    # Exercise the exact JPEG ABI, PNG codec and color transform used on calls.
    image = Image.new("RGB", (2, 3), (10, 20, 30))
    for fmt in ("PNG", "JPEG"):
        data = encode(image, fmt, {})
        require(prepare(data)[0].clean == data)
    bad_jpeg = data[:-2] + b"bad scan padding" + b"\xff\xd9"
    try:
        verify_jpeg(bad_jpeg, image.size)
    except ValueError:
        pass
    else:
        raise RuntimeError("JPEG decoder ignored a malformed scan")
    out = io.BytesIO()
    exif = Image.Exif()
    exif[274] = 6
    profile = ImageCms.ImageCmsProfile(ImageCms.createProfile("sRGB")).tobytes()
    image.save(out, "PNG", icc_profile=profile, exif=exif, transparency=(10, 20, 30))
    checked, transformed = prepare(out.getvalue())
    require(transformed and checked.size == (3, 2))
    alpha = Image.open(io.BytesIO(checked.clean)).getchannel("A")
    require(alpha.resize((1, 1), Image.Resampling.LANCZOS).getpixel((0, 0)) == 0)


if len(sys.argv) == 5 and sys.argv[4] == "check":
    self_test()
else:
    try:
        result, preview = prepare(sys.stdin.buffer.read(MAX_SOURCE + 1))
        sys.stdout.buffer.write(struct.pack(">BBIII", 1 if result.format == "PNG" else 2,
                                            preview, *result.size, len(result.clean)))
        sys.stdout.buffer.write(result.clean)
    except (TooLarge, MemoryError):
        sys.exit(3)
    except (ValueError, OSError, SyntaxError, struct.error, zlib.error,
            ImageCms.PyCMSError, Warning):
        sys.exit(2)
