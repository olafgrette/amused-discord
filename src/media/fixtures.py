"""Generate deterministic local pictures and independent pixel expectations for Rust tests."""

import io
import random
import struct
import sys
import zlib
from PIL import Image, ImageCms, ImageOps, PngImagePlugin

case = sys.argv[1]
randomness = random.Random(1234)
fmt = "JPEG" if "jpeg" in case else "PNG"
size = (1650, 1100) if "large" in case else (30, 20)
mode = "RGB" if fmt == "JPEG" else "RGBA"
picture = Image.frombytes(mode, size, randomness.randbytes(size[0] * size[1] * len(mode)))


def save(image, fmt, **options):
    out = io.BytesIO()
    image.save(out, fmt, **options)
    return out.getvalue()


def chunk(kind, data):
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))


def jpeg_segment(code, data):
    return bytes((255, code)) + struct.pack(">H", len(data) + 2) + data


def swapped_profile():
    # Applying this profile changes the colors even though the output must omit it.
    profile = bytearray(ImageCms.ImageCmsProfile(ImageCms.createProfile("sRGB")).tobytes())
    tags = {bytes(profile[p:p + 4]): p + 4 for p in range(132, 132 + 12 * int.from_bytes(profile[128:132], "big"), 12)}
    red, blue = tags[b"rXYZ"], tags[b"bXYZ"]
    profile[red:red + 8], profile[blue:blue + 8] = profile[blue:blue + 8], profile[red:red + 8]
    return bytes(profile)


opts = {"quality": 95, "subsampling": 0, "progressive": "large" not in case} if fmt == "JPEG" else {}
exif = Image.Exif()
exif[34853] = {1: "N", 2: (52.0, 12.0, 44.0)}
exif[270] = "private fixture"
if "orient" in case:
    exif[274] = 6
data = save(picture, fmt, **opts)
if case.startswith("short-palette"):
    depth, entries = map(int, sys.argv[2:])
    size = (23, 17)
    indices = bytes((x + 5 * y) % entries for y in range(size[1]) for x in range(size[0]))
    palette = randomness.randbytes(3 * entries)
    alpha = bytes(i * 255 // (entries - 1) for i in range(entries))
    indexed = Image.frombytes("P", size, indices)
    # Force a genuine wide index raster, then remove only unused PLTE entries.
    indexed.putpalette(palette.ljust(3 * (1 << depth), b"\0"))
    exif[274] = 6
    data = save(indexed, "PNG", bits=depth, transparency=alpha, exif=exif)
    assert data[24] == depth
    if case.endswith("-expected"):
        indexed.putpalette(palette)
        rotated = indexed.transpose(Image.Transpose.ROTATE_270)
        data = save(rotated, "PNG", bits=depth, transparency=alpha)
    pos = data.index(b"PLTE") - 4
    old_length = int.from_bytes(data[pos:pos + 4], "big")
    data = data[:pos] + chunk(b"PLTE", palette) + data[pos + old_length + 12:]
elif case.startswith("indexed-"):
    name = case.removesuffix("-expected").removesuffix("-rgba-size")
    size = {
        "indexed-orient": (3, 1), "indexed-preview": (2048, 1280),
        "indexed-orient-inline": (1536, 1024), "indexed-orient-outbound": (3200, 2048),
        "indexed-orient-profile": (16, 12), "indexed-orient-preview": (2048, 1280),
    }[name]
    rng = random.Random(103)
    indexed = Image.frombytes("P", size, rng.randbytes(size[0] * size[1]))
    indexed.putpalette(rng.randbytes(3 * 256))
    alpha = bytes(range(256))
    if name.endswith("-preview"):
        options = {"exif": exif} if "orient" in name else {}
        data = save(indexed, "PNG", transparency=alpha, **options)
        if case.endswith("-expected"):
            rgba = ImageOps.exif_transpose(Image.open(io.BytesIO(data))).convert("RGBA")
            rgba = rgba.resize(tuple(map(int, sys.argv[2:])), Image.Resampling.LANCZOS)
            rgba.info.clear()
            data = save(rgba, "PNG")
    elif name == "indexed-orient-profile":
        profile = swapped_profile()
        data = save(indexed, "PNG", transparency=alpha, icc_profile=profile, exif=exif)
        if case.endswith("-expected"):
            oriented = ImageOps.exif_transpose(Image.open(io.BytesIO(data))).convert("RGBA")
            expected = ImageCms.profileToProfile(oriented.convert("RGB"), io.BytesIO(profile),
                                                 ImageCms.createProfile("sRGB"), outputMode="RGB")
            expected.putalpha(oriented.getchannel("A"))
            expected.info.clear()
            data = save(expected, "PNG")
    else:
        tags = PngImagePlugin.PngInfo()
        tags.add(b"gAMA", struct.pack(">I", 45455))
        tags.add(b"sRGB", b"\x00")
        tags.add(b"cICP", b"\x01\x0d\x00\x01")
        if case.endswith("-expected"):
            data = save(indexed.transpose(Image.Transpose.ROTATE_270), "PNG", transparency=alpha, pnginfo=tags)
        elif case.endswith("-rgba-size"):
            indexed.info["transparency"] = alpha
            rgba = indexed.convert("RGBA").transpose(Image.Transpose.ROTATE_270)
            data = struct.pack(">Q", len(save(rgba, "PNG", pnginfo=tags)))
        else:
            tags.add_text("parameters", "private rotation metadata")
            data = save(indexed, "PNG", transparency=alpha, pnginfo=tags, exif=exif) + b"private trailer"
elif case == "outbound-jpeg-orient":
    size = (4000, 3000)
    photo = Image.frombytes("RGB", size, random.Random(31).randbytes(size[0] * size[1] * 3))
    data = save(photo, "JPEG", quality=75, subsampling=2, exif=exif)
elif case.startswith("inline-photo-"):
    photo = Image.frombytes("RGB", (200, 150), random.Random(31).randbytes(200 * 150 * 3))
    photo = photo.resize((2000, 1500), Image.Resampling.BICUBIC)
    if "orient" in case:
        data = save(photo, "JPEG", quality=85, exif=exif)
    else:
        profile = ImageCms.ImageCmsProfile(ImageCms.createProfile("sRGB")).tobytes()
        data = save(photo, "JPEG", quality=85, icc_profile=profile)
elif case.startswith("cicp-"):
    coding = bytes([1, 13, 0, 1] if case != "cicp-hdr" else [9, 16, 0, 1])
    tag = chunk(b"cICP", coding)
    data = data[:33] + tag * (2 if case == "cicp-duplicate" else 1) + data[33:]
elif "keyed16" in case:
    # Only the low blue sample differs. Both reduce to the same 8-bit RGB.
    key = struct.pack(">3H", 0x1111, 0x2222, 0x3333)
    near = struct.pack(">3H", 0x1111, 0x2222, 0x3334)
    exif[274] = 6
    data = (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", 2, 1, 16, 2, 0, 0, 0))
            + chunk(b"tRNS", key) + chunk(b"eXIf", exif.tobytes()[6:])
            + chunk(b"IDAT", zlib.compress(b"\0" + key + near)) + chunk(b"IEND", b""))
    if "expected" in case:
        data = save(Image.frombytes("RGBA", (1, 2), bytes.fromhex("11223300112233ff")), "PNG")
elif "dirty" in case or "orient" in case:
    if fmt == "JPEG":
        data = data[:2] + jpeg_segment(0xE1, exif.tobytes()) + data[2:-2] + jpeg_segment(0xFE, b"private fixture") + data[-2:]
    else:
        text = PngImagePlugin.PngInfo()
        text.add_text("parameters", "private fixture")
        data = save(picture, "PNG", exif=exif, pnginfo=text)
    data += b"private trailer"
    if "expected" in case:
        image = Image.open(io.BytesIO(data))
        oriented = ImageOps.exif_transpose(image)
        oriented.info.clear()
        data = save(oriented.convert(mode), "PNG")
elif "profile" in case:
    profile = swapped_profile()
    data = save(picture, fmt, icc_profile=profile, **opts)
    if "expected" in case:
        image = Image.open(io.BytesIO(data))
        expected = ImageCms.profileToProfile(image.convert("RGB"), io.BytesIO(profile),
                                             ImageCms.createProfile("sRGB"), outputMode="RGB")
        if mode == "RGBA":
            expected.putalpha(image.getchannel("A"))
        expected.info.clear()
        data = save(expected, "PNG")
elif case == "apng":
    data = save(picture, "PNG", save_all=True, append_images=[picture.transpose(Image.Transpose.FLIP_TOP_BOTTOM)])
elif case == "jpeg-broken-scan":
    # Keep a complete marker envelope and remove part of the final scan.
    data = data[:-13] + data[-2:]
elif case == "png-extra-rows" or case == "png-short-zlib":
    pos = data.index(b"IDAT") - 4
    length = int.from_bytes(data[pos:pos + 4], "big")
    compressed = data[pos + 8:pos + 8 + length]
    rebuilt = zlib.compress(zlib.decompress(compressed) + b"\0") if case == "png-extra-rows" else compressed[:-1]
    data = data[:pos] + chunk(b"IDAT", rebuilt) + data[pos + 12 + length:]
elif case == "png-oversize":
    data = data[:8] + chunk(b"IHDR", struct.pack(">IIBBBBB", 4001, 4000, 8, 6, 0, 0, 0)) + data[33:]
elif case == "large-png-alpha-expected":
    # Compare every resized color channel and the alpha plane to Pillow's transform.
    delivered = int(sys.argv[2]), int(sys.argv[3])
    data = save(picture.resize(delivered, Image.Resampling.LANCZOS), "PNG")
sys.stdout.buffer.write(data)
