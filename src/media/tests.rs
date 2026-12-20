use super::*;

pub(crate) fn fixture(name: &str, args: &[u32]) -> Vec<u8> {
    let output = std::process::Command::new("/usr/bin/python3")
        .args(["-I", "-B", "-c", include_str!("fixtures.py"), name])
        .args(args.iter().map(u32::to_string))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

#[tokio::test]
async fn runtime_exercises_both_codecs_and_color_management() {
    check_runtime().await.unwrap();
}

#[tokio::test]
async fn timeout_and_cancellation_reap_a_stalled_child_before_releasing_the_slot() {
    static SLOT: Semaphore = Semaphore::const_new(1);
    for cancel in [false, true] {
        let permit = SLOT.acquire().await.unwrap();
        let child = Command::new("/usr/bin/python3")
            .args(["-I", "-c", "import time; time.sleep(30)"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let proc = format!("/proc/{}", child.id().unwrap());
        let timeout = if cancel {
            DEADLINE
        } else {
            Duration::from_millis(50)
        };
        let reply = supervise(child, permit, vec![], Instant::now() + timeout);
        if cancel {
            drop(reply);
        } else {
            assert_eq!(reply.await.unwrap().unwrap_err(), ImageError::WorkerFailed);
        }
        let _slot = tokio::time::timeout(Duration::from_secs(2), SLOT.acquire())
            .await
            .unwrap()
            .unwrap();
        assert!(!std::path::Path::new(&proc).exists());
    }
}

#[tokio::test]
async fn clean_images_and_dirty_display_streams_are_byte_identical() {
    for (name, mime) in [("png", "image/png"), ("jpeg", "image/jpeg")] {
        let clean = fixture(name, &[]);
        for input in [clean.clone(), fixture(&format!("{name}-dirty"), &[])] {
            let image = prepare(input).await.unwrap();
            assert_eq!(image.bytes, clean);
            assert_eq!(image.mime, mime);
            assert_eq!((image.width, image.height), (30, 20));
        }
    }
}

#[tokio::test]
async fn preserves_standard_srgb_cicp_and_legal_jpeg_marker_fill() {
    let png = fixture("cicp-srgb", &[]);
    let mut jpeg = fixture("jpeg", &[]);
    jpeg.insert(2, 0xff); // Fill before the JFIF marker.
    jpeg.insert(jpeg.len() - 2, 0xff); // Fill before EOI.
    for clean in [png, jpeg] {
        let mut input = clean.clone();
        input.extend_from_slice(b"private trailer");
        let image = prepare(input).await.unwrap();
        assert_eq!(image.bytes, clean);
    }
    for name in ["cicp-hdr", "cicp-duplicate"] {
        assert_eq!(
            prepare(fixture(name, &[])).await.unwrap_err(),
            ImageError::Unsupported
        );
    }
}

#[tokio::test]
async fn indexed_png_transforms_keep_every_palette_color_and_opacity() {
    for (name, size) in [
        ("indexed-orient", (1, 3)),
        ("indexed-orient-profile", (12, 16)),
    ] {
        let image = prepare(fixture(name, &[])).await.unwrap();
        assert_eq!(image.mime, "image/png");
        assert_eq!((image.width, image.height), size);
        assert_eq!(image.bytes, fixture(&format!("{name}-expected"), &[]));
    }
}

#[tokio::test]
async fn rotates_indexed_pngs_with_fewer_palette_entries_than_the_bit_depth_allows() {
    for (depth, entries) in [(8, 16), (8, 4), (8, 2), (4, 4), (2, 2)] {
        let source = fixture("short-palette", &[depth, entries]);
        let rotated = prepare(source).await.unwrap();
        assert_eq!(rotated.mime, "image/png");
        assert_eq!((rotated.width, rotated.height), (17, 23));
        assert_eq!(
            rotated.bytes,
            fixture("short-palette-expected", &[depth, entries])
        );
    }
}

#[tokio::test]
async fn rotates_indexed_png_at_full_resolution_when_rgba_would_exceed_the_limit() {
    let source = fixture("indexed-orient-avatar", &[]);
    let reference = fixture("indexed-orient-avatar-expected", &[]);
    let rgba_size = fixture("indexed-orient-avatar-rgba-size", &[]);
    assert!(source.len() <= MAX_SOURCE_BYTES && reference.len() <= MAX_SOURCE_BYTES);
    assert!(u64::from_be_bytes(rgba_size.try_into().unwrap()) > MAX_SOURCE_BYTES as u64);
    let image = prepare(source).await.unwrap();
    assert_eq!((image.width, image.height), (2048, 3200));
    assert_eq!(image.mime, "image/png");
    // The independent indexed reference has the original PLTE and tRNS,
    // rotated indices and only the permitted color tags.
    assert!(image.bytes == reference);
}

#[tokio::test]
async fn rejects_png_when_color_conversion_exceeds_the_output_limit() {
    let source = fixture("indexed-orient-avatar-profile", &[]);
    assert!(source.len() <= MAX_SOURCE_BYTES);
    assert_eq!(prepare(source).await.unwrap_err(), ImageError::TooLarge);
}

#[tokio::test]
async fn transformed_jpeg_keeps_full_dimensions_when_the_encoding_fits() {
    let source = fixture("avatar-jpeg-orient", &[]);
    assert!(source.len() <= MAX_SOURCE_BYTES);
    let image = prepare(source).await.unwrap();
    assert!(image.bytes.len() <= MAX_SOURCE_BYTES);
    assert_eq!(image.mime, "image/jpeg");
    assert_eq!((image.width, image.height), (3000, 4000));
    let checked = prepare(image.bytes.clone()).await.unwrap();
    assert!(checked.bytes == image.bytes);
}

#[tokio::test]
async fn applies_exif_orientation_and_icc_without_disclosing_them() {
    for source in ["png-orient", "jpeg-orient", "png-profile", "jpeg-profile"] {
        let image = prepare(fixture(source, &[])).await.unwrap();
        assert_eq!(image.mime, "image/png");
        let expected_size = if source.ends_with("orient") {
            (20, 30)
        } else {
            (30, 20)
        };
        assert_eq!((image.width, image.height), expected_size);
        assert_eq!(image.bytes, fixture(&format!("{source}-expected"), &[]));
    }
    let image = prepare(fixture("keyed16", &[])).await.unwrap();
    assert_eq!(image.bytes, fixture("keyed16-expected", &[]));
}

#[tokio::test]
async fn rejects_incomplete_streams_malformed_pixels_animation_and_unknown_formats() {
    for name in ["jpeg", "png"] {
        let mut data = fixture(name, &[]);
        data.pop();
        assert_eq!(prepare(data).await.unwrap_err(), ImageError::Unsupported);
    }
    for name in [
        "jpeg-broken-scan",
        "png-extra-rows",
        "png-short-zlib",
        "apng",
    ] {
        assert_eq!(
            prepare(fixture(name, &[])).await.unwrap_err(),
            ImageError::Unsupported,
            "{name}"
        );
    }
    let mut crc = fixture("png", &[]);
    *crc.last_mut().unwrap() ^= 1;
    assert_eq!(prepare(crc).await.unwrap_err(), ImageError::Unsupported);
    assert_eq!(
        prepare(b"GIF89a".to_vec()).await.unwrap_err(),
        ImageError::Unsupported
    );
}

#[tokio::test]
async fn bounds_original_byte_count_and_decoded_pixels_before_allocating() {
    let clean = fixture("png", &[]);
    let mut input = clean.clone();
    input.resize(MAX_SOURCE_BYTES, 0);
    assert_eq!(prepare(input.clone()).await.unwrap().bytes, clean);
    input.push(0);
    assert_eq!(prepare(input).await.unwrap_err(), ImageError::TooLarge);
    assert_eq!(
        prepare(fixture("png-oversize", &[])).await.unwrap_err(),
        ImageError::TooLarge
    );
}

#[tokio::test]
async fn large_clean_images_keep_their_original_bytes_and_dimensions() {
    for (name, mime) in [("large-jpeg", "image/jpeg"), ("large-png", "image/png")] {
        let original = fixture(name, &[]);
        let image = prepare(original.clone()).await.unwrap();
        assert_eq!(image.mime, mime);
        assert_eq!((image.width, image.height), (1650, 1100));
        assert!(image.bytes == original);
    }
}
