use super::*;

fn fixture(name: &str, dimensions: &[u32]) -> Vec<u8> {
    let output = std::process::Command::new("/usr/bin/python3")
        .args(["-I", "-B", "-c", include_str!("fixtures.py"), name])
        .args(dimensions.iter().map(u32::to_string))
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
        let reply = supervise(child, permit, vec![], 100, Instant::now() + timeout);
        if cancel {
            drop(reply);
        } else {
            assert_eq!(
                reply.await.unwrap().unwrap_err(),
                ImageError::DownloadFailed
            );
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
            let image = prepare(input, true).await.unwrap();
            assert_eq!(image.bytes, clean);
            assert_eq!(image.mime, mime);
            assert_eq!((image.width, image.height, image.preview), (30, 20, false));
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
        let image = prepare(input, true).await.unwrap();
        assert_eq!(image.bytes, clean);
        assert!(!image.preview);
    }
    for name in ["cicp-hdr", "cicp-duplicate"] {
        assert_eq!(
            prepare(fixture(name, &[]), true).await.unwrap_err(),
            ImageError::Unsupported
        );
    }
}

#[tokio::test]
async fn indexed_png_transforms_keep_every_palette_color_and_opacity() {
    for (name, (width, height), resized) in [
        ("indexed-orient", (1, 3), false),
        ("indexed-orient-profile", (12, 16), false),
        ("indexed-preview", (2048, 1280), true),
        ("indexed-orient-preview", (1280, 2048), true),
    ] {
        let input = fixture(name, &[]);
        assert_eq!(input.len() > MAX_INLINE_BYTES, resized);
        let image = prepare(input, true).await.unwrap();
        assert!(image.preview && image.bytes.len() <= MAX_INLINE_BYTES);
        assert_eq!(image.mime, "image/png");
        if resized {
            assert!(image.width < width && image.height < height);
            let error = (image.width * height).abs_diff(image.height * width);
            assert!(2 * error <= width + height);
        } else {
            assert_eq!((image.width, image.height), (width, height));
        }
        assert!(image.bytes == fixture(&format!("{name}-expected"), &[image.width, image.height]));
    }
}

#[tokio::test]
async fn rotates_indexed_pngs_with_fewer_palette_entries_than_the_bit_depth_allows() {
    for (depth, entries) in [(8, 16), (8, 4), (8, 2), (4, 4), (2, 2)] {
        let source = fixture("short-palette", &[depth, entries]);
        let rotated = prepare(source, true).await.unwrap();
        assert!(rotated.preview && rotated.mime == "image/png");
        assert_eq!((rotated.width, rotated.height), (17, 23));
        assert_eq!(
            rotated.bytes,
            fixture("short-palette-expected", &[depth, entries])
        );
    }
}

#[tokio::test]
async fn rotated_indexed_png_fits_at_full_resolution_in_both_directions() {
    for (name, inline, limit, size) in [
        (
            "indexed-orient-inline",
            true,
            MAX_INLINE_BYTES,
            (1024, 1536),
        ),
        (
            "indexed-orient-outbound",
            false,
            MAX_SOURCE_BYTES,
            (2048, 3200),
        ),
    ] {
        let source = fixture(name, &[]);
        let reference = fixture(&format!("{name}-expected"), &[]);
        let rgba_size = fixture(&format!("{name}-rgba-size"), &[]);
        assert!(source.len() <= limit && reference.len() <= limit);
        assert!(u64::from_be_bytes(rgba_size.try_into().unwrap()) > limit as u64);
        let image = prepare(source, inline).await.unwrap();
        assert_eq!((image.width, image.height), size);
        assert!(image.preview && image.mime == "image/png");
        // The independent indexed reference has the original PLTE and tRNS,
        // rotated indices and only the permitted color tags.
        assert!(image.bytes == reference);
    }
}

#[tokio::test]
async fn transformed_jpegs_keep_full_dimensions_when_the_encoding_fits() {
    for (name, inline, size) in [
        ("outbound-jpeg-orient", false, (3000, 4000)),
        ("inline-photo-orient", true, (1500, 2000)),
        ("inline-photo-profile", true, (2000, 1500)),
    ] {
        let limit = if inline {
            MAX_INLINE_BYTES
        } else {
            MAX_SOURCE_BYTES
        };
        let source = fixture(name, &[]);
        assert!(source.len() <= limit);
        let image = prepare(source, inline).await.unwrap();
        assert!(image.preview && image.bytes.len() <= limit);
        assert_eq!(image.mime, "image/jpeg");
        assert_eq!((image.width, image.height), size);
        let checked = prepare(image.bytes.clone(), inline).await.unwrap();
        assert!(!checked.preview && checked.bytes == image.bytes);
    }
}

#[tokio::test]
async fn applies_exif_orientation_and_icc_without_disclosing_them() {
    for source in ["png-orient", "jpeg-orient", "png-profile", "jpeg-profile"] {
        let image = prepare(fixture(source, &[]), true).await.unwrap();
        assert!(image.preview);
        assert_eq!(image.mime, "image/png");
        let expected_size = if source.ends_with("orient") {
            (20, 30)
        } else {
            (30, 20)
        };
        assert_eq!((image.width, image.height), expected_size);
        assert_eq!(image.bytes, fixture(&format!("{source}-expected"), &[]));
    }
    let image = prepare(fixture("keyed16", &[]), true).await.unwrap();
    assert_eq!(image.bytes, fixture("keyed16-expected", &[]));
}

#[tokio::test]
async fn rejects_incomplete_streams_malformed_pixels_animation_and_unknown_formats() {
    for name in ["jpeg", "png"] {
        let mut data = fixture(name, &[]);
        data.pop();
        assert_eq!(
            prepare(data, true).await.unwrap_err(),
            ImageError::Unsupported
        );
    }
    for name in [
        "jpeg-broken-scan",
        "png-extra-rows",
        "png-short-zlib",
        "apng",
    ] {
        assert_eq!(
            prepare(fixture(name, &[]), true).await.unwrap_err(),
            ImageError::Unsupported,
            "{name}"
        );
    }
    let mut crc = fixture("png", &[]);
    *crc.last_mut().unwrap() ^= 1;
    assert_eq!(
        prepare(crc, true).await.unwrap_err(),
        ImageError::Unsupported
    );
    assert_eq!(
        prepare(b"GIF89a".to_vec(), false)
            .await
            .unwrap_err()
            .reason(),
        "unsupported"
    );
}

#[tokio::test]
async fn bounds_original_byte_count_and_decoded_pixels_before_allocating() {
    let clean = fixture("png", &[]);
    let mut input = clean.clone();
    input.resize(MAX_SOURCE_BYTES, 0);
    assert_eq!(prepare(input.clone(), true).await.unwrap().bytes, clean);
    input.push(0);
    assert_eq!(
        prepare(input, false).await.unwrap_err().reason(),
        "too_large"
    );
    assert_eq!(
        prepare(fixture("png-oversize", &[]), false)
            .await
            .unwrap_err(),
        ImageError::TooLarge
    );
}

#[tokio::test]
async fn inline_previews_preserve_aspect_ratio_and_alpha_while_outbound_keeps_full_size() {
    for (name, mime) in [("large-jpeg", "image/jpeg"), ("large-png", "image/png")] {
        let original = fixture(name, &[]);
        assert!((MAX_INLINE_BYTES + 1..=MAX_SOURCE_BYTES).contains(&original.len()));
        let full = prepare(original.clone(), false).await.unwrap();
        assert_eq!(full.bytes, original);
        assert!(!full.preview);
        let preview = prepare(original, true).await.unwrap();
        assert!(preview.preview && preview.bytes.len() <= MAX_INLINE_BYTES);
        assert_eq!(preview.mime, mime);
        assert!(preview.width < full.width && preview.height < full.height);
        assert!((preview.width as i64 * 2 - preview.height as i64 * 3).abs() <= 2);
        if mime == "image/png" {
            assert_eq!(
                preview.bytes,
                fixture("large-png-alpha-expected", &[preview.width, preview.height])
            );
        }
    }
}
