//! Image normalization at ingress.
//!
//! Every image enters the journal through here — deliveries, tool results, and any future
//! attachment path — so `compile` never has to touch pixels and a replay produces exactly
//! what the model saw.
//!
//! Two failure modes are *degraded*, not propagated: an image that cannot be decoded or
//! shrunk below the inline limits becomes a text placeholder, and an image for a model that
//! does not accept images is replaced before it is ever stored. A conversation should not
//! die because a screenshot was a BMP.
//!
//! Decoding is CPU-bound and runs on the caller's thread. v1 accepts that: images arrive at
//! human speed, and keeping the ingest path synchronous keeps the journal write ordering
//! obvious.

use std::io::Cursor;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use image::{DynamicImage, ImageEncoder, ImageFormat, imageops::FilterType};

use crate::limits::Limits;
use crate::session::Content;

/// JPEG quality used whenever we encode one. Matches pi's default for the same reason:
/// above ~80 the bytes grow much faster than anything a model can see.
const JPEG_QUALITY: u8 = 80;

/// Hard cap on what we are willing to decode from disk, before any shrinking. A 200 MP
/// file is not an image a conversation needs, and decoding it is a denial-of-service
/// waiting to happen.
const MAX_SOURCE_BYTES: usize = 32 * 1024 * 1024;

/// Normalize one content part, possibly into several (an image plus a note describing what
/// happened to it).
///
/// `supports_images` comes from the provider-model capabilities: a model without image
/// input gets a placeholder instead of a 400 from the gateway.
pub fn normalize(part: &Content, supports_images: bool, limits: &Limits) -> Vec<Content> {
    match part {
        Content::Text { .. } => vec![part.clone()],
        Content::Image {
            mime_type,
            data,
            detail,
        } => {
            if !supports_images {
                return vec![placeholder("model does not accept images")];
            }
            match normalize_image(mime_type, data, limits) {
                Ok(normalized) => {
                    let mut parts = vec![Content::Image {
                        mime_type: normalized.mime,
                        data: normalized.data,
                        detail: *detail,
                    }];
                    if !normalized.notes.is_empty() {
                        parts.push(Content::text(normalized.notes.join("\n")));
                    }
                    parts
                }
                Err(reason) => vec![placeholder(&reason)],
            }
        }
    }
}

/// Normalize a whole content list. Order is preserved; notes follow their image.
pub fn normalize_all(content: &[Content], supports_images: bool, limits: &Limits) -> Vec<Content> {
    content
        .iter()
        .flat_map(|part| normalize(part, supports_images, limits))
        .collect()
}

fn placeholder(reason: &str) -> Content {
    Content::text(format!("[Image omitted: {reason}]"))
}

struct Normalized {
    mime: String,
    data: String,
    notes: Vec<String>,
}

fn normalize_image(mime_type: &str, data: &str, limits: &Limits) -> Result<Normalized, String> {
    let bytes = BASE64
        .decode(data)
        .map_err(|_| "invalid base64 image data".to_string())?;
    if bytes.len() > MAX_SOURCE_BYTES {
        return Err(format!(
            "{} bytes exceeds the {} byte inline limit",
            bytes.len(),
            MAX_SOURCE_BYTES
        ));
    }

    let decoded = image::load_from_memory(&bytes)
        .map_err(|error| format!("could not decode image: {error}"))?;
    let mut notes = Vec::new();

    // WebP and GIF decode but cannot be encoded here; BMP is not a format the gateway
    // accepts. Anything outside png/jpeg gets re-encoded rather than passed through.
    let mut format = match mime_type {
        "image/jpeg" => ImageFormat::Jpeg,
        "image/png" => ImageFormat::Png,
        other => {
            let target = ImageFormat::Png;
            notes.push(format!(
                "[Image converted from {other} to image/{}]",
                extension(target)
            ));
            target
        }
    };

    let mut current = decoded;
    let mut quality = JPEG_QUALITY;
    for attempt in 0..4 {
        let (mut width, mut height) = (current.width(), current.height());
        if width.max(height) > limits.max_image_dimension {
            let scale = limits.max_image_dimension as f64 / width.max(height) as f64;
            width = ((width as f64 * scale).round() as u32).max(1);
            height = ((height as f64 * scale).round() as u32).max(1);
            if attempt == 0 {
                notes.push(format!(
                    "[Image resized {x}x{y} to {width}x{height}]",
                    x = current.width(),
                    y = current.height()
                ));
            }
            current = current.resize(width, height, FilterType::Lanczos3);
        }
        let encoded = encode(&current, format, quality)?;
        if encoded.len() <= limits.max_image_bytes {
            return Ok(Normalized {
                mime: format!("image/{}", extension(format)),
                data: BASE64.encode(encoded),
                notes,
            });
        }
        // Too big: first lose JPEG quality, then the format, then dimensions.
        if format == ImageFormat::Jpeg && quality > 50 {
            quality = quality.saturating_sub(20);
        } else if format != ImageFormat::Jpeg {
            format = ImageFormat::Jpeg;
            notes.push("[Image re-encoded as image/jpeg to fit the inline limit]".into());
        } else {
            let next_width = (current.width() / 2).max(1);
            let next_height = (current.height() / 2).max(1);
            if next_width == current.width() && next_height == current.height() {
                break;
            }
            current = current.resize(next_width, next_height, FilterType::Lanczos3);
        }
    }
    Err(format!(
        "could not fit image into {} bytes",
        limits.max_image_bytes
    ))
}

fn encode(image: &DynamicImage, format: ImageFormat, quality: u8) -> Result<Vec<u8>, String> {
    let mut buffer = Vec::new();
    let mut cursor = Cursor::new(&mut buffer);
    match format {
        ImageFormat::Jpeg => {
            let rgb = image.to_rgb8();
            image::codecs::jpeg::JpegEncoder::new_with_quality(&mut cursor, quality)
                .write_image(
                    rgb.as_raw(),
                    rgb.width(),
                    rgb.height(),
                    image::ExtendedColorType::Rgb8,
                )
                .map_err(|error| format!("could not encode jpeg: {error}"))?;
        }
        _ => {
            image
                .write_to(&mut cursor, ImageFormat::Png)
                .map_err(|error| format!("could not encode png: {error}"))?;
        }
    }
    Ok(buffer)
}

fn extension(format: ImageFormat) -> &'static str {
    match format {
        ImageFormat::Jpeg => "jpeg",
        ImageFormat::Png => "png",
        _ => "png",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::Content;
    use image::{Rgb, RgbImage};

    fn limits() -> Limits {
        Limits::default()
    }

    fn png_bytes(width: u32, height: u32) -> Vec<u8> {
        let image = RgbImage::from_fn(width, height, |x, y| {
            Rgb([(x % 256) as u8, (y % 256) as u8, ((x + y) % 256) as u8])
        });
        let mut buffer = Vec::new();
        image
            .write_to(&mut Cursor::new(&mut buffer), ImageFormat::Png)
            .unwrap();
        buffer
    }

    fn image_part(mime: &str, bytes: &[u8]) -> Content {
        Content::Image {
            mime_type: mime.into(),
            data: BASE64.encode(bytes),
            detail: None,
        }
    }

    #[test]
    fn a_small_image_passes_through_unchanged() {
        let part = image_part("image/png", &png_bytes(64, 32));
        let out = normalize(&part, true, &limits());
        assert_eq!(out.len(), 1);
        match &out[0] {
            Content::Image {
                mime_type, data, ..
            } => {
                assert_eq!(mime_type, "image/png");
                let decoded = BASE64.decode(data).unwrap();
                let image = image::load_from_memory(&decoded).unwrap();
                assert_eq!((image.width(), image.height()), (64, 32));
            }
            other => panic!("expected an image, got {other:?}"),
        }
    }

    #[test]
    fn an_oversized_image_is_resized_and_says_so() {
        let big = Limits {
            max_image_dimension: 100,
            ..limits()
        };
        let part = image_part("image/png", &png_bytes(400, 200));
        let out = normalize(&part, true, &big);
        assert_eq!(out.len(), 2, "image plus a note: {out:?}");
        match (&out[0], &out[1]) {
            (Content::Image { data, .. }, Content::Text { text }) => {
                assert!(text.contains("400x200 to 100x50"), "{text}");
                let decoded = BASE64.decode(data).unwrap();
                let image = image::load_from_memory(&decoded).unwrap();
                assert_eq!((image.width(), image.height()), (100, 50));
            }
            other => panic!("unexpected shape: {other:?}"),
        }
    }

    #[test]
    fn an_unsupported_format_is_converted() {
        // A BMP: decodable, but not something a gateway accepts inline.
        let image = DynamicImage::ImageRgb8(RgbImage::from_pixel(8, 8, Rgb([1, 2, 3])));
        let mut bytes = Vec::new();
        image
            .write_to(&mut Cursor::new(&mut bytes), ImageFormat::Bmp)
            .unwrap();
        let out = normalize(&image_part("image/bmp", &bytes), true, &limits());
        match (&out[0], &out[1]) {
            (Content::Image { mime_type, .. }, Content::Text { text }) => {
                assert_eq!(mime_type, "image/png");
                assert!(text.contains("image/bmp to image/png"), "{text}");
            }
            other => panic!("unexpected shape: {other:?}"),
        }
    }

    #[test]
    fn undecodable_bytes_become_a_placeholder() {
        let out = normalize(&image_part("image/png", b"not an image"), true, &limits());
        assert_eq!(out.len(), 1);
        match &out[0] {
            Content::Text { text } => assert!(text.starts_with("[Image omitted:"), "{text}"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn a_model_without_image_input_never_sees_an_image() {
        let out = normalize(&image_part("image/png", &png_bytes(8, 8)), false, &limits());
        assert_eq!(out.len(), 1);
        match &out[0] {
            Content::Text { text } => assert!(text.contains("does not accept images"), "{text}"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn text_passes_through_untouched() {
        let part = Content::text("hello");
        assert_eq!(normalize(&part, false, &limits()), vec![part]);
    }
}
