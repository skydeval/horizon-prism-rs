//! Badge images (badge design v1 §3): an upload (PNG, WebP or SVG, at most
//! 1 MiB) becomes a PNG of at most 512x512, stored in `badge_images` by
//! its SHA-256 and served at `GET /badges/<hash>.png`, public and
//! immutable. A one-line badge's icon URL is fetched once into the same
//! store; images no badge draws with are deleted when the badges are
//! saved.
//!
//! - PNG and WebP are decoded and encoded again as PNG, which drops their
//!   metadata and proves they are images; larger than 512x512 is scaled
//!   down.
//! - SVG is drawn into a 512x512 PNG with resvg, without text, fonts or
//!   images inside it: nothing it names is fetched or read, and a script
//!   in it is never run. The SVG itself is not kept.

use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use resvg::{tiny_skia, usvg};
use sha2::Digest as _;
use sqlx::PgPool;

use super::Verification;
use super::designs::{self, Imports};

/// The largest upload or fetched icon.
pub const MAX_BYTES: usize = 1024 * 1024;
/// A stored image's widest and tallest.
pub const SIZE: u32 = 512;
/// The widest or tallest picture decoded at all.
pub const MAX_DECODE: u32 = 8192;
/// The served images' `Cache-Control`.
pub const CACHE_CONTROL: &str = "public, max-age=31536000, immutable";
/// An unreferenced image younger than this is kept: it may be an upload
/// whose badge is not saved yet.
pub const KEEP_UNSAVED: &str = "1 hour";

/// An image's kind, by its first bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Png,
    Webp,
    Svg,
}

/// What `bytes` is, if one of the three.
#[must_use]
pub fn sniff(bytes: &[u8]) -> Option<Kind> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some(Kind::Png);
    }
    if bytes.len() > 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some(Kind::Webp);
    }
    let head = String::from_utf8_lossy(&bytes[..bytes.len().min(4096)]).to_ascii_lowercase();
    head.contains("<svg").then_some(Kind::Svg)
}

/// `bytes` as the PNG to store, or why not, in words.
///
/// # Errors
///
/// Too large, not PNG, WebP or SVG, or not one that decodes.
pub fn to_png(bytes: &[u8]) -> Result<Vec<u8>, String> {
    if bytes.len() > MAX_BYTES {
        return Err("the image is over 1 MiB".to_string());
    }
    let pixmap = match sniff(bytes) {
        Some(Kind::Png) => fit(decode_png(bytes)?)?,
        Some(Kind::Webp) => fit(decode_webp(bytes)?)?,
        Some(Kind::Svg) => rasterise(bytes)?,
        None => return Err("the file is not a PNG, WebP or SVG image".to_string()),
    };
    pixmap.encode_png().map_err(|e| format!("the image could not be encoded: {e}"))
}

/// Straight RGBA as a premultiplied pixmap.
fn pixmap_of(width: u32, height: u32, rgba: &[u8]) -> Result<tiny_skia::Pixmap, String> {
    let mut p = tiny_skia::Pixmap::new(width, height).ok_or("the image has no size")?;
    for (px, c) in p.pixels_mut().iter_mut().zip(rgba.chunks_exact(4)) {
        *px = tiny_skia::ColorU8::from_rgba(c[0], c[1], c[2], c[3]).premultiply();
    }
    Ok(p)
}

fn check_size(width: u32, height: u32) -> Result<(), String> {
    if width == 0 || height == 0 || width > MAX_DECODE || height > MAX_DECODE {
        return Err(format!("the image must be at most {MAX_DECODE}x{MAX_DECODE}"));
    }
    Ok(())
}

fn decode_png(bytes: &[u8]) -> Result<tiny_skia::Pixmap, String> {
    let bad = |e: png::DecodingError| format!("the PNG could not be read: {e}");
    let mut decoder = png::Decoder::new_with_limits(Cursor::new(bytes), png::Limits { bytes: 4 * (MAX_DECODE as usize) * (MAX_DECODE as usize) });
    decoder.set_transformations(png::Transformations::normalize_to_color8());
    let mut reader = decoder.read_info().map_err(bad)?;
    let (width, height) = (reader.info().width, reader.info().height);
    check_size(width, height)?;
    let mut buf = vec![0; reader.output_buffer_size()];
    let frame = reader.next_frame(&mut buf).map_err(bad)?;
    let data = &buf[..frame.buffer_size()];
    let rgba: Vec<u8> = match frame.color_type {
        png::ColorType::Rgba => data.to_vec(),
        png::ColorType::Rgb => data.chunks_exact(3).flat_map(|c| [c[0], c[1], c[2], 255]).collect(),
        png::ColorType::GrayscaleAlpha => data.chunks_exact(2).flat_map(|c| [c[0], c[0], c[0], c[1]]).collect(),
        png::ColorType::Grayscale => data.iter().flat_map(|&g| [g, g, g, 255]).collect(),
        png::ColorType::Indexed => return Err("the PNG's palette could not be read".to_string()),
    };
    pixmap_of(width, height, &rgba)
}

fn decode_webp(bytes: &[u8]) -> Result<tiny_skia::Pixmap, String> {
    let bad = |e: image_webp::DecodingError| format!("the WebP could not be read: {e}");
    let mut decoder = image_webp::WebPDecoder::new(Cursor::new(bytes)).map_err(bad)?;
    let (width, height) = decoder.dimensions();
    check_size(width, height)?;
    let size = decoder.output_buffer_size().ok_or("the WebP is too large")?;
    let mut buf = vec![0; size];
    decoder.read_image(&mut buf).map_err(bad)?;
    let rgba: Vec<u8> = if decoder.has_alpha() { buf } else { buf.chunks_exact(3).flat_map(|c| [c[0], c[1], c[2], 255]).collect() };
    pixmap_of(width, height, &rgba)
}

/// `p` scaled down to fit 512x512, when larger.
fn fit(p: tiny_skia::Pixmap) -> Result<tiny_skia::Pixmap, String> {
    if p.width() <= SIZE && p.height() <= SIZE {
        return Ok(p);
    }
    #[allow(clippy::cast_precision_loss)]
    let scale = (SIZE as f32 / p.width() as f32).min(SIZE as f32 / p.height() as f32);
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
    let (w, h) = (((p.width() as f32 * scale).round() as u32).max(1), ((p.height() as f32 * scale).round() as u32).max(1));
    let mut out = tiny_skia::Pixmap::new(w, h).ok_or("the image has no size")?;
    let paint = tiny_skia::PixmapPaint { quality: tiny_skia::FilterQuality::Bicubic, ..tiny_skia::PixmapPaint::default() };
    out.draw_pixmap(0, 0, p.as_ref(), &paint, tiny_skia::Transform::from_scale(scale, scale), None);
    Ok(out)
}

/// An SVG drawn into 512x512, its own aspect kept and centred. No image
/// it names is read (data URLs included), and without text support no
/// font is either.
fn rasterise(bytes: &[u8]) -> Result<tiny_skia::Pixmap, String> {
    let options = usvg::Options {
        resources_dir: None,
        image_href_resolver: usvg::ImageHrefResolver { resolve_data: Box::new(|_, _, _| None), resolve_string: Box::new(|_, _| None) },
        ..usvg::Options::default()
    };
    let tree = usvg::Tree::from_data(bytes, &options).map_err(|e| format!("the SVG could not be read: {e}"))?;
    let size = tree.size();
    #[allow(clippy::cast_precision_loss)]
    let side = SIZE as f32;
    let scale = (side / size.width()).min(side / size.height());
    let (dx, dy) = ((side - size.width() * scale) / 2.0, (side - size.height() * scale) / 2.0);
    let mut p = tiny_skia::Pixmap::new(SIZE, SIZE).ok_or("the image has no size")?;
    resvg::render(&tree, tiny_skia::Transform::from_row(scale, 0.0, 0.0, scale, dx, dy), &mut p.as_mut());
    Ok(p)
}

/// A PNG's name: its SHA-256, lowercase hex.
#[must_use]
pub fn hash_of(png: &[u8]) -> String {
    hex::encode(sha2::Sha256::digest(png))
}

/// The image's public URL on `host`.
#[must_use]
pub fn url_of(host: &str, hash: &str) -> String {
    format!("https://{host}/badges/{hash}.png")
}

/// `png` stored (once); returns its hash.
///
/// # Errors
///
/// Database errors.
pub async fn store(pool: &PgPool, png: &[u8]) -> Result<String, sqlx::Error> {
    let hash = hash_of(png);
    sqlx::query("INSERT INTO badge_images (hash, png) VALUES ($1, $2) ON CONFLICT (hash) DO NOTHING").bind(&hash).bind(png).execute(pool).await?;
    Ok(hash)
}

/// Fetches a one-line badge's icon.
#[async_trait]
pub trait IconFetch: Send + Sync {
    /// The body at `url`, at most [`MAX_BYTES`].
    async fn fetch(&self, url: &str) -> Result<Vec<u8>, String>;
}

/// [`IconFetch`] through a guarded transport.
pub struct NetIconFetch(pub crate::net::client::NetClient);

#[async_trait]
impl IconFetch for NetIconFetch {
    async fn fetch(&self, url: &str) -> Result<Vec<u8>, String> {
        let options = crate::net::client::RequestOptions::new(crate::net::client::BodyCap(MAX_BYTES)).timeout(Duration::from_secs(10));
        let r = self.0.get(url, &options).await.map_err(|e| e.to_string())?;
        if !r.is_success() {
            return Err(format!("HTTP {}", r.status.as_u16()));
        }
        Ok(r.body)
    }
}

/// The imports kept, as URLs on `host`.
///
/// # Errors
///
/// Database errors.
pub async fn load_imports(pool: &PgPool, host: &str) -> Result<Imports, sqlx::Error> {
    let rows: Vec<(String, Option<String>, Option<String>)> = sqlx::query_as("SELECT icon_url, hash, error FROM badge_icon_imports").fetch_all(pool).await?;
    Ok(rows
        .into_iter()
        .map(|(icon, hash, error)| {
            let got = match hash {
                Some(h) => Ok(url_of(host, &h)),
                None => Err(error.unwrap_or_else(|| "not stored".to_string())),
            };
            (icon, got)
        })
        .collect())
}

/// Every one-line badge's icon not tried yet, fetched once and stored (or
/// why not, kept), then the imports loaded again. Returns how many were
/// tried.
///
/// # Errors
///
/// Database errors.
pub async fn import_icons(v: &Verification, fetch: &dyn IconFetch, host: &str) -> Result<usize, sqlx::Error> {
    let pool = v.pool();
    let known = load_imports(pool, host).await?;
    let mut tried = 0;
    let mut wanted: Vec<String> = v.saved_badges().into_iter().filter(|b| b.design.is_none() && !b.icon.is_empty()).map(|b| b.icon).collect();
    wanted.sort();
    wanted.dedup();
    for icon in wanted.into_iter().filter(|i| !known.contains_key(i)) {
        tried += 1;
        let got = async {
            if !url::Url::parse(&icon).is_ok_and(|u| u.scheme() == "https") {
                return Err("not an https: URL".to_string());
            }
            to_png(&fetch.fetch(&icon).await?)
        }
        .await;
        let (hash, error) = match got {
            Ok(png) => (Some(store(pool, &png).await?), None),
            Err(e) => (None, Some(e)),
        };
        match &error {
            None => tracing::info!(event = "badge_icon_imported", icon = %icon, "a badge's icon URL was fetched and stored"),
            Some(e) => tracing::warn!(event = "badge_icon_import_failed", icon = %icon, error = %e, "a badge's icon URL could not be stored; it shows as a check"),
        }
        sqlx::query("INSERT INTO badge_icon_imports (icon_url, hash, error) VALUES ($1, $2, $3) ON CONFLICT (icon_url) DO NOTHING")
            .bind(&icon)
            .bind(hash)
            .bind(error)
            .execute(pool)
            .await?;
    }
    v.set_imports(load_imports(pool, host).await?);
    Ok(tried)
}

/// The images no badge draws with, older than [`KEEP_UNSAVED`], deleted.
/// Returns how many.
///
/// # Errors
///
/// Database errors.
pub async fn delete_unreferenced(v: &Verification) -> Result<u64, sqlx::Error> {
    let keep: Vec<String> = designs::referenced(&v.saved_badges(), &v.imports()).into_iter().collect();
    let gone = sqlx::query(&format!("DELETE FROM badge_images WHERE hash <> ALL($1) AND created_at < now() - interval '{KEEP_UNSAVED}'"))
        .bind(&keep)
        .execute(v.pool())
        .await?
        .rows_affected();
    Ok(gone)
}

/// Until aborted: the icons imported at once, then on every change of the
/// saved badges, the icons again and the unreferenced images deleted.
pub async fn run(v: Verification, fetch: Arc<dyn IconFetch>, host: String) {
    let mut live = v.live().subscribe();
    let mut last = None;
    loop {
        let now = v.saved_badges();
        if last.as_ref() != Some(&now) {
            if let Err(error) = import_icons(&v, fetch.as_ref(), &host).await {
                tracing::warn!(event = "badge_icon_import_failed", %error, "badge icons could not be imported; tried again on the next change");
            }
            if last.is_some() {
                match delete_unreferenced(&v).await {
                    Ok(n) if n > 0 => tracing::info!(event = "badge_images_deleted", images = n, "badge images no badge uses were deleted"),
                    Ok(_) => {}
                    Err(error) => tracing::warn!(event = "badge_images_delete_failed", %error, "unused badge images could not be deleted"),
                }
            }
            last = Some(now);
        }
        if live.changed().await.is_err() {
            return;
        }
    }
}

/// `GET /badges/<hash>.png`: the stored image, public and immutable; 404
/// for any other name.
pub async fn serve(axum::extract::State(app): axum::extract::State<crate::xrpc::AppState>, axum::extract::Path(file): axum::extract::Path<String>) -> axum::response::Response {
    use axum::http::{HeaderValue, StatusCode, header};
    use axum::response::IntoResponse;
    let hash = file.strip_suffix(".png").filter(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
    let (Some(hash), Some(v)) = (hash, app.hydrator.verification()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match sqlx::query_scalar::<_, Vec<u8>>("SELECT png FROM badge_images WHERE hash = $1").bind(hash).fetch_optional(v.pool()).await {
        Ok(Some(png)) => (
            [
                (header::CONTENT_TYPE, HeaderValue::from_static("image/png")),
                (header::CACHE_CONTROL, HeaderValue::from_static(CACHE_CONTROL)),
                (header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff")),
            ],
            png,
        )
            .into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            tracing::warn!(event = "badge_image_read_failed", %error, "a badge image could not be read");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

/// The image route, merged into the app by `serve`.
pub fn router(app: crate::xrpc::AppState) -> axum::Router {
    axum::Router::new().route("/badges/{file}", axum::routing::get(serve)).with_state(app)
}
