//! Raw-body file upload and streamed download.
//!
//! Uploads are content-addressed by SHA-256, streamed to a temporary file with
//! a hard size cap, hashed while streaming, then atomically renamed into
//! `<data_dir>/files/<sha256>`.

use std::sync::Arc;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::StreamExt;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use crate::AppState;
use crate::error::HubError;
use crate::files::{is_sha256_hex, sanitize_filename};
use crate::http::{authorized, error_response, not_found};
use crate::store::FileMeta;
use crate::util::now_ms;

#[derive(Debug, Deserialize)]
pub struct UploadQuery {
    pub name: Option<String>,
}

pub async fn upload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<UploadQuery>,
    body: Body,
) -> Response {
    if !authorized(&headers, &state.cfg.token) {
        return error_response(&HubError::Unauthorized);
    }

    let raw_name = query
        .name
        .or_else(|| {
            headers
                .get("x-filename")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        })
        .unwrap_or_else(|| "upload.bin".to_string());
    let name = sanitize_filename(&raw_name);

    if let Some(length) = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        && length > state.cfg.max_file_bytes
    {
        return error_response(&HubError::TooLarge);
    }

    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);

    let tmp_path = state
        .store
        .tmp_dir()
        .join(format!("{}.part", Uuid::now_v7()));

    let mut file = match tokio::fs::File::create(&tmp_path).await {
        Ok(file) => file,
        Err(err) => {
            tracing::error!(%err, path = %tmp_path.display(), "failed to create upload temp file");
            return error_response(&HubError::Internal("cannot create upload temp file".into()));
        }
    };

    let mut hasher = Sha256::new();
    let mut size: u64 = 0;
    let mut stream = body.into_data_stream();

    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(err) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                tracing::warn!(%err, "upload stream aborted");
                return error_response(&HubError::InvalidFrame(
                    "upload stream aborted".to_string(),
                ));
            }
        };
        size = size.saturating_add(chunk.len() as u64);
        if size > state.cfg.max_file_bytes {
            drop(file);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return error_response(&HubError::TooLarge);
        }
        hasher.update(&chunk);
        if let Err(err) = file.write_all(&chunk).await {
            tracing::error!(%err, "failed to write upload temp file");
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return error_response(&HubError::Internal("cannot write upload".into()));
        }
    }

    if let Err(err) = file.flush().await {
        tracing::error!(%err, "failed to flush upload temp file");
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return error_response(&HubError::Internal("cannot flush upload".into()));
    }
    if let Err(err) = file.sync_all().await {
        tracing::error!(%err, "failed to fsync upload temp file");
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return error_response(&HubError::Internal("cannot flush upload".into()));
    }
    drop(file);

    let sha256 = hex::encode(hasher.finalize());
    let target = state.store.file_path(&sha256);
    let existed = tokio::fs::try_exists(&target).await.unwrap_or(false);
    let mut created = false;
    if existed {
        // Content addressing means the bytes are already in place.
        let _ = tokio::fs::remove_file(&tmp_path).await;
    } else {
        match tokio::fs::rename(&tmp_path, &target).await {
            Ok(()) => created = true,
            Err(err) => {
                // Another upload may have won the race.
                if tokio::fs::try_exists(&target).await.unwrap_or(false) {
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                } else {
                    tracing::error!(%err, "failed to move upload into place");
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return error_response(&HubError::Internal("cannot store upload".into()));
                }
            }
        }
    }

    let meta = FileMeta {
        file_id: sha256.clone(),
        name: name.clone(),
        size,
        sha256: sha256.clone(),
        content_type: content_type.clone(),
        created_at: now_ms(),
    };
    // First upload wins for metadata: content-addressed bytes are identical,
    // only the presentation name may differ.
    let effective = match state.store.put_file(meta).await {
        Ok(effective) => effective,
        Err(err) => {
            tracing::error!(%err, "failed to persist file metadata");
            // Do not leave a blob that has no metadata unless it pre-existed.
            if created {
                let _ = tokio::fs::remove_file(&target).await;
            }
            return error_response(&HubError::Internal("cannot persist file metadata".into()));
        }
    };

    state
        .store
        .audit(
            "file_upload",
            serde_json::json!({
                "file_id": effective.file_id,
                "name": effective.name,
                "size": effective.size,
            }),
        )
        .await;

    (
        StatusCode::CREATED,
        Json(serde_json::json!({
            "file_id": effective.file_id,
            "name": effective.name,
            "size": effective.size,
            "sha256": effective.sha256,
            "content_type": effective.content_type,
        })),
    )
        .into_response()
}

pub async fn download(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !authorized(&headers, &state.cfg.token) {
        return error_response(&HubError::Unauthorized);
    }
    if !is_sha256_hex(&id) {
        return error_response(&HubError::InvalidFrame(
            "file id must be a 64-character lowercase hex sha256".to_string(),
        ));
    }

    let meta = match state.store.get_file(&id).await {
        Ok(Some(meta)) => meta,
        Ok(None) => return not_found("file"),
        Err(err) => {
            tracing::error!(%err, "failed to read file metadata");
            return error_response(&HubError::Internal("cannot read file metadata".into()));
        }
    };

    let path = state.store.file_path(&id);
    let file = match tokio::fs::File::open(&path).await {
        Ok(file) => file,
        Err(err) => {
            tracing::error!(%err, path = %path.display(), "file metadata exists but file is unreadable");
            return not_found("file");
        }
    };
    let actual_size = file
        .metadata()
        .await
        .map(|meta| meta.len())
        .unwrap_or(meta.size);

    let body = Body::from_stream(ReaderStream::new(file));
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::OK;

    let safe_name = sanitize_filename(&meta.name);
    let disposition = format!(
        "attachment; filename=\"{}\"",
        safe_name.replace(['"', '\\'], "_")
    );
    let response_headers = response.headers_mut();
    match HeaderValue::from_str(&disposition) {
        Ok(value) => {
            response_headers.insert(header::CONTENT_DISPOSITION, value);
        }
        Err(_) => {
            // Header values must be ASCII; fall back to a safe name.
            response_headers.insert(
                header::CONTENT_DISPOSITION,
                HeaderValue::from_static("attachment; filename=\"download.bin\""),
            );
        }
    }
    if let Ok(value) = HeaderValue::from_str(&actual_size.to_string()) {
        response_headers.insert(header::CONTENT_LENGTH, value);
    }
    let ctype = meta
        .content_type
        .as_deref()
        .unwrap_or("application/octet-stream");
    if let Ok(value) = HeaderValue::from_str(ctype) {
        response_headers.insert(header::CONTENT_TYPE, value);
    }
    if let Ok(value) = HeaderValue::from_str(&meta.sha256) {
        response_headers.insert("x-content-sha256", value);
    }
    response
}
