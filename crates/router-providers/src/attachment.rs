use std::{cell::Cell, collections::BTreeMap, net::SocketAddr, sync::Once, time::Duration};

use base64::{Engine, engine::general_purpose::STANDARD};
use futures::StreamExt;
use router_core::{Capabilities, RouterError, is_public_address};
use router_protocol::{ChatCompletionRequest, ContentPart, MessageContent};
use url::{Host, Url};

const MAX_PDF_BYTES: usize = 20 * 1024 * 1024;
const MAX_EXTRACTED_TEXT_BYTES: usize = 4 * 1024 * 1024;
const MAX_REDIRECTS: usize = 3;

pub async fn prepare_pdf_fallback(
    request: &mut ChatCompletionRequest,
    capabilities: Capabilities,
) -> Result<(), RouterError> {
    if capabilities.pdf {
        return Ok(());
    }
    for message in &mut request.messages {
        let Some(MessageContent::Parts(parts)) = &mut message.content else {
            continue;
        };
        for part in parts.iter_mut().filter(|part| part.kind == "file") {
            let file = part.file.as_ref().ok_or_else(|| {
                RouterError::invalid("file part is missing file data", "messages.content.file")
            })?;
            let source = file.file_data.as_deref().ok_or_else(|| {
                RouterError::invalid(
                    "file part is missing file_data",
                    "messages.content.file.file_data",
                )
            })?;
            let bytes = if source.starts_with("https://") {
                fetch_public_https(source).await?
            } else {
                decode_pdf_data(source)?
            };
            if !is_pdf(&bytes) {
                return Err(RouterError::invalid(
                    "local file fallback accepts PDF input only",
                    "messages.content.file.file_data",
                ));
            }
            let text = pdf_text(bytes).await?;
            let text = text.trim();
            if text.is_empty() {
                let mut error = RouterError::invalid(
                    "PDF contains no extractable text; scanned PDFs require native PDF support",
                    "messages.content.file.file_data",
                );
                error.body.code = "unsupported_file".into();
                return Err(error);
            }
            if text.len() > MAX_EXTRACTED_TEXT_BYTES {
                return Err(RouterError::new(
                    http::StatusCode::PAYLOAD_TOO_LARGE,
                    "extracted PDF text exceeds the 4 MiB limit",
                    "invalid_request_error",
                    "file_too_large",
                ));
            }
            let filename = file.filename.as_deref().unwrap_or("document.pdf");
            *part = ContentPart {
                kind: "text".into(),
                text: Some(format!("[Extracted PDF: {filename}]\n{text}")),
                image_url: None,
                input_audio: None,
                file: None,
                video_url: None,
                refusal: None,
                extra: BTreeMap::default(),
            };
        }
    }
    Ok(())
}

thread_local! {
    static READING_PDF: Cell<bool> = const { Cell::new(false) };
}

/// The text of a PDF. The reader panics on many malformed files, so it runs
/// on a thread of its own, where that fails this file instead of dropping the
/// client's connection and a long one holds up no other request. Its panic
/// messages quote the document, which logs never carry, so they are not printed.
async fn pdf_text(bytes: Vec<u8>) -> Result<String, RouterError> {
    static QUIET: Once = Once::new();
    QUIET.call_once(|| {
        let report = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |panic| {
            if !READING_PDF.get() {
                report(panic);
            }
        }));
    });
    tokio::task::spawn_blocking(move || {
        READING_PDF.set(true);
        let text = std::panic::catch_unwind(|| pdf_extract::extract_text_from_mem(&bytes));
        READING_PDF.set(false);
        text.ok()?.ok()
    })
    .await
    .ok()
    .flatten()
    .ok_or_else(|| {
        RouterError::invalid(
            "PDF text extraction failed; use a model with native PDF support",
            "messages.content.file.file_data",
        )
    })
}

fn decode_pdf_data(source: &str) -> Result<Vec<u8>, RouterError> {
    let encoded = if source.starts_with("data:") {
        let (media_type, encoded) = parse_data_url(source)?;
        if !media_type.eq_ignore_ascii_case("application/pdf") {
            return Err(RouterError::invalid(
                "file data URL must use application/pdf;base64",
                "messages.content.file.file_data",
            ));
        }
        encoded
    } else {
        source
    };
    if encoded.len() > MAX_PDF_BYTES.saturating_mul(4) / 3 + 16 {
        return Err(file_too_large());
    }
    let bytes = STANDARD.decode(encoded).map_err(|_| {
        RouterError::invalid("invalid base64 PDF data", "messages.content.file.file_data")
    })?;
    if bytes.len() > MAX_PDF_BYTES {
        return Err(file_too_large());
    }
    Ok(bytes)
}

async fn fetch_public_https(source: &str) -> Result<Vec<u8>, RouterError> {
    let mut current = Url::parse(source).map_err(|_| {
        RouterError::invalid("invalid attachment URL", "messages.content.file.file_data")
    })?;
    for redirect in 0..=MAX_REDIRECTS {
        validate_https_url(&current)?;
        let host = current.host_str().ok_or_else(|| {
            RouterError::invalid(
                "attachment URL has no host",
                "messages.content.file.file_data",
            )
        })?;
        let port = current.port_or_known_default().unwrap_or(443);
        // `host_str` writes an IPv6 address in brackets, which no lookup takes.
        let addresses = match current.host() {
            Some(Host::Ipv4(ip)) => vec![SocketAddr::new(ip.into(), port)],
            Some(Host::Ipv6(ip)) => vec![SocketAddr::new(ip.into(), port)],
            _ => tokio::net::lookup_host((host, port))
                .await
                .map_err(|_| {
                    RouterError::invalid(
                        "attachment host could not be resolved",
                        "messages.content.file.file_data",
                    )
                })?
                .collect::<Vec<_>>(),
        };
        if addresses.is_empty()
            || addresses
                .iter()
                .any(|address| !is_public_address(address.ip()))
        {
            return Err(RouterError::invalid(
                "attachment URL resolves to a non-public address",
                "messages.content.file.file_data",
            ));
        }
        let pinned = SocketAddr::new(addresses[0].ip(), port);
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(20))
            .redirect(reqwest::redirect::Policy::none())
            .resolve(host, pinned)
            .build()
            .map_err(|_| download_failed("failed to initialize attachment client"))?;
        let response = client.get(current.clone()).send().await.map_err(|error| {
            download_failed(if error.is_timeout() {
                "attachment download timed out"
            } else {
                "attachment download failed"
            })
        })?;
        if response.status().is_redirection() {
            if redirect == MAX_REDIRECTS {
                return Err(RouterError::invalid(
                    "attachment URL redirected too many times",
                    "messages.content.file.file_data",
                ));
            }
            let location = response
                .headers()
                .get(http::header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| {
                    RouterError::invalid(
                        "attachment redirect has no valid Location",
                        "messages.content.file.file_data",
                    )
                })?;
            current = current.join(location).map_err(|_| {
                RouterError::invalid(
                    "invalid attachment redirect URL",
                    "messages.content.file.file_data",
                )
            })?;
            continue;
        }
        return read_download(response).await;
    }
    Err(RouterError::invalid(
        "attachment download failed",
        "messages.content.file.file_data",
    ))
}

/// The file an attachment server answered with.
async fn read_download(response: reqwest::Response) -> Result<Vec<u8>, RouterError> {
    if !response.status().is_success() {
        return Err(download_failed(&format!(
            "attachment server returned HTTP {}",
            response.status().as_u16()
        )));
    }
    if response
        .content_length()
        .is_some_and(|length| length > MAX_PDF_BYTES as u64)
    {
        return Err(file_too_large());
    }
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| download_failed("attachment download failed"))?;
        if bytes.len().saturating_add(chunk.len()) > MAX_PDF_BYTES {
            return Err(file_too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// A link the caller sent that could not be read. It says nothing about the
/// model's provider, so it neither counts against its circuit nor moves the
/// request on to another target, which would meet the same link.
fn download_failed(message: &str) -> RouterError {
    RouterError::invalid(message, "messages.content.file.file_data")
}

/// The media type and base64 payload of a `data:` URL.
/// `data:image/jpeg;name=photo.jpg;base64,` names the file too; the media
/// type is what comes before the first parameter.
pub(crate) fn parse_data_url(value: &str) -> Result<(&str, &str), RouterError> {
    let payload = value.strip_prefix("data:").ok_or_else(|| {
        RouterError::invalid("attachment must be HTTPS or a data URL", "messages.content")
    })?;
    let (metadata, data) = payload
        .split_once(',')
        .ok_or_else(|| RouterError::invalid("malformed data URL", "messages.content"))?;
    let mut metadata = metadata.split(';');
    let media_type = metadata.next().unwrap_or_default();
    if !metadata.any(|parameter| parameter.eq_ignore_ascii_case("base64")) {
        return Err(RouterError::invalid(
            "data URL must use base64 encoding",
            "messages.content",
        ));
    }
    Ok((media_type, data))
}

fn validate_https_url(url: &Url) -> Result<(), RouterError> {
    if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some() {
        return Err(RouterError::invalid(
            "attachment URLs must use HTTPS and cannot contain credentials",
            "messages.content.file.file_data",
        ));
    }
    let host = url.host_str().unwrap_or_default().trim_end_matches('.');
    if host == "localhost" || host.ends_with(".localhost") {
        return Err(RouterError::invalid(
            "attachment URL host is not public",
            "messages.content.file.file_data",
        ));
    }
    Ok(())
}

fn is_pdf(bytes: &[u8]) -> bool {
    bytes.starts_with(b"%PDF-")
        || infer::get(bytes).is_some_and(|kind| kind.mime_type() == "application/pdf")
}

fn file_too_large() -> RouterError {
    RouterError::new(
        http::StatusCode::PAYLOAD_TOO_LARGE,
        "PDF exceeds the 20 MiB limit",
        "invalid_request_error",
        "file_too_large",
    )
}

#[cfg(test)]
mod tests {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use router_core::{Capabilities, RouterError};
    use router_protocol::ChatCompletionRequest;
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::{prepare_pdf_fallback, read_download};

    /// A one-page PDF drawing `content`, with a correct cross-reference table.
    fn pdf(content: &str) -> Vec<u8> {
        let objects = [
            "<</Type/Catalog/Pages 2 0 R>>".to_owned(),
            "<</Type/Pages/Kids[3 0 R]/Count 1>>".to_owned(),
            "<</Type/Page/Parent 2 0 R/MediaBox[0 0 200 200]/Contents 4 0 R\
             /Resources<</Font<</F1 5 0 R>>>>>>"
                .to_owned(),
            format!(
                "<</Length {}>>\nstream\n{content}\nendstream",
                content.len()
            ),
            "<</Type/Font/Subtype/Type1/BaseFont/Helvetica>>".to_owned(),
        ];
        let mut bytes = b"%PDF-1.4\n".to_vec();
        let mut offsets = Vec::new();
        for (index, object) in objects.iter().enumerate() {
            offsets.push(bytes.len());
            bytes.extend_from_slice(format!("{} 0 obj\n{object}\nendobj\n", index + 1).as_bytes());
        }
        let table = bytes.len();
        bytes.extend_from_slice(b"xref\n0 6\n0000000000 65535 f \n");
        for offset in offsets {
            bytes.extend_from_slice(format!("{offset:010} 00000 n \n").as_bytes());
        }
        bytes.extend_from_slice(
            format!("trailer\n<</Size 6/Root 1 0 R>>\nstartxref\n{table}\n%%EOF\n").as_bytes(),
        );
        bytes
    }

    const READABLE: &str = "BT /F1 12 Tf 20 100 Td (Quarterly figures) Tj ET";
    /// Text shown as a name, which the PDF reader does not survive; its
    /// complaint quotes the operand.
    const UNREADABLE: &str = "BT /F1 12 Tf 20 100 Td /PatientRecord Tj ET";

    async fn prepared(file_data: String) -> Result<String, RouterError> {
        let mut request: ChatCompletionRequest = serde_json::from_value(json!({
            "model": "p/m", "messages": [{"role": "user", "content": [
                {"type": "file", "file": {"filename": "q3.pdf", "file_data": file_data}}
            ]}]
        }))
        .unwrap();
        prepare_pdf_fallback(&mut request, Capabilities::default()).await?;
        Ok(
            serde_json::to_value(&request).unwrap()["messages"][0]["content"][0]["text"]
                .as_str()
                .unwrap()
                .to_owned(),
        )
    }

    #[tokio::test]
    async fn a_data_url_may_name_its_file_beside_the_type() {
        let data = STANDARD.encode(pdf(READABLE));
        for prefix in [
            "data:application/pdf;base64,",
            "data:application/pdf;name=q3.pdf;base64,",
            "data:Application/PDF;base64,",
            "",
        ] {
            let text = prepared(format!("{prefix}{data}")).await.unwrap();
            assert!(text.contains("Quarterly figures"), "{prefix}: {text}");
        }
        let error = prepared(format!("data:image/png;base64,{data}"))
            .await
            .unwrap_err();
        assert_eq!(error.status, http::StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn a_pdf_the_reader_breaks_on_is_refused_as_unreadable() {
        let data = STANDARD.encode(pdf(UNREADABLE));
        let error = prepared(format!("data:application/pdf;base64,{data}"))
            .await
            .unwrap_err();
        assert_eq!(error.status, http::StatusCode::BAD_REQUEST);
        assert_eq!(
            error.body.message,
            "PDF text extraction failed; use a model with native PDF support"
        );
    }

    /// Runs the test above in a process of its own to read what it printed.
    #[test]
    fn a_pdf_the_reader_breaks_on_is_not_quoted_in_the_logs() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "attachment::tests::a_pdf_the_reader_breaks_on_is_refused_as_unreadable",
                "--nocapture",
            ])
            .output()
            .unwrap();
        let printed = String::from_utf8_lossy(&output.stdout).into_owned()
            + &String::from_utf8_lossy(&output.stderr);
        assert!(printed.contains("1 passed"), "{printed}");
        assert!(!printed.contains("PatientRecord"), "{printed}");
    }

    /// What the router makes of an attachment server answering `raw`.
    async fn downloaded(raw: &'static str) -> Result<Vec<u8>, RouterError> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 2048];
            let _ = socket.read(&mut request).await.unwrap();
            socket.write_all(raw.as_bytes()).await.unwrap();
        });
        let response = reqwest::get(format!("http://{address}/a.pdf"))
            .await
            .unwrap();
        read_download(response).await
    }

    #[tokio::test]
    async fn a_link_that_cannot_be_downloaded_is_the_callers_to_fix() {
        for raw in [
            "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n",
            "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n",
            "HTTP/1.1 200 OK\r\ncontent-length: 50\r\n\r\n%PDF-cut",
        ] {
            let error = downloaded(raw).await.unwrap_err();
            // Nothing about the model's provider: its circuit stays as it is
            // and no other target is tried with the same link.
            assert_eq!(error.status, http::StatusCode::BAD_REQUEST, "{raw}");
            assert!(!error.retryable && error.upstream_failure.is_none());
            assert_eq!(
                error.body.param.as_deref(),
                Some("messages.content.file.file_data")
            );
        }
        let whole = downloaded("HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\n%PDF-").await;
        assert_eq!(whole.unwrap(), b"%PDF-");
    }
}
