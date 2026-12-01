use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use md5::{Digest as Md5Digest, Md5};
use regex::Regex;
use reqwest::cookie::Jar;
use reqwest::header::{
    HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, LOCATION, PROXY_AUTHENTICATE,
    PROXY_AUTHORIZATION, RANGE, REFERER, USER_AGENT, WWW_AUTHENTICATE,
};
use reqwest::{Client, Method, Response, StatusCode};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::ring::default_provider;
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, CryptoProvider};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, Error as RustlsError, SignatureScheme};
use rustls_platform_verifier::Verifier as PlatformVerifier;
use sha2::Sha256;
use std::fmt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use url::Url;
use x509_parser::prelude::FromDer;

const MAX_REDIRECT_HOPS: usize = 12;
pub const DEFAULT_USER_AGENT: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:131.0) Gecko/20100101 Firefox/131.0";

#[derive(Debug, Clone, Default)]
pub struct HttpTaskOverrides {
    pub username: Option<String>,
    pub password: Option<String>,
    pub approved_cert_host: Option<String>,
    pub approved_cert_sha256: Option<String>,
    pub allow_insecure_redirect: bool,
}

#[derive(Debug, Clone)]
pub enum HttpError {
    AuthRequired {
        host: String,
        realm: Option<String>,
        is_proxy: bool,
        wrong_credentials: bool,
        previous_username: String,
    },
    UntrustedSsl {
        host: String,
        url: String,
        reason: String,
        cert_sha256: Option<String>,
        cert_subject: Option<String>,
        cert_issuer: Option<String>,
    },
    InsecureRedirect {
        from_url: String,
        to_url: String,
        target_host: String,
    },
    RemoteFileNotFound {
        code: u16,
        message: String,
    },
    MultiSegmentRejected {
        code: u16,
        message: String,
    },
    TransientRetryable {
        delay_ms: Option<u64>,
        message: String,
    },
    Fatal(String),
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AuthRequired { host, .. } => write!(f, "Authentication required for {}", host),
            Self::UntrustedSsl { host, reason, .. } => {
                write!(f, "Unverified TLS certificate for {}: {}", host, reason)
            }
            Self::InsecureRedirect { target_host, .. } => {
                write!(f, "Redirecting from HTTPS to insecure HTTP ({})", target_host)
            }
            Self::RemoteFileNotFound { message, .. } => write!(f, "{}", message),
            Self::MultiSegmentRejected { message, .. } => write!(f, "{}", message),
            Self::TransientRetryable { message, .. } => write!(f, "{}", message),
            Self::Fatal(msg) => write!(f, "{}", msg),
        }
    }
}

#[derive(Debug, Clone)]
struct CapturedCertFailure {
    reason: String,
    cert_sha256: Option<String>,
    cert_subject: Option<String>,
    cert_issuer: Option<String>,
}

#[derive(Debug)]
struct TaskAwareServerCertVerifier {
    inner: Arc<PlatformVerifier>,
    provider: Arc<CryptoProvider>,
    approved_host: Option<String>,
    approved_sha256: Option<String>,
    last_failure: Arc<Mutex<Option<CapturedCertFailure>>>,
}

impl TaskAwareServerCertVerifier {
    fn new(
        provider: Arc<CryptoProvider>,
        overrides: &HttpTaskOverrides,
        last_failure: Arc<Mutex<Option<CapturedCertFailure>>>,
    ) -> Result<Self, String> {
        let inner = PlatformVerifier::new(provider.clone())
            .map_err(|e| format!("Platform TLS verifier error: {}", e))?;
        Ok(Self {
            inner: Arc::new(inner),
            provider,
            approved_host: overrides.approved_cert_host.clone(),
            approved_sha256: overrides.approved_cert_sha256.clone(),
            last_failure,
        })
    }

    fn is_approved_pin(&self, server_name: &ServerName<'_>, leaf_sha: &str) -> bool {
        let Some(ref approved_host) = self.approved_host else {
            return false;
        };
        let Some(ref approved_sha) = self.approved_sha256 else {
            return false;
        };
        let host_str = match server_name {
            ServerName::DnsName(dns) => dns.as_ref().to_string(),
            ServerName::IpAddress(ip) => std::net::IpAddr::from(*ip).to_string(),
            _ => return false,
        };
        hosts_match(&host_str, approved_host) && leaf_sha.eq_ignore_ascii_case(approved_sha)
    }
}

impl ServerCertVerifier for TaskAwareServerCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(verified) => Ok(verified),
            Err(err) => {
                let leaf_sha = sha256_colon_hex(end_entity.as_ref());
                if self.is_approved_pin(server_name, &leaf_sha) {
                    return Ok(ServerCertVerified::assertion());
                }

                let (subject, issuer) = extract_cert_subject_issuer(end_entity.as_ref());
                let reason = classify_rustls_error(&err);
                if let Ok(mut guard) = self.last_failure.lock() {
                    *guard = Some(CapturedCertFailure {
                        reason,
                        cert_sha256: Some(leaf_sha),
                        cert_subject: subject,
                        cert_issuer: issuer,
                    });
                }
                Err(err)
            }
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

pub struct HttpSecurityHelper {
    cookie_jar: Arc<Jar>,
    provider: Arc<CryptoProvider>,
    digest_nonce_counter: AtomicU32,
}

impl HttpSecurityHelper {
    pub fn new() -> Self {
        Self {
            cookie_jar: Arc::new(Jar::default()),
            provider: Arc::new(default_provider()),
            digest_nonce_counter: AtomicU32::new(1),
        }
    }

    pub fn build_client(
        &self,
        overrides: &HttpTaskOverrides,
    ) -> Result<(Client, Arc<Mutex<Option<CapturedCertFailure>>>), HttpError> {
        let last_failure = Arc::new(Mutex::new(None));
        let verifier = TaskAwareServerCertVerifier::new(
            self.provider.clone(),
            overrides,
            last_failure.clone(),
        )
        .map_err(HttpError::Fatal)?;

        let tls_config = ClientConfig::builder_with_provider(self.provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| HttpError::Fatal(format!("TLS protocol setup failed: {}", e)))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_no_client_auth();

        let client = Client::builder()
            .use_preconfigured_tls(tls_config)
            .cookie_provider(self.cookie_jar.clone())
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(20))
            .read_timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| HttpError::Fatal(format!("HTTP client build failed: {}", e)))?;

        Ok((client, last_failure))
    }

    pub async fn execute_guarded(
        &self,
        initial_url: &str,
        initial_method: Method,
        range_header: Option<String>,
        overrides: &HttpTaskOverrides,
    ) -> Result<Response, HttpError> {
        let (client, last_failure) = self.build_client(overrides)?;

        let mut current_url = Url::parse(initial_url)
            .map_err(|e| HttpError::Fatal(format!("Invalid URL: {}", e)))?;
        let mut current_method = initial_method;
        let mut auth_header_value: Option<String> = None;
        let mut proxy_auth_header_value: Option<String> = None;
        let mut tried_credentials = false;
        let mut referer_url: Option<String> = None;
        let mut hop: usize = 0;

        loop {
            if let Ok(mut guard) = last_failure.lock() {
                *guard = None;
            }

            let mut headers = HeaderMap::new();
            headers.insert(USER_AGENT, HeaderValue::from_static(DEFAULT_USER_AGENT));
            headers.insert(ACCEPT, HeaderValue::from_static("*/*"));
            if let Some(ref range) = range_header {
                if let Ok(val) = HeaderValue::from_str(range) {
                    headers.insert(RANGE, val);
                }
            }
            if let Some(ref ref_str) = referer_url {
                if let Ok(val) = HeaderValue::from_str(ref_str) {
                    headers.insert(REFERER, val);
                }
            }
            if let Some(ref auth_val) = auth_header_value {
                if let Ok(val) = HeaderValue::from_str(auth_val) {
                    headers.insert(AUTHORIZATION, val);
                }
            }
            if let Some(ref proxy_val) = proxy_auth_header_value {
                if let Ok(val) = HeaderValue::from_str(proxy_val) {
                    headers.insert(PROXY_AUTHORIZATION, val);
                }
            }

            let response = match client
                .request(current_method.clone(), current_url.clone())
                .headers(headers)
                .send()
                .await
            {
                Ok(resp) => resp,
                Err(err) => {
                    if let Ok(mut guard) = last_failure.lock() {
                        if let Some(cert_err) = guard.take() {
                            return Err(HttpError::UntrustedSsl {
                                host: current_url.host_str().unwrap_or_default().to_string(),
                                url: current_url.to_string(),
                                reason: cert_err.reason,
                                cert_sha256: cert_err.cert_sha256,
                                cert_subject: cert_err.cert_subject,
                                cert_issuer: cert_err.cert_issuer,
                            });
                        }
                    }
                    if err.is_timeout() || err.is_connect() {
                        return Err(HttpError::TransientRetryable {
                            delay_ms: None,
                            message: err.to_string(),
                        });
                    }
                    return Err(HttpError::Fatal(err.to_string()));
                }
            };

            let status = response.status();
            let code = status.as_u16();

            if matches!(code, 301 | 302 | 303 | 307 | 308) {
                let location = response
                    .headers()
                    .get(LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string());
                drop(response);

                let Some(loc) = location.filter(|s| !s.trim().is_empty()) else {
                    return Err(HttpError::Fatal(format!(
                        "HTTP {} redirect missing Location header",
                        code
                    )));
                };

                let next_url = current_url
                    .join(&loc)
                    .map_err(|e| HttpError::Fatal(format!("Invalid redirect target: {}", e)))?;

                if hop >= MAX_REDIRECT_HOPS {
                    return Err(HttpError::Fatal(format!(
                        "Too many redirects ({})",
                        MAX_REDIRECT_HOPS
                    )));
                }

                if current_url.scheme() == "https"
                    && next_url.scheme() == "http"
                    && !overrides.allow_insecure_redirect
                {
                    return Err(HttpError::InsecureRedirect {
                        from_url: current_url.to_string(),
                        to_url: next_url.to_string(),
                        target_host: next_url.host_str().unwrap_or_default().to_string(),
                    });
                }

                let same_origin = current_url.scheme() == next_url.scheme()
                    && current_url
                        .host_str()
                        .unwrap_or_default()
                        .eq_ignore_ascii_case(next_url.host_str().unwrap_or_default())
                    && current_url.port_or_known_default()
                        == next_url.port_or_known_default();

                if !same_origin {
                    auth_header_value = None;
                    proxy_auth_header_value = None;
                }

                if code == 303 && current_method != Method::HEAD {
                    current_method = Method::GET;
                } else if (code == 301 || code == 302)
                    && current_method != Method::GET
                    && current_method != Method::HEAD
                {
                    current_method = Method::GET;
                }

                referer_url = Some(current_url.to_string());
                current_url = next_url;
                hop += 1;
                continue;
            }

            if status == StatusCode::UNAUTHORIZED || status == StatusCode::PROXY_AUTHENTICATION_REQUIRED {
                let is_proxy = status == StatusCode::PROXY_AUTHENTICATION_REQUIRED;
                let challenge_header = response
                    .headers()
                    .get(if is_proxy {
                        PROXY_AUTHENTICATE
                    } else {
                        WWW_AUTHENTICATE
                    })
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string());
                let realm = challenge_header
                    .as_deref()
                    .and_then(|h| parse_auth_param(h, "realm"));
                drop(response);

                let user = overrides.username.as_deref().unwrap_or_default();
                let pass = overrides.password.as_deref().unwrap_or_default();
                if !tried_credentials && (!user.is_empty() || !pass.is_empty()) {
                    tried_credentials = true;
                    let uri_path = match current_url.query() {
                        Some(q) => format!("{}?{}", current_url.path(), q),
                        None => current_url.path().to_string(),
                    };
                    let uri_path = if uri_path.is_empty() {
                        "/".to_string()
                    } else {
                        uri_path
                    };
                    if let Some(auth_val) = self.build_auth_header(
                        challenge_header.as_deref(),
                        user,
                        pass,
                        current_method.as_str(),
                        &uri_path,
                    ) {
                        if is_proxy {
                            proxy_auth_header_value = Some(auth_val);
                        } else {
                            auth_header_value = Some(auth_val);
                        }
                        continue;
                    }
                }

                return Err(HttpError::AuthRequired {
                    host: current_url.host_str().unwrap_or_default().to_string(),
                    realm,
                    is_proxy,
                    wrong_credentials: tried_credentials,
                    previous_username: user.to_string(),
                });
            }

            return Ok(response);
        }
    }

    fn build_auth_header(
        &self,
        challenge: Option<&str>,
        username: &str,
        password: &str,
        method: &str,
        uri_path: &str,
    ) -> Option<String> {
        let Some(challenge_header) = challenge else {
            return Some(basic_auth_header(username, password));
        };
        if challenge_header.to_ascii_lowercase().starts_with("basic") {
            return Some(basic_auth_header(username, password));
        }
        if challenge_header.to_ascii_lowercase().starts_with("digest") {
            let realm = parse_auth_param(challenge_header, "realm")?;
            let nonce = parse_auth_param(challenge_header, "nonce")?;
            let qop = parse_auth_param(challenge_header, "qop");
            let opaque = parse_auth_param(challenge_header, "opaque");
            let algorithm =
                parse_auth_param(challenge_header, "algorithm").unwrap_or_else(|| "MD5".to_string());
            if !algorithm.to_ascii_uppercase().starts_with("MD5") {
                return Some(basic_auth_header(username, password));
            }
            let seq = self.digest_nonce_counter.fetch_add(1, Ordering::Relaxed);
            let cnonce = format!("{:08x}", seq.wrapping_mul(2_654_435_761));
            let nc = "00000001";
            let ha1_base = md5_hex(&format!("{}:{}:{}", username, realm, password));
            let ha1 = if algorithm.eq_ignore_ascii_case("MD5-sess") {
                md5_hex(&format!("{}:{}:{}", ha1_base, nonce, cnonce))
            } else {
                ha1_base
            };
            let ha2 = md5_hex(&format!("{}:{}", method, uri_path));
            let has_auth_qop = qop
                .as_deref()
                .map(|q| q.split(',').any(|part| part.trim().eq_ignore_ascii_case("auth")))
                .unwrap_or(false);
            let response_digest = if has_auth_qop {
                md5_hex(&format!("{}:{}:{}:{}:auth:{}", ha1, nonce, nc, cnonce, ha2))
            } else {
                md5_hex(&format!("{}:{}:{}", ha1, nonce, ha2))
            };
            let mut out = format!(
                "Digest username=\"{}\", realm=\"{}\", nonce=\"{}\", uri=\"{}\", response=\"{}\"",
                username, realm, nonce, uri_path, response_digest
            );
            if has_auth_qop {
                out.push_str(&format!(", qop=auth, nc={}, cnonce=\"{}\"", nc, cnonce));
            }
            if let Some(op) = opaque {
                out.push_str(&format!(", opaque=\"{}\"", op));
            }
            return Some(out);
        }
        Some(basic_auth_header(username, password))
    }
}

fn basic_auth_header(username: &str, password: &str) -> String {
    let raw = format!("{}:{}", username, password);
    format!("Basic {}", BASE64_STANDARD.encode(raw.as_bytes()))
}

fn md5_hex(input: &str) -> String {
    let mut hasher = Md5::new();
    hasher.update(input.as_bytes());
    let res = hasher.finalize();
    res.iter().map(|b| format!("{:02x}", b)).collect()
}

fn sha256_colon_hex(der: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(der);
    let digest = hasher.finalize();
    digest
        .iter()
        .map(|b| format!("{:02X}", b))
        .collect::<Vec<_>>()
        .join(":")
}

fn extract_cert_subject_issuer(der: &[u8]) -> (Option<String>, Option<String>) {
    match x509_parser::certificate::X509Certificate::from_der(der) {
        Ok((_, cert)) => (
            Some(cert.subject().to_string()),
            Some(cert.issuer().to_string()),
        ),
        Err(_) => (None, None),
    }
}

fn classify_rustls_error(err: &RustlsError) -> String {
    let msg = err.to_string();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("expired") {
        "Server certificate has expired".to_string()
    } else if lower.contains("notvalidyet") || lower.contains("not valid yet") {
        "Server certificate is not valid yet".to_string()
    } else if lower.contains("notvalidforname") || lower.contains("hostname") {
        "Certificate hostname does not match this server".to_string()
    } else if lower.contains("unknownissuer") || lower.contains("self signed") {
        "Certificate issuer is not trusted by the operating system".to_string()
    } else if !msg.trim().is_empty() {
        msg
    } else {
        "Unverified SSL/TLS certificate".to_string()
    }
}

fn hosts_match(a: &str, b: &str) -> bool {
    a.trim_end_matches('.').eq_ignore_ascii_case(b.trim_end_matches('.'))
}

fn parse_auth_param(header: &str, key: &str) -> Option<String> {
    let quoted_re = Regex::new(&format!(r#"(?i){}\s*=\s*"([^"]*)""#, regex::escape(key))).ok()?;
    if let Some(caps) = quoted_re.captures(header) {
        return caps.get(1).map(|m| m.as_str().to_string());
    }
    let unquoted_re =
        Regex::new(&format!(r#"(?i){}\s*=\s*([^\s,]+)"#, regex::escape(key))).ok()?;
    unquoted_re
        .captures(header)
        .and_then(|caps| caps.get(1).map(|m| m.as_str().to_string()))
}
