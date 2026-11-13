use crate::analyzer::options::FileResourcePathHelper;
use std::vec::Vec;

use log::warn;
use once_cell::sync::Lazy;
use serde_json as json;
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};
use tokio::runtime::Runtime;
use tonic::transport::Channel;
#[cfg(feature = "analyzer-remote-tls")]
use tonic::transport::{Certificate, ClientTlsConfig, Identity};

use tokenizer::tokenization_request::Parameter;
use tokenizer::tokenizer_client::TokenizerClient;
use tokenizer::TokenizationRequest;

use crate::error::TantivyBindingError;

// Enabling both would also turn on tonic's own TLS check, which rejects https
// URIs passed through connect_with_connector.
#[cfg(all(
    feature = "analyzer-remote-tls",
    feature = "analyzer-remote-tls-openssl"
))]
compile_error!(
    "analyzer-remote-tls and analyzer-remote-tls-openssl are mutually exclusive; build with --no-default-features to use analyzer-remote-tls-openssl"
);

pub mod tokenizer {
    include!("../gen/milvus.proto.tokenizer.rs");
}

static TOKIO_RT: Lazy<Runtime> =
    Lazy::new(|| Runtime::new().expect("Failed to create Tokio runtime"));

#[derive(Clone)]
pub struct GrpcTokenizer {
    endpoint: String,
    parameters: Vec<Parameter>,
    client: TokenizerClient<Channel>,
    default_tokens: Vec<Token>,
}

#[derive(Clone)]
pub struct GrpcTokenStream {
    tokens: Vec<Token>,
    index: usize,
}

const ENDPOINTKEY: &str = "endpoint";
const PARAMTERSKEY: &str = "parameters";
#[cfg(any(
    feature = "analyzer-remote-tls",
    feature = "analyzer-remote-tls-openssl"
))]
const TLSKEY: &str = "tls";
const DEFAULTTOKENSKEY: &str = "default_tokens";

impl TokenStream for GrpcTokenStream {
    fn advance(&mut self) -> bool {
        if self.index < self.tokens.len() {
            self.index += 1;
            true
        } else {
            false
        }
    }

    fn token(&self) -> &Token {
        &self.tokens[self.index - 1]
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.tokens[self.index - 1]
    }
}

impl GrpcTokenizer {
    pub fn from_json(
        params: &json::Map<String, json::Value>,
        helper: &FileResourcePathHelper,
    ) -> crate::error::Result<GrpcTokenizer> {
        let endpoint = params
            .get(ENDPOINTKEY)
            .ok_or(TantivyBindingError::InvalidArgument(
                "grpc tokenizer must set endpoint".to_string(),
            ))?
            .as_str()
            .ok_or(TantivyBindingError::InvalidArgument(
                "grpc tokenizer endpoint must be string".to_string(),
            ))?;
        if endpoint.is_empty() {
            return Err(TantivyBindingError::InvalidArgument(
                "grpc tokenizer endpoint must not be empty".to_string(),
            ));
        }
        // validate endpoint
        if !endpoint.starts_with("http://") && !endpoint.starts_with("https://") {
            return Err(TantivyBindingError::InvalidArgument(
                "grpc tokenizer endpoint must start with http:// or https://".to_string(),
            ));
        }
        #[cfg(not(any(
            feature = "analyzer-remote-tls",
            feature = "analyzer-remote-tls-openssl"
        )))]
        if endpoint.starts_with("https://") {
            return Err(TantivyBindingError::InvalidArgument(
                "grpc tokenizer https endpoints require the analyzer-remote-tls or analyzer-remote-tls-openssl feature, and neither is enabled in this build".to_string(),
            ));
        }

        let default_tokens = if let Some(val) = params.get(DEFAULTTOKENSKEY) {
            if let Some(arr) = val.as_array() {
                let mut offset = 0;
                let mut position = 0;
                arr.iter()
                    .filter_map(|v| v.as_str())
                    .map(|text| {
                        let start = offset;
                        let end = start + text.len();
                        offset = end + 1;
                        let token = Token {
                            offset_from: start,
                            offset_to: end,
                            position,
                            text: text.to_string(),
                            position_length: text.chars().count(),
                        };
                        position += 1;
                        token
                    })
                    .collect()
            } else {
                warn!("grpc tokenizer default_tokens must be an array. ignoring.");
                vec![]
            }
        } else {
            vec![]
        };

        let mut parameters = vec![];
        if let Some(val) = params.get(PARAMTERSKEY) {
            if !val.is_array() {
                return Err(TantivyBindingError::InvalidArgument(format!(
                    "grpc tokenizer parameters must be array"
                )));
            }
            for param in val.as_array().unwrap() {
                if !param.is_object() {
                    return Err(TantivyBindingError::InvalidArgument(format!(
                        "grpc tokenizer parameters item must be object"
                    )));
                }
                let param = param.as_object().unwrap();
                let key = param
                    .get("key")
                    .ok_or(TantivyBindingError::InvalidArgument(
                        "grpc tokenizer parameters item must have key".to_string(),
                    ))?
                    .as_str()
                    .ok_or(TantivyBindingError::InvalidArgument(
                        "grpc tokenizer parameters item key must be string".to_string(),
                    ))?;
                let mut values: Vec<String> = vec![];
                let ori_values = param
                    .get("values")
                    .ok_or(TantivyBindingError::InvalidArgument(
                        "grpc tokenizer parameters item must have values".to_string(),
                    ))?
                    .as_array()
                    .ok_or(TantivyBindingError::InvalidArgument(
                        "grpc tokenizer parameters item values must be array".to_string(),
                    ))?;

                for v in ori_values {
                    if !v.is_string() {
                        return Err(TantivyBindingError::InvalidArgument(format!(
                            "grpc tokenizer parameters item value {} is not string",
                            v,
                        )));
                    }
                    values.push(v.as_str().unwrap().to_string());
                }

                parameters.push(Parameter {
                    key: key.to_string(),
                    values: values,
                });
            }
        }

        let channel_endpoint =
            tonic::transport::Endpoint::new(endpoint.to_string()).map_err(|_| {
                TantivyBindingError::InvalidArgument("grpc tokenizer endpoint is invalid".into())
            })?;
        #[cfg(feature = "analyzer-remote-tls")]
        let channel_endpoint = if endpoint.starts_with("https://") {
            let domain = endpoint_domain(endpoint);
            let config = build_tls_config(params.get(TLSKEY), domain, helper)?;
            channel_endpoint.tls_config(config).map_err(|_| {
                TantivyBindingError::InvalidArgument(
                    "grpc tokenizer TLS configuration is invalid".into(),
                )
            })?
        } else {
            channel_endpoint
        };
        #[cfg(feature = "analyzer-remote-tls-openssl")]
        let openssl_connector = if endpoint.starts_with("https://") {
            let domain = endpoint_domain(endpoint);
            let settings = read_tls_settings(params.get(TLSKEY), domain, helper)?;
            Some(super::grpc_openssl::connector(settings)?)
        } else {
            None
        };
        let channel = match TOKIO_RT.block_on(async {
            #[cfg(feature = "analyzer-remote-tls-openssl")]
            if let Some(connector) = openssl_connector {
                return channel_endpoint.connect_with_connector(connector).await;
            }
            channel_endpoint.connect().await
        }) {
            Ok(client) => client,
            Err(e) => {
                warn!(
                    "failed to connect to gRPC server: {}, error: {}",
                    endpoint, e
                );
                return Err(TantivyBindingError::InvalidArgument(format!(
                    "failed to connect to gRPC server: {}, error: {}",
                    endpoint, e
                )));
            }
        };

        // Create a new gRPC client using the channel
        let client = TokenizerClient::new(channel);

        Ok(GrpcTokenizer {
            endpoint: endpoint.to_string(),
            parameters: parameters,
            client: client,
            default_tokens: default_tokens,
        })
    }

    fn tokenize(&self, text: &str) -> Vec<Token> {
        let request = tonic::Request::new(TokenizationRequest {
            text: text.to_string(),
            parameters: self.parameters.clone(),
        });

        let mut client = self.client.clone();

        // gRPC client works asynchronously using the Tokio runtime.
        // It requires the Tokio runtime to create a gRPC client and send requests.
        // Use the Tokio runtime to send gRPC requests asynchronously and wait for responses.
        tokio::task::block_in_place(|| {
            TOKIO_RT.block_on(async {
                match client.tokenize(request).await {
                    Ok(resp) => {
                        let ori_tokens = resp.into_inner().tokens;
                        let mut tokens = Vec::with_capacity(ori_tokens.len());
                        for token in ori_tokens {
                            tokens.push(Token {
                                offset_from: token.offset_from as usize,
                                offset_to: token.offset_to as usize,
                                position: token.position as usize,
                                text: token.text,
                                position_length: token.position_length as usize,
                            });
                        }
                        tokens
                    }
                    Err(e) => {
                        warn!("gRPC tokenizer request error: {}", e);
                        self.default_tokens.clone()
                    }
                }
            })
        })
    }
}

impl Tokenizer for GrpcTokenizer {
    type TokenStream<'a> = GrpcTokenStream;

    fn token_stream(&mut self, text: &str) -> GrpcTokenStream {
        let tokens = self.tokenize(text);
        GrpcTokenStream { tokens, index: 0 }
    }
}

#[cfg(any(
    feature = "analyzer-remote-tls",
    feature = "analyzer-remote-tls-openssl"
))]
fn endpoint_domain(endpoint: &str) -> String {
    url::Url::parse(endpoint)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .unwrap_or_else(|| endpoint.to_string())
}

/// The `tls` settings of an https:// endpoint, with the certificate files
/// already read through the file access helper. Both TLS backends build their
/// client configuration from this, so they read the same files under the same
/// rules.
#[cfg(any(
    feature = "analyzer-remote-tls",
    feature = "analyzer-remote-tls-openssl"
))]
pub(super) struct TlsSettings {
    pub(super) domain: String,
    pub(super) ca_cert: Option<Vec<u8>>,
    /// The client certificate chain and private key, both PEM.
    pub(super) identity: Option<(Vec<u8>, Vec<u8>)>,
}

#[cfg(feature = "analyzer-remote-tls")]
fn build_tls_config(
    tls: Option<&json::Value>,
    endpoint_domain: String,
    helper: &FileResourcePathHelper,
) -> crate::error::Result<ClientTlsConfig> {
    let settings = read_tls_settings(tls, endpoint_domain, helper)?;
    let mut config = ClientTlsConfig::new().domain_name(settings.domain);
    if let Some(ca) = settings.ca_cert {
        config = config.ca_certificate(Certificate::from_pem(ca));
    }
    if let Some((cert, key)) = settings.identity {
        config = config.identity(Identity::from_pem(cert, key));
    }
    Ok(config)
}

#[cfg(any(
    feature = "analyzer-remote-tls",
    feature = "analyzer-remote-tls-openssl"
))]
pub(super) fn read_tls_settings(
    tls: Option<&json::Value>,
    endpoint_domain: String,
    helper: &FileResourcePathHelper,
) -> crate::error::Result<TlsSettings> {
    let enforce_file_access = helper.enforce_file_access;
    let without_files = |domain| TlsSettings {
        domain,
        ca_cert: None,
        identity: None,
    };
    let Some(tls) = tls else {
        return Ok(without_files(endpoint_domain));
    };
    let Some(tls) = tls.as_object() else {
        if !enforce_file_access {
            return Ok(without_files(endpoint_domain));
        }
        return Err(TantivyBindingError::InvalidArgument(
            "grpc tokenizer tls must be an object".into(),
        ));
    };
    if enforce_file_access && tls.contains_key("client_cert") != tls.contains_key("client_key") {
        return Err(TantivyBindingError::InvalidArgument(
            "grpc tokenizer TLS client_cert and client_key must be supplied together".into(),
        ));
    }
    let read = |key: &str| -> crate::error::Result<Option<Vec<u8>>> {
        let Some(value) = tls.get(key) else {
            return Ok(None);
        };
        // Persisted definitions retain the old optional TLS file selection.
        if !enforce_file_access {
            return Ok(value
                .as_str()
                .and_then(|path| helper.read_tls_file(path).ok()));
        }
        let path = value.as_str().filter(|p| !p.is_empty()).ok_or_else(|| {
            TantivyBindingError::InvalidArgument(
                "grpc tokenizer TLS file path must be a non-empty string".into(),
            )
        })?;
        helper.read_tls_file(path).map(Some)
    };
    let domain = tls
        .get("domain")
        .and_then(json::Value::as_str)
        .map(str::to_owned)
        .unwrap_or(endpoint_domain);
    let ca_cert = read("ca_cert")?;
    let mut identity = None;
    if enforce_file_access
        || (tls
            .get("client_cert")
            .and_then(json::Value::as_str)
            .is_some()
            && tls
                .get("client_key")
                .and_then(json::Value::as_str)
                .is_some())
    {
        if let (Some(cert), Some(key)) = (read("client_cert")?, read("client_key")?) {
            if enforce_file_access || (!cert.is_empty() && !key.is_empty()) {
                identity = Some((cert, key));
            }
        }
    }
    Ok(TlsSettings {
        domain,
        ca_cert,
        identity,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[cfg(any(
        feature = "analyzer-remote-tls",
        feature = "analyzer-remote-tls-openssl"
    ))]
    #[test]
    fn restore_ignores_legacy_optional_tls_settings() {
        let mut helper = FileResourcePathHelper::from_json("", false).unwrap();
        for tls in [json!(null), json!(42), json!({"ca_cert": false})] {
            helper.enforce_file_access = false;
            assert!(read_tls_settings(Some(&tls), "localhost".into(), &helper).is_ok());
            helper.enforce_file_access = true;
            assert!(read_tls_settings(Some(&tls), "localhost".into(), &helper).is_err());
        }
    }

    #[cfg(any(
        feature = "analyzer-remote-tls",
        feature = "analyzer-remote-tls-openssl"
    ))]
    #[test]
    fn tls_settings_read_files_through_the_helper() {
        let dir = tempfile::TempDir::new().unwrap();
        let file = |name: &str, contents: &str| {
            let path = dir.path().join(name);
            std::fs::write(&path, contents).unwrap();
            path.to_str().unwrap().to_string()
        };
        let (ca, cert, key, empty) = (
            file("ca.pem", "ca"),
            file("client.pem", "cert"),
            file("client.key", "key"),
            file("empty.key", ""),
        );
        let outside_file = tempfile::NamedTempFile::new().unwrap();
        let outside = outside_file.path().to_str().unwrap().to_string();
        let mut helper = FileResourcePathHelper::from_json("", true).unwrap();
        helper.test_root = Some(dir.path().to_path_buf());
        let settings = |helper: &FileResourcePathHelper, tls: json::Value| {
            read_tls_settings(Some(&tls), "endpoint.test".into(), helper)
        };

        // New definitions: files come from the allowed directory, and the
        // client certificate and key come as a pair.
        let s = settings(
            &helper,
            json!({"ca_cert": ca, "client_cert": cert, "client_key": key, "domain": "other.test"}),
        )
        .unwrap();
        assert_eq!(s.domain, "other.test");
        assert_eq!(s.ca_cert.as_deref(), Some(&b"ca"[..]));
        assert_eq!(s.identity, Some((b"cert".to_vec(), b"key".to_vec())));
        assert_eq!(
            settings(&helper, json!({})).unwrap().domain,
            "endpoint.test"
        );
        assert!(settings(&helper, json!({"ca_cert": outside})).is_err());
        assert!(settings(&helper, json!({"client_cert": cert})).is_err());

        // Persisted definitions keep the old optional file selection.
        helper.enforce_file_access = false;
        let s = settings(&helper, json!({"ca_cert": "/nonexistent/ca.pem"})).unwrap();
        assert!(s.ca_cert.is_none());
        assert!(settings(&helper, json!({"client_cert": cert}))
            .unwrap()
            .identity
            .is_none());
        assert!(
            settings(&helper, json!({"client_cert": cert, "client_key": empty}))
                .unwrap()
                .identity
                .is_none()
        );
    }

    #[test]
    fn test_grpc_tokenizer_from_json_success() {
        let params = json!({
            "endpoint": "http://localhost:50051",
            "parameters": [
                {
                    "key": "lang",
                    "values": ["en"]
                }
            ]
        });

        let map = params.as_object().unwrap();
        let tokenizer = GrpcTokenizer::from_json(
            map,
            &FileResourcePathHelper::from_json(r#"{"check_file_access":true}"#, false).unwrap(),
        );

        assert!(tokenizer.is_err()); // This test is expected to fail because the endpoint is not valid for testing
    }

    #[test]
    fn test_grpc_tokenizer_from_json_fail_missing_endpoint() {
        let params = json!({
            "parameters": []
        });

        let map = params.as_object().unwrap();
        let tokenizer = GrpcTokenizer::from_json(
            map,
            &FileResourcePathHelper::from_json(r#"{"check_file_access":true}"#, false).unwrap(),
        );

        assert!(tokenizer.is_err());
    }

    #[cfg(not(any(
        feature = "analyzer-remote-tls",
        feature = "analyzer-remote-tls-openssl"
    )))]
    #[test]
    fn test_grpc_tokenizer_https_requires_remote_tls() {
        let params = json!({
            "endpoint": "https://localhost:50051"
        });

        let map = params.as_object().unwrap();
        let tokenizer = GrpcTokenizer::from_json(
            map,
            &FileResourcePathHelper::from_json(r#"{"check_file_access":true}"#, false).unwrap(),
        );
        assert!(tokenizer.is_err());
        let err = tokenizer.err().unwrap().to_string();
        assert!(
            err.contains("analyzer-remote-tls"),
            "unexpected error: {err}"
        );
    }
}
