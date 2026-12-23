use crate::analyzer::options::FileResourcePathHelper;
use std::vec::Vec;

use once_cell::sync::OnceCell;
use serde_json as json;
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};
use tokio::runtime::{Handle, Runtime, RuntimeFlavor};
use tonic::transport::Channel;
#[cfg(feature = "analyzer-remote-tls")]
use tonic::transport::{Certificate, ClientTlsConfig, Identity};

use tokenizer::tokenization_request::Parameter;
use tokenizer::tokenizer_client::TokenizerClient;
use tokenizer::TokenizationRequest;

use crate::error::TantivyBindingError;

pub mod tokenizer {
    include!("../gen/milvus.proto.tokenizer.rs");
}

// Tantivy can call from a Tokio worker or a synchronous native thread.
// Do not panic on a runtime that cannot host a blocking tokenizer.
fn block_on<T>(future: impl std::future::Future<Output = T>) -> crate::error::Result<T> {
    static TOKIO_RT: OnceCell<Runtime> = OnceCell::new();
    if Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::CurrentThread) {
        return Err(TantivyBindingError::InternalError(
            "gRPC tokenizer cannot block a current-thread runtime".into(),
        ));
    }
    let runtime = TOKIO_RT.get_or_try_init(Runtime::new).map_err(|_| {
        TantivyBindingError::InternalError("gRPC tokenizer runtime initialization failed".into())
    })?;
    Ok(tokio::task::block_in_place(|| runtime.block_on(future)))
}

#[derive(Clone)]
pub struct GrpcTokenizer {
    parameters: Vec<Parameter>,
    client: TokenizerClient<Channel>,
    errors: crate::analyzer::AnalysisErrors,
}

#[derive(Clone)]
pub struct GrpcTokenStream {
    tokens: Vec<Token>,
    index: usize,
}

const ENDPOINTKEY: &str = "endpoint";
const PARAMTERSKEY: &str = "parameters";
#[cfg(feature = "analyzer-remote-tls")]
const TLSKEY: &str = "tls";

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
        #[cfg(not(feature = "analyzer-remote-tls"))]
        if endpoint.starts_with("https://") {
            return Err(TantivyBindingError::InvalidArgument(
                "grpc tokenizer https endpoints require the analyzer-remote-tls feature, which is disabled in this build".to_string(),
            ));
        }

        // Keep old definitions with default_tokens loadable. An RPC failure
        // must not fabricate terms or turn a failed document into an empty one.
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
            let domain = url::Url::parse(endpoint)
                .ok()
                .and_then(|u| u.host_str().map(str::to_owned))
                .unwrap_or_else(|| endpoint.to_string());
            let config = build_tls_config(params.get(TLSKEY), domain, helper)?;
            channel_endpoint.tls_config(config).map_err(|_| {
                TantivyBindingError::InvalidArgument(
                    "grpc tokenizer TLS configuration is invalid".into(),
                )
            })?
        } else {
            channel_endpoint
        };
        let channel = block_on(channel_endpoint.connect())?.map_err(|_| {
            TantivyBindingError::InternalError("gRPC tokenizer connection failed".into())
        })?;
        Ok(GrpcTokenizer {
            parameters,
            client: TokenizerClient::new(channel),
            errors: helper.analysis_errors(),
        })
    }

    fn tokenize(&self, text: &str) -> crate::error::Result<Vec<Token>> {
        let request = tonic::Request::new(TokenizationRequest {
            text: text.to_string(),
            parameters: self.parameters.clone(),
        });

        let mut client = self.client.clone();

        // Only the canonical status code is safe to expose. A remote status
        // message or its metadata can contain the input or private diagnostics.
        let response = block_on(client.tokenize(request))?.map_err(|status| {
            TantivyBindingError::InternalError(format!(
                "gRPC tokenizer RPC failed: {:?}",
                status.code()
            ))
        })?;
        Ok(response
            .into_inner()
            .tokens
            .into_iter()
            .map(|token| Token {
                offset_from: token.offset_from as usize,
                offset_to: token.offset_to as usize,
                position: token.position as usize,
                text: token.text,
                position_length: token.position_length as usize,
            })
            .collect())
    }
}

impl Tokenizer for GrpcTokenizer {
    type TokenStream<'a> = GrpcTokenStream;

    fn token_stream(&mut self, text: &str) -> GrpcTokenStream {
        let tokens = self.tokenize(text).unwrap_or_else(|err| {
            self.errors.report(err);
            Vec::new()
        });
        GrpcTokenStream { tokens, index: 0 }
    }
}

#[cfg(feature = "analyzer-remote-tls")]
fn build_tls_config(
    tls: Option<&json::Value>,
    endpoint_domain: String,
    helper: &FileResourcePathHelper,
) -> crate::error::Result<ClientTlsConfig> {
    let enforce_file_access = helper.enforce_file_access;
    let Some(tls) = tls else {
        return Ok(ClientTlsConfig::new().domain_name(endpoint_domain));
    };
    let Some(tls) = tls.as_object() else {
        if !enforce_file_access {
            return Ok(ClientTlsConfig::new().domain_name(endpoint_domain));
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
        .unwrap_or(&endpoint_domain);
    let mut config = ClientTlsConfig::new().domain_name(domain);
    if let Some(ca) = read("ca_cert")? {
        config = config.ca_certificate(Certificate::from_pem(ca));
    }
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
                config = config.identity(Identity::from_pem(cert, key));
            }
        }
    }
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[cfg(feature = "analyzer-remote-tls")]
    #[test]
    fn restore_ignores_legacy_optional_tls_settings() {
        let mut helper = FileResourcePathHelper::from_json("", false).unwrap();
        for tls in [json!(null), json!(42), json!({"ca_cert": false})] {
            helper.enforce_file_access = false;
            assert!(build_tls_config(Some(&tls), "localhost".into(), &helper).is_ok());
            helper.enforce_file_access = true;
            assert!(build_tls_config(Some(&tls), "localhost".into(), &helper).is_err());
        }
    }

    #[test]
    fn grpc_connection_failure_is_a_runtime_error() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let params = json!({"endpoint":endpoint});
        let helper = FileResourcePathHelper::from_json("", false).unwrap();
        let result = GrpcTokenizer::from_json(params.as_object().unwrap(), &helper);
        assert!(
            matches!(result, Err(TantivyBindingError::InternalError(message))
            if message == "gRPC tokenizer connection failed")
        );
    }

    #[test]
    fn current_thread_runtime_returns_error_instead_of_panicking() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            assert!(matches!(
                block_on(async {}),
                Err(TantivyBindingError::InternalError(_))
            ));
        });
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

    #[cfg(not(feature = "analyzer-remote-tls"))]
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
