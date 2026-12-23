//! Real unary RPCs on a loopback listener. The production protobuf build
//! generates only the client, so implement just the single server method here.
use std::collections::HashSet;
use std::convert::Infallible;
use std::ffi::c_void;
use std::future::{ready, Ready};
use std::task::{Context, Poll};

use serde_json::json;
use tempfile::TempDir;
use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Service};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::transport::{server::TcpIncoming, Server};
use tonic::{Request, Response, Status};

use crate::analyzer::tokenizers::grpc_tokenizer::tokenizer::{
    Token, TokenizationRequest, TokenizationResponse,
};
use crate::analyzer::{create_analyzer, try_token_stream};
use crate::array::free_rust_result;
use crate::error::{TantivyBindingError, TantivyBindingErrorCode};
use crate::index_reader::IndexReaderWrapper;
use crate::index_writer::IndexWriterWrapper;
use crate::token_stream_c::tantivy_create_token_stream;
use crate::util::set_bitset;
use crate::TantivyIndexVersion;

const PRIVATE_MESSAGE: &str = "private upstream diagnostic";
const BAD_INPUT: &str = "private request text";

#[derive(Clone)]
struct MockTokenizer;

impl NamedService for MockTokenizer {
    const NAME: &'static str = "milvus.proto.tokenizer.Tokenizer";
}

impl UnaryService<TokenizationRequest> for MockTokenizer {
    type Response = TokenizationResponse;
    type Future = Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<TokenizationRequest>) -> Self::Future {
        let text = request.into_inner().text;
        let tokens = match text.as_str() {
            BAD_INPUT => return ready(Err(Status::unavailable(PRIVATE_MESSAGE))),
            "empty" => Vec::new(),
            _ => vec![Token {
                offset_from: 0,
                offset_to: text.len() as i32,
                position: 0,
                position_length: 1,
                text,
            }],
        };
        ready(Ok(Response::new(TokenizationResponse { tokens })))
    }
}

impl Service<http::Request<Body>> for MockTokenizer {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        Box::pin(async move {
            let codec = tonic::codec::ProstCodec::default();
            Ok(Grpc::new(codec).unary(MockTokenizer, request).await)
        })
    }
}

fn assert_internal(error: TantivyBindingError) {
    let TantivyBindingError::InternalError(message) = error else {
        panic!("expected an internal tokenizer error")
    };
    assert!(message.contains("gRPC tokenizer RPC failed: Unavailable"));
    assert!(!message.contains(PRIVATE_MESSAGE));
    assert!(!message.contains(BAD_INPUT));
}

fn check_writer(params: &str, version: TantivyIndexVersion) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut writer = IndexWriterWrapper::create_text_writer(
        "text", path, "test", params, "", 1, 50_000_000, false, false, version,
    )
    .unwrap();
    writer.add("before", Some(0)).unwrap();
    writer.commit().unwrap();
    let mut found = HashSet::<u32>::new();
    let bits = &mut found as *mut _ as *mut c_void;
    if version == TantivyIndexVersion::V7 {
        // Growing snapshots share the tokenizer registry with the writer.
        let snapshot = writer.create_snapshot_reader(set_bitset).unwrap();
        assert_internal(snapshot.match_query(BAD_INPUT, bits).unwrap_err());
    }
    // A successful RPC with no terms is a valid row, even after a failed query.
    writer.add("empty", Some(1)).unwrap();
    writer.commit().unwrap();

    // The valid element of a partially analyzed array must not become visible.
    writer.add_array(["partial", BAD_INPUT], Some(2)).unwrap();
    for _ in 0..2 {
        assert_internal(writer.commit().unwrap_err());
        let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
        assert_eq!(reader.count().unwrap(), 2);
    }
    writer.rollback().unwrap();
    writer.add("after", Some(2)).unwrap();
    writer.commit().unwrap();
    writer.add(BAD_INPUT, Some(3)).unwrap();
    assert_internal(writer.finish().unwrap_err());

    let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
    assert_eq!(reader.count().unwrap(), 3);
    reader.register_tokenizer("test".into(), create_analyzer(params, "").unwrap());
    assert_internal(reader.match_query(BAD_INPUT, bits).unwrap_err());
    assert_internal(reader.phrase_match_query(BAD_INPUT, 0, bits).unwrap_err());
    assert_internal(reader.fuzzy_match_query(BAD_INPUT, 1, bits).unwrap_err());
    for query in ["empty", "partial"] {
        found.clear();
        reader.match_query(query, bits).unwrap();
        assert!(found.is_empty());
    }
    for (query, id) in [("before", 0u32), ("after", 2u32)] {
        found.clear();
        reader.phrase_match_query(query, 0, bits).unwrap();
        assert_eq!(found, HashSet::from([id]));
    }
}

#[test]
fn grpc_tokenizer_propagates_rpc_errors_without_publishing_partial_rows() {
    // Keep client entry points synchronous, just as they are when called from C.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let incoming = runtime
        .block_on(async { TcpIncoming::bind(([127, 0, 0, 1], 0).into()) })
        .unwrap();
    let endpoint = format!("http://{}", incoming.local_addr().unwrap());
    let server = runtime.spawn(
        Server::builder()
            .add_service(MockTokenizer)
            .serve_with_incoming(incoming),
    );
    let params =
        json!({"tokenizer":{"type":"grpc","endpoint":endpoint},"filter":["lowercase"]}).to_string();

    // Persisted fallback settings must not mask RPC failures, including
    // when the native token-stream entry point is called from Go or C++.
    for legacy in [json!([]), json!(["fallback"])] {
        let configured = json!({"tokenizer":{
            "type":"grpc", "endpoint":endpoint, "default_tokens":legacy
        }})
        .to_string();
        let mut analyzer = create_analyzer(&configured, "").unwrap();
        let result = tantivy_create_token_stream(
            (&mut analyzer as *mut tantivy::tokenizer::TextAnalyzer).cast(),
            BAD_INPUT.as_ptr().cast(),
            BAD_INPUT.len(),
        );
        assert!(!result.success);
        assert_eq!(result.error_code, TantivyBindingErrorCode::Internal);
        free_rust_result(result);
        assert!(try_token_stream(&mut analyzer, "again").unwrap().advance());
    }

    let mut analyzer = create_analyzer(&params, "").unwrap();
    assert_internal(try_token_stream(&mut analyzer, BAD_INPUT).err().unwrap());
    assert!(!try_token_stream(&mut analyzer, "empty").unwrap().advance());
    let mut stream = try_token_stream(&mut analyzer, "Hello").unwrap();
    assert!(stream.advance());
    assert_eq!(stream.token().text, "hello");
    assert_eq!(
        (stream.token().offset_from, stream.token().offset_to),
        (0, 5)
    );
    assert!(!stream.advance());

    let nested = json!({"tokenizer":{"type":"language_identifier","analyzers":{
        "default":{"tokenizer":{"type":"grpc","endpoint":endpoint,"default_tokens":["fallback"]}}
    }}})
    .to_string();
    for version in [TantivyIndexVersion::V5, TantivyIndexVersion::V7] {
        check_writer(&params, version);
        check_writer(&nested, version);
    }
    server.abort();
}
