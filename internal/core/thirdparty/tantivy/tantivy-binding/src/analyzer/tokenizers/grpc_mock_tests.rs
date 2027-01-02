//! Real unary RPCs on a loopback listener. The production protobuf build
//! generates only the client, so implement just the single server method here.
use std::collections::HashSet;
use std::convert::Infallible;
use std::future::{ready, Ready};
use std::task::{Context, Poll};

use serde_json::json;
use tantivy::query::MatchRule::{AtLeast, Phrase};
use tantivy::tokenizer::TextAnalyzer;
use tempfile::TempDir;
use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Service};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::transport::{server::TcpIncoming, Server};
use tonic::{Request, Response, Status};

use crate::analyzer::create_analyzer;
use crate::analyzer::tokenizers::grpc_tokenizer::tokenizer::{
    Token, TokenizationRequest, TokenizationResponse,
};
use crate::array::Value;
use crate::index_reader::IndexReaderWrapper;
use crate::index_writer::IndexWriterWrapper;
use crate::token_stream_c::{
    tantivy_create_token_stream, tantivy_free_token_stream, tantivy_token_stream_advance,
};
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

fn check_writer(params: &str, version: TantivyIndexVersion, fallback_rows: &[u32]) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut writer = IndexWriterWrapper::create_text_writer(
        "text", path, "test", params, "", 1, 50_000_000, false, false, version,
    )
    .unwrap();
    writer.add("before", Some(0)).unwrap();
    writer.commit().unwrap();
    if version == TantivyIndexVersion::V7 {
        // Growing snapshots share the tokenizer registry with the writer.
        let snapshot = writer.create_snapshot_reader(set_bitset).unwrap();
        assert!(snapshot.matching_rows(BAD_INPUT, AtLeast(1)).is_empty());
    }

    // Empty and failed values retain their rows. Either side of a failed
    // array element must still be searchable under the array's document ID.
    writer.add("empty", Some(1)).unwrap();
    writer
        .add_array(["first", BAD_INPUT, "last"], Some(2))
        .unwrap();
    writer.add(BAD_INPUT, Some(3)).unwrap();
    writer.commit().unwrap();
    // No rollback or writer recreation is needed after the failed RPC.
    writer.add("after", Some(4)).unwrap();
    writer.finish().unwrap();

    let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
    assert_eq!(reader.count().unwrap(), 5);
    reader.register_tokenizer("test".into(), create_analyzer(params, "").unwrap());
    // A successful empty RPC must never produce the configured fallback.
    assert!(reader.matching_rows("empty", AtLeast(1)).is_empty());
    assert!(reader.matching_rows("empty", Phrase { slop: 0 }).is_empty());
    let mut found = HashSet::<u32>::new();
    reader
        .fuzzy_match_query("empty", 1, std::ptr::from_mut(&mut found).cast())
        .unwrap();
    assert!(found.is_empty());
    for query in [BAD_INPUT, "fallback"] {
        let found = reader.matching_rows(query, Phrase { slop: 0 });
        assert_eq!(found, fallback_rows.iter().copied().collect::<HashSet<_>>());
    }
    for (query, id) in [("before", 0u32), ("first", 2), ("last", 2), ("after", 4)] {
        let found = reader.matching_rows(query, Phrase { slop: 0 });
        assert_eq!(found, HashSet::from([id]));
    }
}

#[test]
fn grpc_failures_use_configured_default_tokens() {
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

    for defaults in [vec![], vec!["fallback", "second"]] {
        let configured = json!({"tokenizer":{
            "type":"grpc", "endpoint":endpoint, "default_tokens":defaults
        }})
        .to_string();
        let mut analyzer = create_analyzer(&configured, "").unwrap();
        let result = tantivy_create_token_stream(
            (&mut analyzer as *mut TextAnalyzer).cast(),
            BAD_INPUT.as_ptr().cast(),
            BAD_INPUT.len(),
        );
        assert!(result.success);
        let Value::Ptr(stream) = result.value else {
            panic!("expected token stream")
        };
        for _ in &defaults {
            assert!(tantivy_token_stream_advance(stream));
        }
        assert!(!tantivy_token_stream_advance(stream));
        tantivy_free_token_stream(stream);
        assert!(!analyzer.token_stream("empty").advance());
        let mut next = analyzer.token_stream("again");
        assert!(next.advance());
        assert_eq!(next.token().text, "again");
        assert!(!next.advance());
    }

    let mut analyzer = create_analyzer(&params, "").unwrap();
    assert!(!analyzer.token_stream(BAD_INPUT).advance());
    assert!(!analyzer.token_stream("empty").advance());
    let mut stream = analyzer.token_stream("Hello");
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
        check_writer(&params, version, &[]);
        check_writer(&nested, version, &[2, 3]);
    }
    server.abort();
}
