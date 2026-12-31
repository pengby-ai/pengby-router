//! Adapters against a provider on a local socket: what each sends for a
//! request, and the events it makes of an answer.

use std::collections::BTreeMap;

use futures::StreamExt;
use router_core::{PROVIDER_OUT_OF_CREDIT, ProviderEvent, RouterError};
use secrecy::SecretString;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

struct Exchange {
    /// The request line's path.
    path: String,
    /// The request body; null when nothing was sent.
    sent: Value,
    events: Vec<ProviderEvent>,
    error: Option<RouterError>,
}

impl Exchange {
    fn text(&self) -> String {
        self.events
            .iter()
            .filter_map(|event| match event {
                ProviderEvent::TextDelta { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    fn reasoning(&self) -> String {
        self.events
            .iter()
            .filter_map(|event| match event {
                ProviderEvent::ReasoningDelta { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    fn finish(&self) -> Vec<&str> {
        self.events
            .iter()
            .filter_map(|event| match event {
                ProviderEvent::Finish { reason, .. } => Some(reason.as_str()),
                _ => None,
            })
            .collect()
    }

    /// The last usage reported, as clients read it.
    fn usage(&self) -> Option<Value> {
        self.events.iter().rev().find_map(|event| match event {
            ProviderEvent::Usage(usage) => Some(serde_json::to_value(usage).unwrap()),
            _ => None,
        })
    }

    /// Each call as a client that gathers deltas by index ends up with it:
    /// index, ID, kind, name and arguments.
    fn calls(&self) -> Vec<(u32, String, String, String, String)> {
        let mut calls = BTreeMap::<u32, (String, String, String, String)>::new();
        for event in &self.events {
            if let ProviderEvent::ToolCallDelta {
                tool_index,
                id,
                kind,
                name,
                arguments,
                ..
            } = event
            {
                let call = calls.entry(*tool_index).or_default();
                if let Some(id) = id {
                    call.0.clone_from(id);
                }
                call.1.clone_from(kind);
                if let Some(name) = name {
                    call.2.clone_from(name);
                }
                call.3.push_str(arguments.as_deref().unwrap_or_default());
            }
        }
        calls
            .into_iter()
            .map(|(index, (id, kind, name, arguments))| (index, id, kind, name, arguments))
            .collect()
    }
}

fn call(
    index: u32,
    id: &str,
    name: &str,
    arguments: &str,
) -> (u32, String, String, String, String) {
    (
        index,
        id.into(),
        "function".into(),
        name.into(),
        arguments.into(),
    )
}

/// Sends `request` to a `kind` provider that answers with `body`.
async fn exchange(kind: &str, model: &str, mut request: Value, body: &str) -> Exchange {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let body = body.to_owned();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut input = Vec::new();
        let head = loop {
            let mut bytes = [0; 8192];
            let count = socket.read(&mut bytes).await.unwrap();
            assert!(count > 0);
            input.extend_from_slice(&bytes[..count]);
            if let Some(end) = input.windows(4).position(|window| window == b"\r\n\r\n") {
                break end + 4;
            }
        };
        let text = String::from_utf8(input[..head].to_vec()).unwrap();
        let length: usize = text
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length: ")?
                    .parse()
                    .ok()
            })
            .unwrap();
        while input.len() < head + length {
            let mut bytes = [0; 8192];
            let count = socket.read(&mut bytes).await.unwrap();
            assert!(count > 0);
            input.extend_from_slice(&bytes[..count]);
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        let path = text.split_whitespace().nth(1).unwrap().to_owned();
        (path, serde_json::from_slice(&input[head..]).unwrap())
    });
    request["model"] = json!(format!("p/{model}"));
    let config: router_core::AppConfig = serde_json::from_value(json!({"providers": {"p": {
        "kind": kind, "base_url": format!("http://{address}/v1"), "allow_insecure_http": true
    }}}))
    .unwrap();
    let capabilities = config.providers["p"].effective_capabilities();
    let adapters = crate::build_adapters(&config).unwrap();
    let opened = adapters["p"]
        .open_stream(
            model,
            serde_json::from_value(request).unwrap(),
            capabilities,
            Some(&SecretString::from("key")),
            CancellationToken::new(),
        )
        .await;
    let mut stream = match opened {
        Ok(stream) => stream.events,
        Err(error) => {
            // Refused before anything was sent.
            server.abort();
            return Exchange {
                path: String::new(),
                sent: Value::Null,
                events: Vec::new(),
                error: Some(error),
            };
        }
    };
    let mut events = Vec::new();
    let mut error = None;
    while let Some(event) = stream.next().await {
        match event {
            Ok(event) => events.push(event),
            Err(failure) => error = Some(failure),
        }
    }
    let (path, sent) = server.await.unwrap();
    Exchange {
        path,
        sent,
        events,
        error,
    }
}

/// `events` as an SSE body.
fn sse(events: &[Value]) -> String {
    use std::fmt::Write as _;
    events.iter().fold(String::new(), |mut body, event| {
        write!(body, "data: {event}\n\n").unwrap();
        body
    })
}

fn hello() -> Value {
    json!({"messages": [{"role": "user", "content": "hi"}]})
}

/// A request with one tool and `messages` after the first.
fn with_tool(messages: Value) -> Value {
    let mut request = hello();
    let all = request["messages"].as_array_mut().unwrap();
    all.extend(messages.as_array().unwrap().iter().cloned());
    request["tools"] = json!([{"type": "function", "function": {
        "name": "list", "parameters": {"type": "object", "properties": {}}
    }}]);
    request
}

/// The end of a complete answer in each provider's own words.
fn ending(kind: &str) -> String {
    match kind {
        "anthropic" => sse(&[
            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 1}}),
            json!({"type": "message_stop"}),
        ]),
        "gemini" => sse(&[json!({"candidates": [{"finishReason": "STOP"}]})]),
        _ => sse(&[json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]})]),
    }
}

fn half_an_answer(kind: &str) -> String {
    match kind {
        "anthropic" => sse(&[
            json!({"type": "message_start", "message": {"usage": {"input_tokens": 3}}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "half an"}}),
        ]),
        "gemini" => sse(&[json!({"candidates": [{"content": {"parts": [{"text": "half an"}]}}]})]),
        _ => sse(&[json!({"choices": [{"index": 0, "delta": {"content": "half an"}}]})]),
    }
}

#[tokio::test]
async fn an_answer_cut_short_is_an_error_and_not_a_finished_one() {
    for (kind, model) in [
        ("openai-compatible", "m"),
        ("anthropic", "claude-opus-5"),
        ("gemini", "gemini-3.8-flash"),
    ] {
        let cut = exchange(kind, model, hello(), &half_an_answer(kind)).await;
        assert_eq!(cut.text(), "half an", "{kind}");
        let error = cut.error.expect(kind);
        assert_eq!(error.status, http::StatusCode::BAD_GATEWAY);
        assert_eq!(
            error.body.message,
            "upstream stream ended before the answer was complete"
        );
        let whole = half_an_answer(kind) + &ending(kind);
        assert!(exchange(kind, model, hello(), &whole).await.error.is_none());
    }
    // Some servers end with `[DONE]` alone.
    let done = half_an_answer("openai-compatible") + "data: [DONE]\n\n";
    let done = exchange("openai-compatible", "m", hello(), &done).await;
    assert!(done.error.is_none());
}

#[tokio::test]
async fn a_last_frame_may_end_with_the_connection() {
    let answer = half_an_answer("openai-compatible");
    let finish = ending("openai-compatible");
    for last in [
        "data: [DONE]".to_owned(),
        "data: [DONE]\n".to_owned(),
        finish.trim_end().to_owned(),
        format!("{finish}: bye"),
    ] {
        let ended = exchange("openai-compatible", "m", hello(), &(answer.clone() + &last)).await;
        assert!(ended.error.is_none(), "{last}: {:?}", ended.error);
        assert_eq!(ended.text(), "half an");
    }
    let broken = answer + "data: {\"choices\":[{\"del";
    let broken = exchange("openai-compatible", "m", hello(), &broken).await;
    assert_eq!(
        broken.error.unwrap().body.message,
        "upstream ended with an incomplete SSE frame"
    );
}

#[tokio::test]
async fn a_failure_inside_a_stream_keeps_its_status_whoever_sends_it() {
    let claude = |kind: &str| json!({"type": "error", "error": {"type": kind, "message": "no"}});
    let failed = |code: &str| json!({"type": "response.failed", "response": {"instructions": "maximum context length insufficient_quota", "error": {"code": code, "message": "no"}}});
    let cases = [
        ("anthropic", claude("overloaded_error"), 529, true),
        ("anthropic", claude("rate_limit_error"), 429, true),
        ("anthropic", claude("api_error"), 500, true),
        ("anthropic", claude("invalid_request_error"), 400, false),
        ("anthropic", claude("new_kind"), 502, true),
        (
            "gemini",
            json!({"error": {"code": 503, "status": "UNAVAILABLE", "message": "no"}}),
            503,
            true,
        ),
        (
            "gemini",
            json!({"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "no"}}),
            429,
            true,
        ),
        ("openai", failed("rate_limit_exceeded"), 429, true),
        ("openai", failed("server_error"), 502, true),
        (
            "openai",
            json!({"type": "error", "code": "rate_limit_exceeded", "message": "no"}),
            429,
            true,
        ),
    ];
    for (kind, event, status, retryable) in cases {
        let model = match kind {
            "anthropic" => "claude-opus-5",
            "gemini" => "gemini-3.8-flash",
            _ => "gpt-6-sol",
        };
        let error = exchange(kind, model, hello(), &sse(std::slice::from_ref(&event)))
            .await
            .error
            .unwrap();
        assert_eq!(
            (error.status.as_u16(), error.retryable),
            (status, retryable),
            "{event}: {}",
            error.body.message
        );
        assert_eq!(error.upstream_detail(), Some("no"), "{event}");
    }
    for (kind, model, event) in [
        ("openai", "gpt-6-sol", failed("insufficient_quota")),
        ("anthropic", "claude-opus-5", claude("billing_error")),
    ] {
        let broke = exchange(kind, model, hello(), &sse(&[event])).await;
        assert_eq!(broke.error.unwrap().body.code, PROVIDER_OUT_OF_CREDIT);
    }
}

fn chat(delta: Value) -> Value {
    json!({"choices": [{"index": 0, "delta": delta}]})
}

async fn compatible(events: &[Value]) -> Exchange {
    let body = sse(events) + &ending("openai-compatible") + "data: [DONE]\n\n";
    exchange("openai-compatible", "m", hello(), &body).await
}

#[tokio::test]
async fn parallel_calls_without_indexes_stay_apart() {
    // Whole calls in one chunk, whole calls in a chunk each, and a call in
    // pieces, from servers that leave the index out.
    let whole = |id: &str, name: &str| json!({"id": id, "type": "function", "function": {"name": name, "arguments": "{\"a\":1}"}});
    let expected = [
        call(0, "c1", "read", "{\"a\":1}"),
        call(1, "c2", "list", "{\"a\":1}"),
    ];
    let together = [chat(
        json!({"tool_calls": [whole("c1", "read"), whole("c2", "list")]}),
    )];
    assert_eq!(compatible(&together).await.calls(), expected);
    let apart = [
        chat(json!({"tool_calls": [whole("c1", "read")]})),
        chat(json!({"tool_calls": [whole("c2", "list")]})),
    ];
    assert_eq!(compatible(&apart).await.calls(), expected);
    let piece = |id: &str, text: &str| {
        chat(json!({"tool_calls": [{"id": id, "function": {"arguments": text}}]}))
    };
    let begin = |id: &str, name: &str| {
        chat(json!({"tool_calls": [{"id": id, "function": {"name": name, "arguments": ""}}]}))
    };
    let pieces = [
        begin("c1", "read"),
        piece("", "{\"a\":"),
        piece("", "1}"),
        begin("c2", "list"),
        piece("c2", "{\"a\":"),
        piece("c1", ""),
        piece("c2", "1}"),
    ];
    assert_eq!(compatible(&pieces).await.calls(), expected);
    // Indexes that are sent are kept.
    let indexed = [
        chat(
            json!({"tool_calls": [{"index": 1, "id": "c2", "function": {"name": "list", "arguments": "{\"a\""}}]}),
        ),
        chat(
            json!({"tool_calls": [{"index": 0, "id": "c1", "function": {"name": "read", "arguments": "{\"a\":1}"}}]}),
        ),
        chat(json!({"tool_calls": [{"index": 1, "function": {"arguments": ":1}"}}]})),
    ];
    assert_eq!(compatible(&indexed).await.calls(), expected);
}

#[tokio::test]
async fn a_custom_call_keeps_input_that_comes_without_its_type() {
    let answer = compatible(&[
        chat(json!({"tool_calls": [{"index": 0, "id": "c1", "type": "custom", "custom": {"name": "patch", "input": "*** Begin"}}]})),
        chat(json!({"tool_calls": [{"index": 0, "custom": {"input": " Patch"}}]})),
    ])
    .await;
    assert_eq!(
        answer.calls(),
        [(
            0,
            "c1".into(),
            "custom".into(),
            "patch".into(),
            "*** Begin Patch".into()
        )]
    );
}

#[tokio::test]
async fn reasoning_beside_an_empty_twin_field_and_refusals_are_heard() {
    let answer = compatible(&[
        chat(json!({"reasoning": null, "reasoning_content": "let me "})),
        chat(json!({"reasoning": "", "reasoning_content": "think"})),
        chat(json!({"content": null, "refusal": "I can't help with that."})),
    ])
    .await;
    assert_eq!(answer.reasoning(), "let me think");
    assert_eq!(answer.text(), "I can't help with that.");
}

#[tokio::test]
async fn a_blank_finish_reason_does_not_replace_the_real_one() {
    let body = sse(&[
        json!({"choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": ""}]}),
        json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "length"}]}),
        json!({"choices": [{"index": 0, "delta": {}, "finish_reason": ""}], "usage": {"prompt_tokens": 9, "completion_tokens": 2}}),
    ]) + "data: [DONE]\n\n";
    let answer = exchange("openai-compatible", "m", hello(), &body).await;
    assert_eq!(answer.finish(), ["length"]);
}

#[tokio::test]
async fn usage_counts_reasoning_and_cached_tokens_wherever_they_are_written() {
    let reported = |usage: Value| async move {
        compatible(&[json!({"choices": [], "usage": usage})])
            .await
            .usage()
    };
    // xAI leaves reasoning out of the completion count, as its total shows.
    let apart = reported(json!({"prompt_tokens": 32, "completion_tokens": 9, "total_tokens": 135, "completion_tokens_details": {"reasoning_tokens": 94}})).await.unwrap();
    assert_eq!(
        (&apart["completion_tokens"], &apart["total_tokens"]),
        (&json!(103), &json!(135))
    );
    let within = reported(json!({"prompt_tokens": 32, "completion_tokens": 103, "total_tokens": 135, "completion_tokens_details": {"reasoning_tokens": 94}})).await.unwrap();
    assert_eq!(within["completion_tokens"], 103);
    // DeepSeek and Moonshot name cached tokens in fields of their own.
    for (field, details) in [
        ("prompt_cache_hit_tokens", Value::Null),
        ("cached_tokens", json!({"audio_tokens": 0})),
    ] {
        let mut usage =
            json!({"prompt_tokens": 100, "completion_tokens": 5, "prompt_tokens_details": details});
        usage[field] = json!(60);
        let usage = reported(usage).await.unwrap();
        assert_eq!(
            usage["prompt_tokens_details"]["cached_tokens"], 60,
            "{field}"
        );
    }
    let standard = reported(json!({"prompt_tokens": 100, "completion_tokens": 5, "cached_tokens": 1, "prompt_tokens_details": {"cached_tokens": 60}})).await.unwrap();
    assert_eq!(standard["prompt_tokens_details"]["cached_tokens"], 60);
    // Moonshot reports on the last choice.
    let body = sse(&[
        chat(json!({"content": "ok"})),
        json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop", "usage": {"prompt_tokens": 7, "completion_tokens": 2}}]}),
    ]) + "data: [DONE]\n\n";
    let answer = exchange("openai-compatible", "m", hello(), &body).await;
    assert_eq!(answer.usage().unwrap()["prompt_tokens"], 7);
}

#[tokio::test]
async fn the_price_openrouter_reports_stays_in_the_usage() {
    let reported = |usage: Value| async move {
        compatible(&[json!({"choices": [], "usage": usage})])
            .await
            .usage()
            .unwrap()
    };
    let priced = reported(json!({"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14, "cost": 0.00123, "is_byok": false})).await;
    assert_eq!(priced["cost"], 0.00123);
    // A free model costs nothing, which is not the same as saying nothing.
    let free = reported(json!({"prompt_tokens": 10, "completion_tokens": 4, "cost": 0})).await;
    assert_eq!(free["cost"], 0.0);
    for unusable in [Value::Null, json!("0.1"), json!(-1)] {
        let usage =
            reported(json!({"prompt_tokens": 10, "completion_tokens": 4, "cost": unusable})).await;
        assert!(usage.get("cost").is_none(), "{usage}");
    }
}

#[tokio::test]
async fn a_reasoning_object_reaches_providers_that_take_only_an_effort() {
    for (kind, model, reasoning, effort) in [
        (
            "mistral",
            "mistral-medium-3",
            json!({"effort": "high"}),
            "high",
        ),
        (
            "mistral",
            "mistral-medium-3",
            json!({"enabled": false}),
            "none",
        ),
        (
            "groq",
            "openai/gpt-oss-120b",
            json!({"effort": "minimal"}),
            "low",
        ),
        (
            "zai",
            "glm-5.4",
            json!({"effort": "high", "exclude": true}),
            "high",
        ),
        ("xai", "grok-5", json!({"effort": "low"}), "low"),
        ("deepseek", "deepseek-v4", json!({"effort": "high"}), "high"),
    ] {
        let mut request = hello();
        request["reasoning"] = reasoning;
        let answer = exchange(kind, model, request, &ending(kind)).await;
        assert_eq!(answer.sent["reasoning_effort"], effort, "{kind}");
        assert!(answer.sent.get("reasoning").is_none(), "{kind}");
        let mut request = hello();
        request["reasoning"] = json!({"max_tokens": 2048});
        let refused = exchange(kind, model, request, "").await.error.unwrap();
        assert_eq!(
            refused.body.param.as_deref(),
            Some("reasoning.max_tokens"),
            "{kind}"
        );
    }
    // OpenRouter and servers like it define the object.
    let mut request = hello();
    request["reasoning"] = json!({"effort": "high"});
    let answer = exchange("openai-compatible", "m", request, &ending("")).await;
    assert_eq!(answer.sent["reasoning"], json!({"effort": "high"}));
}

fn completed(response: Value) -> String {
    sse(&[
        json!({"type": "response.output_text.delta", "delta": "ok"}),
        json!({"type": "response.completed", "response": response}),
    ])
}

fn responses_usage() -> Value {
    json!({"usage": {"input_tokens": 4, "output_tokens": 2, "total_tokens": 6}})
}

#[tokio::test]
async fn a_response_without_usage_does_not_report_none_used() {
    let silent = completed(json!({"usage": null}));
    let answer = exchange("openai", "gpt-6-sol", hello(), &silent).await;
    assert_eq!((answer.usage(), answer.finish()), (None, vec!["stop"]));
    let counted = completed(responses_usage());
    let answer = exchange("openai", "gpt-6-sol", hello(), &counted).await;
    assert_eq!(answer.usage().unwrap()["total_tokens"], 6);
}

#[tokio::test]
async fn chat_history_and_custom_tools_take_the_shapes_responses_expects() {
    let request = json!({
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "read"}]},
            {"role": "assistant", "content": [{"type": "text", "text": "Reading."}, {"type": "refusal", "refusal": "Not that one."}],
             "tool_calls": [{"id": "c1", "type": "function", "function": {"name": "read", "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "c1", "content": [{"type": "text", "text": "one"}, {"type": "text", "text": "two"}]}
        ],
        "tools": [{"type": "custom", "custom": {"name": "patch", "description": "Edits files", "format": {
            "type": "grammar", "grammar": {"syntax": "lark", "definition": "start: \"x\""}
        }}}],
        "tool_choice": {"type": "custom", "custom": {"name": "patch"}}
    });
    let sent = exchange(
        "openai",
        "gpt-6-sol",
        request,
        &completed(responses_usage()),
    )
    .await
    .sent;
    assert_eq!(sent["input"][0]["content"][0]["type"], "input_text");
    assert_eq!(
        sent["input"][1]["content"],
        json!([{"type": "output_text", "text": "Reading."}, {"type": "refusal", "refusal": "Not that one."}])
    );
    assert_eq!(sent["input"][3]["output"], "one\ntwo");
    assert_eq!(
        sent["tools"][0],
        json!({"type": "custom", "name": "patch", "description": "Edits files",
            "format": {"type": "grammar", "syntax": "lark", "definition": "start: \"x\""}})
    );
    assert_eq!(
        sent["tool_choice"],
        json!({"type": "custom", "name": "patch"})
    );
}

#[tokio::test]
async fn an_effort_an_openai_model_lacks_becomes_its_nearest() {
    for (model, asked, effort) in [
        ("gpt-6.2-sol", "none", "low"),
        ("gpt-6-sol", "none", "none"),
        ("gpt-6-sol", "minimal", "low"),
        ("gpt-5.6-luna", "max", "max"),
        ("gpt-5.5-pro", "low", "medium"),
    ] {
        let mut request = hello();
        request["reasoning_effort"] = json!(asked);
        request["temperature"] = json!(0.2);
        let answer = exchange("openai", model, request, &completed(responses_usage())).await;
        assert_eq!(
            answer.sent["reasoning"]["effort"], effort,
            "{model} {asked}"
        );
        // GPT-6 takes a temperature only with reasoning off.
        assert_eq!(
            answer.sent.get("temperature").is_some(),
            effort == "none" || model.starts_with("gpt-5"),
            "{model} {asked}"
        );
    }
    let mut request = hello();
    request["reasoning_effort"] = json!("max");
    let answer = exchange("openai", "gpt-5.5", request, &ending("openai")).await;
    assert_eq!(answer.sent["reasoning_effort"], "xhigh");
    // A slip of the pen is OpenAI's to refuse, not a request for the most.
    let mut request = hello();
    request["reasoning_effort"] = json!("hgih");
    let answer = exchange("openai", "gpt-5.5", request, &ending("openai")).await;
    assert_eq!(answer.sent["reasoning_effort"], "hgih");
}

/// Claude's answer made of `blocks`, each its start, its deltas and its stop.
fn claude_answer(blocks: &[(Value, Vec<Value>)], stop_reason: &str) -> String {
    let mut events = vec![
        json!({"type": "message_start", "message": {"usage": {"input_tokens": 3, "output_tokens": 1}}}),
    ];
    for (index, (start, deltas)) in blocks.iter().enumerate() {
        events.push(json!({"type": "content_block_start", "index": index, "content_block": start}));
        for delta in deltas {
            events.push(json!({"type": "content_block_delta", "index": index, "delta": delta}));
        }
        events.push(json!({"type": "content_block_stop", "index": index}));
    }
    events.push(json!({"type": "message_delta", "delta": {"stop_reason": stop_reason}, "usage": {"output_tokens": 40, "output_tokens_details": {"thinking_tokens": 25}}}));
    events.push(json!({"type": "message_stop"}));
    sse(&events)
}

#[tokio::test]
async fn claudes_calls_are_numbered_from_zero_and_always_carry_json() {
    let partial = |text: &str| json!({"type": "input_json_delta", "partial_json": text});
    let tool = |id: &str, name: &str, input: Value| json!({"type": "tool_use", "id": id, "name": name, "input": input});
    let body = claude_answer(
        &[
            (
                json!({"type": "thinking", "thinking": ""}),
                vec![json!({"type": "thinking_delta", "thinking": "Both."})],
            ),
            (
                json!({"type": "text", "text": ""}),
                vec![json!({"type": "text_delta", "text": "Looking."})],
            ),
            (
                tool("t1", "read", json!({})),
                vec![partial(""), partial("{\"path\":"), partial("\"a\"}")],
            ),
            // A tool without parameters: nothing, or an empty piece.
            (tool("t2", "list", json!({})), vec![]),
            (tool("t3", "list", json!({})), vec![partial("")]),
            // Input given whole at the start.
            (tool("t4", "read", json!({"path": "b"})), vec![]),
            // A tool Anthropic runs is no call of the client's.
            (
                json!({"type": "server_tool_use", "id": "s1", "name": "web_search", "input": {}}),
                vec![partial("{\"query\":\"x\"}")],
            ),
        ],
        "tool_use",
    );
    let answer = exchange("anthropic", "claude-opus-5", with_tool(json!([])), &body).await;
    assert_eq!(
        answer.calls(),
        [
            call(0, "t1", "read", "{\"path\":\"a\"}"),
            call(1, "t2", "list", "{}"),
            call(2, "t3", "list", "{}"),
            call(3, "t4", "read", "{\"path\":\"b\"}"),
        ]
    );
    let usage = answer.usage().unwrap();
    assert_eq!(usage["completion_tokens"], 40);
    assert_eq!(usage["completion_tokens_details"]["reasoning_tokens"], 25);
}

#[tokio::test]
async fn a_full_context_window_ends_an_answer_as_its_length() {
    let body = claude_answer(&[], "model_context_window_exceeded");
    let answer = exchange("anthropic", "claude-opus-5", hello(), &body).await;
    assert_eq!(answer.finish(), ["length"]);
}

/// The body sent to Claude for `request`.
async fn to_claude(model: &str, request: Value) -> Value {
    let answer = exchange("anthropic", model, request, &claude_answer(&[], "end_turn")).await;
    assert!(answer.error.is_none(), "{:?}", answer.error);
    answer.sent
}

#[tokio::test]
async fn parallel_results_go_back_to_claude_in_one_message() {
    let sent = to_claude("claude-opus-5", with_tool(json!([
        {"role": "assistant", "content": null, "tool_calls": [
            {"id": "t1", "type": "function", "function": {"name": "list", "arguments": ""}},
            {"id": "t2", "type": "function", "function": {"name": "list", "arguments": "{}"}}
        ]},
        {"role": "tool", "tool_call_id": "t1", "content": "one"},
        {"role": "tool", "tool_call_id": "t2", "content": [{"type": "text", "text": "two", "cache_control": {"type": "ephemeral"}}]},
        {"role": "user", "content": "go on"}
    ])))
    .await;
    let messages = sent["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 4);
    assert_eq!(messages[1]["content"][0]["input"], json!({}));
    assert_eq!(
        messages[2]["content"],
        json!([
            {"type": "tool_result", "tool_use_id": "t1", "content": "one"},
            {"type": "tool_result", "tool_use_id": "t2", "content": "two", "cache_control": {"type": "ephemeral"}}
        ])
    );
    assert_eq!(messages[3]["content"][0]["text"], "go on");
}

#[tokio::test]
async fn one_call_at_a_time_is_asked_of_claude_in_its_own_terms() {
    for (choice, expected) in [
        (
            Value::Null,
            json!({"type": "auto", "disable_parallel_tool_use": true}),
        ),
        (
            json!("required"),
            json!({"type": "any", "disable_parallel_tool_use": true}),
        ),
        (json!("none"), json!({"type": "none"})),
    ] {
        let mut request = with_tool(json!([]));
        request["parallel_tool_calls"] = json!(false);
        if !choice.is_null() {
            request["tool_choice"] = choice;
        }
        assert_eq!(
            to_claude("claude-opus-5", request).await["tool_choice"],
            expected
        );
    }
    let mut request = with_tool(json!([]));
    request["parallel_tool_calls"] = json!(true);
    let sent = to_claude("claude-opus-5", request).await;
    assert!(sent.get("tool_choice").is_none());
}

#[tokio::test]
async fn messages_that_say_nothing_are_left_out() {
    let request = json!({"messages": [
        {"role": "system", "content": ""},
        {"role": "system", "content": [{"type": "text", "text": " \n"}]},
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": ""},
        {"role": "user", "content": ""},
        {"role": "user", "content": "are you there?"}
    ]});
    let sent = to_claude("claude-opus-5", request.clone()).await;
    assert!(sent.get("system").is_none(), "{sent}");
    assert_eq!(sent["messages"].as_array().unwrap().len(), 2, "{sent}");

    let answer = exchange("gemini", "gemini-3.8-flash", request, &ending("gemini")).await;
    assert_eq!(
        answer.sent["contents"].as_array().unwrap().len(),
        2,
        "{}",
        answer.sent
    );
    assert_eq!(
        answer.sent["systemInstruction"]["parts"],
        json!([{"text": " \n"}])
    );
    // Vertex refuses an empty text part, such as the one clients send with calls.
    let request = with_tool(json!([
        {"role": "assistant", "content": "", "tool_calls": [{"id": "t1", "type": "function", "function": {"name": "list", "arguments": " "}}]},
        {"role": "tool", "tool_call_id": "t1", "content": "none"}
    ]));
    let answer = exchange("gemini", "gemini-3.8-flash", request, &ending("gemini")).await;
    let parts = answer.sent["contents"][1]["parts"].as_array().unwrap();
    assert_eq!(parts.len(), 1, "{parts:?}");
    assert_eq!(parts[0]["functionCall"]["args"], json!({}));
    // An empty part that carries a signature says that much.
    let signed = json!({"text": "", "thoughtSignature": "c2ln"});
    let request = json!({"messages": [
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "Hello.", "reasoning_details": [{"type": "reasoning.encrypted", "format": "google-gemini-v1", "part": signed}]},
        {"role": "user", "content": "are you there?"}
    ]});
    let answer = exchange("gemini", "gemini-3.8-flash", request, &ending("gemini")).await;
    assert_eq!(
        answer.sent["contents"][1]["parts"],
        json!([{"text": "Hello."}, signed])
    );
}

#[tokio::test]
async fn claude_gets_an_effort_it_takes_and_room_to_answer() {
    for (model, asked, effort) in [
        ("claude-opus-5", "minimal", "low"),
        ("claude-opus-5", "xhigh", "xhigh"),
        ("claude-opus-4-6", "xhigh", "max"),
        ("claude-sonnet-4-6", "max", "max"),
        ("claude-opus-4-5", "max", "high"),
    ] {
        let mut request = hello();
        request["reasoning_effort"] = json!(asked);
        request["max_tokens"] = json!(64_000);
        let sent = to_claude(model, request).await;
        assert_eq!(sent["output_config"]["effort"], effort, "{model} {asked}");
    }
    // Claude 5 thinks unasked, out of the same limit as its answer.
    for (model, limit) in [
        ("claude-opus-5-6", 8_192),
        ("claude-sonnet-5", 8_192),
        ("claude-haiku-5-5", 8_192),
        ("claude-opus-4-8", 1_024),
        ("claude-haiku-4-5", 1_024),
    ] {
        assert_eq!(
            to_claude(model, hello()).await["max_tokens"],
            limit,
            "{model}"
        );
    }
}

#[tokio::test]
async fn what_claude_cannot_take_is_named_before_it_is_sent() {
    let mut budget = hello();
    budget["reasoning"] = json!({"max_tokens": 4096});
    budget["max_tokens"] = json!(16_000);
    for model in ["claude-opus-4-7", "claude-sonnet-5", "claude-opus-5-6"] {
        let refused = exchange("anthropic", model, budget.clone(), "").await;
        let error = refused.error.expect(model);
        assert_eq!(error.body.param.as_deref(), Some("reasoning.max_tokens"));
        assert!(error.upstream_failure.is_none(), "{model} was sent it");
    }
    let sent = to_claude("claude-opus-4-6", budget).await;
    assert_eq!(sent["thinking"]["budget_tokens"], 4096);
    // Claude fills only the keys a schema lists, so a schema for "any
    // object" answers `{}`.
    let mut any_object = hello();
    any_object["response_format"] = json!({"type": "json_object"});
    let refused = exchange("anthropic", "claude-opus-5", any_object, "").await;
    let error = refused.error.unwrap();
    assert_eq!(error.body.param.as_deref(), Some("response_format"));
    assert!(error.upstream_failure.is_none());
}

#[tokio::test]
async fn a_prompt_gemini_blocks_ends_as_filtered() {
    let body = sse(&[
        json!({"promptFeedback": {"blockReason": "PROHIBITED_CONTENT"}, "usageMetadata": {"promptTokenCount": 5}}),
    ]);
    let answer = exchange("gemini", "gemini-3.8-flash", hello(), &body).await;
    assert!(answer.error.is_none(), "{:?}", answer.error);
    assert_eq!(answer.finish(), ["content_filter"]);
}

#[tokio::test]
async fn a_model_name_cannot_lead_the_key_to_another_gemini_endpoint() {
    let path = |model: &'static str| async move {
        exchange("gemini", model, hello(), &ending("gemini"))
            .await
            .path
    };
    assert_eq!(
        path("gemini-3.8-flash").await,
        "/v1/models/gemini-3.8-flash:streamGenerateContent?alt=sse"
    );
    for model in ["../cachedContents?x=", "x/../../files#", "a?key=b"] {
        let path = path(model).await;
        assert!(
            path.starts_with("/v1/models/") && path.ends_with(":streamGenerateContent?alt=sse"),
            "{model}: {path}"
        );
        assert_eq!(path.matches('/').count(), 3, "{model}: {path}");
        assert_eq!(path.matches('?').count(), 1, "{model}: {path}");
    }
}
