use async_stream::try_stream;
use router_core::{ProviderEvent, ProviderStream, RouterError};
use router_protocol::{ChatCompletionRequest, MessageContent, Usage};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    sse::{request_error, upstream_request_id},
    transport::ProviderTransport,
};

pub(crate) fn required(model: &str, request: &ChatCompletionRequest) -> bool {
    let version = model
        .strip_prefix("gpt-")
        .unwrap_or_default()
        .split('-')
        .next()
        .unwrap_or_default();
    let (major, minor) = version.split_once('.').unwrap_or((version, "0"));
    major.parse::<u32>().is_ok_and(|major| {
        major >= 6 || (major == 5 && minor.parse::<u32>().is_ok_and(|minor| minor >= 6))
    }) || model.contains("-codex")
        || model.ends_with("-pro")
        || model.contains("-pro-20")
        // Chat Completions refuses function tools alongside reasoning for
        // GPT-5 models (HTTP 400); the Responses API serves both.
        || (model.starts_with("gpt-5")
            && !request.tools.is_empty()
            && request
                .reasoning_effort
                .as_deref()
                .is_some_and(|effort| effort != "none"))
        || request
            .messages
            .iter()
            .flat_map(|message| &message.reasoning_details)
            .any(|detail| detail["format"] == "openai-responses-v1")
}

pub(crate) async fn stream(
    transport: &ProviderTransport,
    http_request: reqwest::RequestBuilder,
    model: &str,
    request: &ChatCompletionRequest,
    cancel: CancellationToken,
) -> Result<ProviderStream, RouterError> {
    let body = responses_request(model, request)?;
    let response = http_request
        .json(&body)
        .send()
        .await
        .map_err(request_error)?;
    let response = transport.checked(response).await?;
    let upstream_request_id = upstream_request_id(response.headers());
    let mut source = transport.sse(response, cancel);
    let events = Box::pin(try_stream! {
        let mut tool_index = 0;
        let mut completed = false;
        while let Some(event) = source.next().await {
            let event = event?;
            match event["type"].as_str().unwrap_or_default() {
                "response.output_text.delta" | "response.refusal.delta" => {
                    if let Some(text) = event["delta"].as_str() { yield ProviderEvent::TextDelta { index: 0, text: text.into() }; }
                }
                "response.reasoning_summary_text.delta" => {
                    if let Some(text) = event["delta"].as_str() { yield ProviderEvent::ReasoningDelta { index: 0, text: text.into() }; }
                }
                "response.output_item.done" => {
                    let item = &event["item"];
                    match item["type"].as_str() {
                        Some("function_call" | "custom_tool_call") => {
                            let custom = item["type"] == "custom_tool_call";
                            yield ProviderEvent::ToolCallDelta {
                                choice_index: 0, tool_index,
                                id: item["call_id"].as_str().map(str::to_owned),
                                kind: if custom { "custom" } else { "function" }.into(),
                                name: item["name"].as_str().map(str::to_owned),
                                arguments: item[if custom { "input" } else { "arguments" }].as_str().map(str::to_owned),
                            };
                            tool_index += 1;
                        }
                        Some("reasoning") if item["encrypted_content"].is_string() => {
                            yield ProviderEvent::ReasoningDetail { index: 0, detail: json!({
                                "type":"reasoning.encrypted", "format":"openai-responses-v1",
                                "id":item["id"], "data":item["encrypted_content"], "item":item
                            }) };
                        }
                        _ => {}
                    }
                }
                "response.completed" | "response.incomplete" => {
                    let response = &event["response"];
                    // Without counts nothing is known; zeros would be billed as the answer's.
                    if let Some(usage) = response.get("usage").filter(|usage| usage.is_object()) {
                        let input = usage["input_tokens"].as_u64().unwrap_or(0);
                        let output = usage["output_tokens"].as_u64().unwrap_or(0);
                        yield ProviderEvent::Usage(Usage {
                            prompt_tokens: input, completion_tokens: output,
                            total_tokens: usage["total_tokens"].as_u64().unwrap_or(input + output),
                            prompt_tokens_details: usage.get("input_tokens_details").cloned(),
                            completion_tokens_details: usage.get("output_tokens_details").cloned(),
                            cost: None,
                        });
                    }
                    let reason = if event["type"] == "response.incomplete" {
                        if response["incomplete_details"]["reason"] == "content_filter" { "content_filter" } else { "length" }
                    } else if tool_index > 0 { "tool_calls" } else { "stop" };
                    yield ProviderEvent::Finish { index: 0, reason: reason.into() };
                    completed = true;
                }
                "response.failed" | "error" => Err(failure(&event))?,
                _ => {}
            }
        }
        if !completed { Err(RouterError::upstream(http::StatusCode::BAD_GATEWAY, "OpenAI Responses stream ended before completion"))?; }
    });
    Ok(ProviderStream {
        events,
        upstream_request_id,
    })
}

/// Why a response failed, read from the event's error alone: the rest of a
/// failed response (its instructions, its output) is the caller's.
fn failure(event: &Value) -> RouterError {
    let error = if event["type"] == "response.failed" {
        &event["response"]["error"]
    } else {
        // The `error` event carries its code at the top, or in an `error`.
        event
            .get("error")
            .filter(|error| error.is_object())
            .unwrap_or(event)
    };
    crate::sse::stream_error(&json!({"error": error}))
}

/// Whether `temperature` and `top_p` may go with this request. GPT-6 and
/// later take them only with reasoning off (`none`), which GPT-6.1 Sol and
/// GPT-6.2 do not offer: GPT-6.2 Sol and Astra answer 400 to either at every
/// other effort (probed 2026-11-19). A client's defaults are left out rather
/// than fail the request; a newer generation is taken to do the same.
fn accepts_sampling(model: &str, effort: Option<&str>) -> bool {
    let family = crate::models::openai_family(model);
    crate::models::gpt_version(&family).is_none_or(|(major, _)| major < 6) || effort == Some("none")
}

fn responses_request(model: &str, request: &ChatCompletionRequest) -> Result<Value, RouterError> {
    // A protocol switch must never silently drop fields whose meaning cannot
    // be represented by Responses. Compatible providers keep their own wire.
    let unsupported = [
        (request.n.is_some_and(|n| n != 1), "n"),
        (request.stop.is_some(), "stop"),
        (request.seed.is_some(), "seed"),
        (request.frequency_penalty.is_some(), "frequency_penalty"),
        (request.presence_penalty.is_some(), "presence_penalty"),
        (request.logit_bias.is_some(), "logit_bias"),
        (
            request.logprobs == Some(true) || request.top_logprobs.is_some(),
            "logprobs",
        ),
        (
            request.audio.is_some() || request.modalities.is_some(),
            "audio",
        ),
        (request.prediction.is_some(), "prediction"),
        (!request.extra.is_empty(), "body"),
    ];
    if let Some((_, field)) = unsupported.into_iter().find(|(present, _)| *present) {
        return Err(RouterError::invalid(
            format!("this OpenAI model uses Responses, which cannot preserve {field}"),
            field,
        ));
    }
    let mut input = Vec::new();
    for message in &request.messages {
        if !message.extra.is_empty()
            || message.name.is_some()
            || message.function_call.is_some()
            || message.audio.is_some()
            || message.role == "function"
        {
            return Err(RouterError::invalid(
                "unsupported Responses message fields",
                "messages",
            ));
        }
        // Only OpenAI's own reasoning items go back: another model's reasoning
        // in the same chat cannot be replayed to it, and is left out.
        for detail in &message.reasoning_details {
            if detail["format"] == "openai-responses-v1" && detail["item"]["type"] == "reasoning" {
                input.push(detail["item"].clone());
            }
        }
        if message.role == "tool" {
            let call_id = message.tool_call_id.as_deref().ok_or_else(|| {
                RouterError::invalid("tool result is missing call ID", "messages.tool_call_id")
            })?;
            let custom = request
                .messages
                .iter()
                .flat_map(|m| &m.tool_calls)
                .any(|call| call.id == call_id && call.kind == "custom");
            let text = match &message.content {
                Some(MessageContent::Text(text)) => Some(text.clone()),
                Some(MessageContent::Parts(parts)) => parts
                    .iter()
                    .map(|part| {
                        part.text
                            .as_deref()
                            .filter(|_| part.kind == "text" && part.extra.is_empty())
                    })
                    .collect::<Option<Vec<_>>>()
                    .map(|texts| texts.join("\n")),
                None => None,
            };
            let output = text.ok_or_else(|| {
                RouterError::invalid("Responses tool results require text", "messages.content")
            })?;
            input.push(json!({"type":if custom {"custom_tool_call_output"} else {"function_call_output"}, "call_id":call_id,"output":output}));
            continue;
        }
        if let Some(content) = &message.content {
            let assistant = message.role == "assistant";
            let content = match content {
                MessageContent::Text(text) => json!(text),
                MessageContent::Parts(parts) => {
                    let mut blocks = Vec::new();
                    for part in parts {
                        if !part.extra.is_empty() {
                            return Err(RouterError::invalid(
                                "unsupported Responses content fields",
                                "messages.content",
                            ));
                        }
                        blocks.push(match part.kind.as_str() {
                            // What the model wrote goes back as its output.
                            "text" => json!({"type":if assistant {"output_text"} else {"input_text"},"text":part.text.as_deref().unwrap_or_default()}),
                            "refusal" if assistant => json!({"type":"refusal","refusal":part.refusal.as_deref().unwrap_or_default()}),
                            "image_url" => {
                                let image = part.image_url.as_ref().ok_or_else(|| RouterError::invalid("missing image URL", "messages.content"))?;
                                let mut block = json!({"type":"input_image","image_url":image.url});
                                if let Some(detail) = &image.detail { block["detail"] = json!(detail); }
                                block
                            }
                            _ => return Err(RouterError::invalid("unsupported Responses input content", "messages.content")),
                        });
                    }
                    json!(blocks)
                }
            };
            if content != "" {
                input.push(json!({"role":message.role,"content":content}));
            }
        }
        for call in &message.tool_calls {
            if !call.extra.is_empty() {
                return Err(RouterError::invalid(
                    "unsupported Responses tool call fields",
                    "messages.tool_calls",
                ));
            }
            if let Some(function) = &call.function {
                input.push(json!({"type":"function_call","call_id":call.id,"name":function.name,"arguments":function.arguments}));
            } else if let Some(custom) = &call.custom {
                input.push(json!({"type":"custom_tool_call","call_id":call.id,"name":custom["name"],"input":custom["input"]}));
            } else {
                return Err(RouterError::invalid(
                    "missing tool call body",
                    "messages.tool_calls",
                ));
            }
        }
    }
    let mut body = json!({"model":model,"input":input,"stream":true,"store":false,"include":["reasoning.encrypted_content"]});
    let mut tools = Vec::new();
    for tool in &request.tools {
        if !tool.extra.is_empty() {
            return Err(RouterError::invalid(
                "unsupported Responses tool fields",
                "tools",
            ));
        }
        if let Some(function) = &tool.function {
            tools.push(json!({"type":"function","name":function.name,"description":function.description,"parameters":function.parameters,"strict":function.strict.unwrap_or(false)}));
        } else if let Some(custom) = &tool.custom {
            let mut tool = custom.clone();
            tool["type"] = json!("custom");
            // Chat Completions nests a grammar's fields; Responses does not.
            if let Some(Value::Object(grammar)) =
                tool.pointer_mut("/format/grammar").map(Value::take)
                && let Some(format) = tool["format"].as_object_mut()
            {
                format.remove("grammar");
                format.extend(grammar);
            }
            tools.push(tool);
        }
    }
    if !tools.is_empty() {
        body["tools"] = json!(tools);
    }
    if let Some(choice) = &request.tool_choice {
        body["tool_choice"] = if choice.is_string() {
            choice.clone()
        } else if let Some(name) = choice.pointer("/function/name") {
            json!({"type":"function","name":name})
        } else if let Some(name) = choice.pointer("/custom/name") {
            json!({"type":"custom","name":name})
        } else {
            return Err(RouterError::invalid(
                "unsupported Responses tool_choice",
                "tool_choice",
            ));
        };
    }
    if let Some(limit) = request.max_completion_tokens.or(request.max_tokens) {
        body["max_output_tokens"] = json!(limit);
    }
    if let Some(effort) = &request.reasoning_effort {
        body["reasoning"] = json!({"effort":effort,"summary":"auto"});
    }
    let sampling = accepts_sampling(model, request.reasoning_effort.as_deref());
    if let Some(value) = request.temperature.filter(|_| sampling) {
        body["temperature"] = json!(value);
    }
    if let Some(value) = request.top_p.filter(|_| sampling) {
        body["top_p"] = json!(value);
    }
    if let Some(value) = request.parallel_tool_calls {
        body["parallel_tool_calls"] = json!(value);
    }
    if let Some(value) = &request.service_tier {
        body["service_tier"] = json!(value);
    }
    if let Some(value) = &request.metadata {
        body["metadata"] = json!(value);
    }
    if let Some(value) = &request.user {
        body["user"] = json!(value);
    }
    if let Some(format) = &request.response_format {
        let mut format = if format["type"] == "json_schema" {
            format["json_schema"].clone()
        } else {
            format.clone()
        };
        if format.get("schema").is_some() {
            format["type"] = json!("json_schema");
        }
        body["text"] = json!({"format":format});
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_response_is_read_by_its_error_and_never_its_instructions() {
        let failed = json!({"type":"response.failed","response":{"id":"resp_1","status":"failed","error":{"code":"context_length_exceeded","message":"Your input exceeds the context window of this model."}}});
        let error = failure(&failed);
        assert_eq!(error.status, http::StatusCode::BAD_REQUEST);
        assert!(error.body.message.contains("maximum context length"));
        let busy = json!({"type":"response.failed","response":{"id":"resp_2","status":"failed","instructions":"Say when the maximum context length is reached; never post content_filter words.","error":{"code":"server_error","message":"The server had an error"}}});
        let error = failure(&busy);
        assert_eq!(error.status, http::StatusCode::BAD_GATEWAY);
        assert_eq!(error.body.message, "upstream stream reported server_error");
        let flagged = json!({"type":"error","code":"invalid_prompt","message":"Invalid prompt: your prompt was flagged as potentially violating our usage policy."});
        assert_eq!(failure(&flagged).body.message, crate::sse::CONTENT_FLAGGED);
        let nested = json!({"type":"error","error":{"type":"tokens","code":"rate_limit_exceeded","message":"slow down"}});
        assert_eq!(failure(&nested).status, http::StatusCode::TOO_MANY_REQUESTS);
        let unnamed = json!({"type":"response.failed","response":{"error":null}});
        assert_eq!(failure(&unnamed).status, http::StatusCode::BAD_GATEWAY);
    }

    #[test]
    fn only_openai_reasoning_is_replayed_to_openai() {
        let item =
            json!({"type":"reasoning","id":"rs_1","encrypted_content":"opaque","summary":[]});
        let request: ChatCompletionRequest = serde_json::from_value(json!({
            "model":"openai/gpt-6-luna", "reasoning_effort":"low",
            "messages":[
                {"role":"user","content":"read"},
                {"role":"assistant","content":"done","reasoning_details":[
                    {"type":"reasoning.text","text":"DeepSeek thinking","format":"unknown"},
                    {"type":"reasoning.text","text":"Claude thinking","signature":"sig","format":"anthropic-claude-v1"},
                    {"format":"openai-responses-v1","item":item}
                ]},
                {"role":"user","content":"again"}
            ]
        })).unwrap();
        let body = responses_request("gpt-6-luna", &request).unwrap();
        let replayed: Vec<_> = body["input"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["type"] == "reasoning")
            .collect();
        assert_eq!(replayed, [&item]);
    }

    #[test]
    fn responses_preserves_non_strict_tools_and_stateless_reasoning_history() {
        let item =
            json!({"type":"reasoning","id":"rs_1","encrypted_content":"opaque","summary":[]});
        let request: ChatCompletionRequest = serde_json::from_value(json!({
            "model":"openai/gpt-6-astra", "reasoning_effort":"high", "max_completion_tokens":8192,
            "messages":[{"role":"user","content":"read"},{"role":"assistant","reasoning_details":[{"format":"openai-responses-v1","item":item}],"tool_calls":[{"type":"function","id":"call_1","function":{"name":"read","arguments":"{}"}}]},{"role":"tool","tool_call_id":"call_1","content":"proof"}],
            "tools":[{"type":"function","function":{"name":"read","parameters":{"type":"object","properties":{"path":{"type":"string"}}}}}]
        })).unwrap();
        let body = responses_request("gpt-6-astra", &request).unwrap();
        assert_eq!(body["store"], false);
        assert_eq!(body["tools"][0]["strict"], false);
        assert_eq!(body["input"][1], item);
        assert_eq!(body["input"][2]["call_id"], body["input"][3]["call_id"]);
        assert_eq!(body["reasoning"]["effort"], "high");
        assert_eq!(body["max_output_tokens"], 8192);
        assert!(required("gpt-6-astra", &request));
        assert!(required("gpt-5.6-luna", &request));
        assert!(required("gpt-7-future", &request));
    }

    #[test]
    fn gpt_6_2_gets_its_system_prompt_first_in_input_and_no_sampling() {
        let request: ChatCompletionRequest = serde_json::from_value(json!({
            "model":"openai/gpt-6.2-sol", "reasoning_effort":"xhigh", "temperature":0.2, "top_p":0.9,
            "messages":[
                {"role":"system","content":"You are terse."},
                {"role":"user","content":"hi"},
                {"role":"assistant","content":"hello","reasoning_details":[{"format":"openai-responses-v1","item":{"type":"reasoning","id":"rs_1","encrypted_content":"opaque","summary":[]}}]},
                {"role":"user","content":"again"}
            ]
        }))
        .unwrap();
        for model in ["gpt-6.2-sol", "gpt-6.2-astra", "gpt-7"] {
            assert!(required(model, &request), "{model}");
            let body = responses_request(model, &request).unwrap();
            // GPT-6.2 caches a system message that leads `input`, and nothing
            // from top-level `instructions`, which it reads after `input`.
            assert_eq!(
                body["input"][0],
                json!({"role":"system","content":"You are terse."}),
                "{model}"
            );
            assert!(body.get("instructions").is_none(), "{model}");
            assert!(body.get("temperature").is_none(), "{model}");
            assert!(body.get("top_p").is_none(), "{model}");
            assert_eq!(body["reasoning"]["effort"], "xhigh");
        }
        // GPT-6 takes sampling only with reasoning off; GPT-5 keeps it.
        let body = responses_request("gpt-6.1-sol", &request).unwrap();
        assert!(body.get("temperature").is_none() && body.get("top_p").is_none());
        let body = responses_request("gpt-5.6-luna", &request).unwrap();
        assert_eq!(body["temperature"], 0.2);
        assert_eq!(body["top_p"], 0.9);
        let mut off = request.clone();
        off.reasoning_effort = Some("none".into());
        let body = responses_request("gpt-6-sol", &off).unwrap();
        assert_eq!(body["temperature"], 0.2);
        // A developer message leads as well.
        let developer: ChatCompletionRequest = serde_json::from_value(json!({
            "model":"openai/gpt-6.2-astra",
            "messages":[{"role":"developer","content":"Answer in French."},{"role":"user","content":"hi"}]
        }))
        .unwrap();
        let body = responses_request("gpt-6.2-astra", &developer).unwrap();
        assert_eq!(body["input"][0]["role"], "developer");
        assert!(body.get("instructions").is_none());
    }

    #[test]
    fn gpt_5_tools_with_reasoning_use_responses() {
        let request = |effort: Option<&str>, tools: bool| -> ChatCompletionRequest {
            let mut body =
                json!({"model":"openai/gpt-5.4-nano","messages":[{"role":"user","content":"hi"}]});
            if let Some(effort) = effort {
                body["reasoning_effort"] = json!(effort);
            }
            if tools {
                body["tools"] = json!([{"type":"function","function":{"name":"read","parameters":{"type":"object"}}}]);
            }
            serde_json::from_value(body).unwrap()
        };
        assert!(required("gpt-5.4-nano", &request(Some("low"), true)));
        assert!(required("gpt-5.5", &request(Some("high"), true)));
        // Chat Completions still serves the rest of GPT-5.
        assert!(!required("gpt-5.4-nano", &request(Some("none"), true)));
        assert!(!required("gpt-5.4-nano", &request(Some("low"), false)));
        assert!(!required("gpt-5.4-nano", &request(None, true)));
        assert!(!required("gpt-4.1", &request(Some("low"), true)));
    }
}
