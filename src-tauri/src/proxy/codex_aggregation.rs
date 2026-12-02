use std::{sync::OnceLock, time::Duration};

use axum::http::{header, HeaderMap};
use serde_json::Value;

use super::error::ProxyError;

const OFFICIAL_RESPONSES: &str = "https://chatgpt.com/backend-api/codex/responses";

pub(super) fn official_request(
    endpoint: &str,
    body: &Value,
    headers: &HeaderMap,
) -> Result<reqwest::RequestBuilder, ProxyError> {
    // No provider-controlled URLs, proxies or overrides on this path. Never
    // redirect a native login token, even if the first hop returns a 3xx.
    static CLIENT: OnceLock<Result<reqwest::Client, reqwest::Error>> = OnceLock::new();
    if endpoint.split('?').next() != Some("/responses") {
        return Err(ProxyError::InvalidRequest(
            "Codex aggregation uses local compaction, not the upstream compact endpoint".into(),
        ));
    }
    let auth = headers.get(header::AUTHORIZATION).filter(|value| {
        let mut words = value.to_str().unwrap_or_default().split_whitespace();
        matches!((words.next(), words.next(), words.next()), (Some(scheme), Some(token), None) if scheme.eq_ignore_ascii_case("bearer") && token != "PROXY_MANAGED")
    }).ok_or_else(|| ProxyError::AuthError("Sign in with ChatGPT in Codex to use the official aggregation source".into()))?;
    let client = CLIENT
        .get_or_init(|| {
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(600))
                .connect_timeout(Duration::from_secs(30))
                .build()
        })
        .as_ref()
        .map_err(|_| {
            ProxyError::Internal("Could not initialize official Codex transport".into())
        })?;
    let mut request = client
        .post(OFFICIAL_RESPONSES)
        .header(header::AUTHORIZATION, auth);
    for name in [
        "chatgpt-account-id",
        "originator",
        "version",
        "user-agent",
        "session_id",
        "x-codex-turn-state",
        "x-codex-turn-metadata",
        "x-openai-internal-codex-responses-lite",
        "accept",
    ] {
        if let Some(value) = headers.get(name) {
            request = request.header(name, value);
        }
    }
    Ok(request.json(body))
}

pub(super) fn portable_body(
    body: &mut Value,
    model: &str,
    scope: Option<&ReasoningScope>,
) -> Result<(), ProxyError> {
    let root = body.as_object_mut().ok_or_else(|| {
        ProxyError::InvalidRequest("Expected a Codex Responses request object".into())
    })?;
    let cannot_resume = || {
        ProxyError::InvalidRequest("This conversation relies on provider-specific state. Start a new Codex conversation to switch sources.".into())
    };
    if ["previous_response_id", "conversation", "container"]
        .iter()
        .any(|key| root.get(*key).is_some_and(|v| !v.is_null()))
    {
        return Err(cannot_resume());
    }
    if ["input", "tools", "additional_tools"].iter().any(|key| {
        root.get(*key)
            .is_some_and(|v| contains_private_reference(v, 0))
    }) {
        return Err(cannot_resume());
    }
    root.insert("model".into(), Value::String(model.into()));
    // The HTTP client resends the portable transcript. Do not ask an upstream
    // to store a conversation or replay item IDs from another account.
    root.insert("store".into(), Value::Bool(false));
    root.remove("prompt_cache_key");
    let Some(input) = root.get_mut("input") else {
        return Ok(());
    };
    if input.is_object() {
        *input = Value::Array(vec![std::mem::take(input)]);
    }
    if let Some(items) = input.as_array_mut() {
        for item in items.iter() {
            let kind = item.get("type").and_then(Value::as_str);
            if matches!(
                kind,
                Some(
                    "compaction"
                        | "compaction_summary"
                        | "context_compaction"
                        | "compaction_trigger"
                        | "item_reference"
                )
            ) {
                return Err(cannot_resume());
            }
        }
        // Encrypted reasoning is not a portable part of the transcript. Text
        // messages (including Codex's local summary) and tool-call IDs remain.
        items.retain_mut(|item| {
            let Some(item) = item.as_object_mut() else {
                return true;
            };
            item.remove("id");
            let encrypted = item.remove("encrypted_content");
            if item.get("type").and_then(Value::as_str) != Some("reasoning") {
                return true;
            }
            let Some(verified) = encrypted
                .as_ref()
                .and_then(Value::as_str)
                .and_then(|text| scope?.unwrap(text))
            else {
                return false;
            };
            item.insert("encrypted_content".into(), Value::String(verified.into()));
            true
        });
    }
    Ok(())
}

fn contains_private_reference(value: &Value, depth: usize) -> bool {
    match value {
        Value::Array(items) => items.iter().any(|v| contains_private_reference(v, depth)),
        Value::Object(obj) => {
            obj.get("type").and_then(Value::as_str) == Some("encrypted_content")
                || obj.iter().any(|(key, value)| {
                    match key.as_str() {
                        "file_id" | "file_ids" | "container_id" | "vector_store_ids"
                        | "conversation_id" => !value.is_null(),
                        "encrypted_content" => depth != 0 && !value.is_null(),
                        // Tool args and schemas are user-defined data, not wire references.
                        "arguments" | "parameters" => false,
                        _ => contains_private_reference(value, depth + 1),
                    }
                })
        }
        _ => false,
    }
}

pub(super) fn upstream_headers(
    headers: &HeaderMap,
    official_auth: Option<&(String, String)>,
    turn_scope: Option<&ReasoningScope>,
) -> Result<HeaderMap, ProxyError> {
    // Private client auth and cookies never enter the generic forwarder.
    let mut result = HeaderMap::new();
    for name in ["accept", "content-type"] {
        if let Some(value) = headers.get(name) {
            result.insert(name, value.clone());
        }
    }
    if let Some((token, account_id)) = official_auth {
        for (name, value) in [
            ("authorization", format!("Bearer {token}")),
            ("chatgpt-account-id", account_id.clone()),
        ] {
            let mut value = value
                .parse::<header::HeaderValue>()
                .map_err(|_| ProxyError::AuthError("Invalid file-backed Codex login".into()))?;
            value.set_sensitive(true);
            result.insert(name, value);
        }
        for name in [
            "originator",
            "version",
            "user-agent",
            "session_id",
            "x-codex-turn-metadata",
            "x-openai-internal-codex-responses-lite",
        ] {
            if let Some(value) = headers.get(name) {
                result.insert(name, value.clone());
            }
        }
        if let Some(value) = headers
            .get("x-codex-turn-state")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| turn_scope?.unwrap(v))
            .and_then(|v| v.parse::<header::HeaderValue>().ok())
        {
            result.insert("x-codex-turn-state", value);
        }
    }
    Ok(result)
}

pub(super) fn protect_turn_state(
    response: &mut axum::response::Response,
    scope: Option<&ReasoningScope>,
) {
    let value = response
        .headers_mut()
        .remove("x-codex-turn-state")
        .and_then(|value| {
            let text = value.to_str().ok()?;
            if text.len() >= 16 * 1024 {
                return None;
            }
            scope?.wrap(text).parse::<header::HeaderValue>().ok()
        });
    if let Some(value) = value {
        response.headers_mut().insert("x-codex-turn-state", value);
    }
}

/// Bind opaque reasoning to the selected route and thread. Codex only stores
/// and echoes this field; the proxy unwraps it for the original upstream.
/// Nothing from a conversation is stored in CC-Switch.
#[derive(Clone)]
pub(super) struct ReasoningScope {
    token: uuid::Uuid,
    route: String,
}

impl ReasoningScope {
    pub(super) fn new(
        token: &str,
        model: &str,
        fingerprint: &str,
        account: Option<&str>,
        headers: &HeaderMap,
    ) -> Option<Self> {
        let thread = ["session_id", "session-id", "thread-id"]
            .into_iter()
            .find_map(|name| headers.get(name))
            .and_then(|s| s.to_str().ok())
            .filter(|s| !s.is_empty())?;
        Some(Self {
            token: uuid::Uuid::parse_str(token).ok()?,
            route: format!(
                "{thread}\0{model}\0{fingerprint}\0{}",
                account.unwrap_or("third-party")
            ),
        })
    }

    pub(super) fn turn(&self, headers: &HeaderMap) -> Option<Self> {
        let metadata =
            serde_json::from_slice::<Value>(headers.get("x-codex-turn-metadata")?.as_bytes())
                .ok()?;
        let turn = metadata
            .get("turn_id")
            .or_else(|| metadata.get("turnId"))?
            .as_str()?;
        if turn.is_empty() {
            return None;
        }
        Some(Self {
            token: self.token,
            route: format!("{}\0turn:{turn}", self.route),
        })
    }

    fn mac(&self, value: &str) -> hmac::Hmac<sha2::Sha256> {
        use hmac::Mac;
        let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(self.token.as_bytes())
            .expect("valid HMAC key");
        mac.update(b"codex-aggregation-reasoning-v1\0");
        mac.update(self.route.as_bytes());
        mac.update(b"\0");
        mac.update(value.as_bytes());
        mac
    }

    fn wrap(&self, value: &str) -> String {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        use hmac::Mac;
        format!(
            "ccs-reasoning-v1:{}:{value}",
            URL_SAFE_NO_PAD.encode(self.mac(value).finalize().into_bytes())
        )
    }

    fn unwrap<'a>(&self, bound: &'a str) -> Option<&'a str> {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        use hmac::Mac;
        let (signature, value) = bound.strip_prefix("ccs-reasoning-v1:")?.split_once(':')?;
        let signature = URL_SAFE_NO_PAD.decode(signature).ok()?;
        self.mac(value).verify_slice(&signature).ok().map(|_| value)
    }

    fn wrap_output(&self, item: &mut Value) -> bool {
        if item.get("type").and_then(Value::as_str) == Some("reasoning") {
            if let Some(encrypted) = item.get_mut("encrypted_content") {
                if let Some(text) = encrypted.as_str() {
                    *encrypted = Value::String(self.wrap(text));
                    return true;
                }
            }
        }
        false
    }

    fn wrap_event(&self, event: &mut Value) -> bool {
        let mut changed = event
            .get_mut("item")
            .is_some_and(|item| self.wrap_output(item));
        let target = if event.get("response").is_some() {
            &mut event["response"]
        } else {
            event
        };
        if let Some(items) = target.get_mut("output").and_then(Value::as_array_mut) {
            for item in items {
                changed |= self.wrap_output(item);
            }
        }
        changed
    }

    pub(super) async fn wrap_response(
        &self,
        response: axum::response::Response,
    ) -> axum::response::Response {
        use axum::body::{to_bytes, Body};
        use futures::StreamExt;
        if !response.status().is_success() {
            return response;
        }
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|h| h.to_str().ok())
            .unwrap_or_default();
        let sse = content_type.starts_with("text/event-stream");
        if !(sse || content_type.starts_with("application/json"))
            || response.headers().contains_key(header::CONTENT_ENCODING)
        {
            return response;
        }
        let (mut parts, body) = response.into_parts();
        parts.headers.remove(header::CONTENT_LENGTH);
        let body = if sse {
            let scope = self.clone();
            let stream = async_stream::stream! {
                let mut body = body.into_data_stream();
                let mut buffer = bytes::BytesMut::new();
                let mut oversized = false;
                while let Some(chunk) = body.next().await {
                    match chunk {
                        Err(error) => { yield Err(error); return; }
                        Ok(chunk) => {
                            buffer.extend_from_slice(&chunk);
                            while let Some(end) = buffer.iter().position(|byte| *byte == b'\n') {
                                let mut line = buffer.split_to(end + 1).freeze();
                                if !oversized && line.len() <= 2 * 1024 * 1024 {
                                    if let Some(data) = line.strip_prefix(b"data:") {
                                        if let Ok(mut event) = serde_json::from_slice::<Value>(data) {
                                            if scope.wrap_event(&mut event) {
                                                line = bytes::Bytes::from(format!("data: {event}\n"));
                                            }
                                        }
                                    }
                                }
                                oversized = false;
                                yield Ok(line);
                            }
                            if buffer.len() > 2 * 1024 * 1024 { oversized = true; yield Ok(buffer.split().freeze()); }
                        }
                    }
                }
                if !buffer.is_empty() { yield Ok(buffer.freeze()); }
            };
            Body::from_stream(stream)
        } else {
            match to_bytes(body, 32 * 1024 * 1024).await {
                Ok(raw) => match serde_json::from_slice::<Value>(&raw) {
                    Ok(mut event) => {
                        if self.wrap_event(&mut event) {
                            Body::from(event.to_string())
                        } else {
                            Body::from(raw)
                        }
                    }
                    _ => Body::from(raw),
                },
                Err(_) => {
                    return axum::response::IntoResponse::into_response(ProxyError::ForwardFailed(
                        "Codex aggregation response could not be read".into(),
                    ))
                }
            }
        };
        axum::response::Response::from_parts(parts, body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn official_credentials_are_only_for_the_fixed_official_endpoint() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer fake-login".parse().unwrap());
        headers.insert("chatgpt-account-id", "account".parse().unwrap());
        headers.insert("cookie", "private".parse().unwrap());
        headers.insert("x-api-key", "wrong-key".parse().unwrap());
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join("auth.json"), br#"{"auth_mode":"chatgpt","tokens":{"access_token":"file-login","account_id":"file-account"}}"#).unwrap();
        headers.insert(
            "x-openai-internal-codex-responses-lite",
            "true".parse().unwrap(),
        );
        std::fs::write(home.path().join("config.toml"), "").unwrap();
        let official_auth = crate::services::codex_aggregation::native_auth(home.path()).unwrap();
        let official = upstream_headers(&headers, Some(&official_auth), None).unwrap();
        let request = official_request("/responses", &json!({"model":"official"}), &official)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(request.url().as_str(), OFFICIAL_RESPONSES);
        assert_eq!(request.headers()["authorization"], "Bearer file-login");
        assert_eq!(request.headers()["chatgpt-account-id"], "file-account");
        assert!(request
            .headers()
            .contains_key("x-openai-internal-codex-responses-lite"));
        assert!(request.headers().get("cookie").is_none());
        let member = upstream_headers(&headers, None, None).unwrap();
        for name in ["authorization", "chatgpt-account-id", "cookie", "x-api-key"] {
            assert!(!member.contains_key(name));
        }
        assert!(official_request("/responses", &json!({}), &member).is_err());
        assert!(official_request("/responses/compact", &json!({}), &official).is_err());
        std::fs::write(
            home.path().join("auth.json"),
            br#"{"OPENAI_API_KEY":"third-party"}"#,
        )
        .unwrap();
        assert!(crate::services::codex_aggregation::native_auth(home.path()).is_err());
    }

    #[test]
    fn portable_tool_history_and_summary_survive_but_opaque_state_cannot_cross_sources() {
        let mut headers = HeaderMap::new();
        headers.insert("session_id", "thread".parse().unwrap());
        let token = uuid::Uuid::new_v4().to_string();
        let first = ReasoningScope::new(&token, "first", "fingerprint-1", None, &headers).unwrap();
        let second =
            ReasoningScope::new(&token, "second", "fingerprint-2", None, &headers).unwrap();
        let original = json!({"model":"first", "input":[
            {"type":"message", "role":"user", "content":"local summary"},
            {"type":"reasoning", "encrypted_content":first.wrap("signed")},
            {"type":"function_call", "name":"tool", "call_id":"call", "arguments":"{}", "id":"fc_provider"},
            {"type":"function_call_output", "call_id":"call", "output":"result"}
        ]});
        let mut same = original.clone();
        portable_body(&mut same, "first", Some(&first)).unwrap();
        assert_eq!(same["input"][1]["encrypted_content"], "signed");
        let mut changed = original;
        portable_body(&mut changed, "second", Some(&second)).unwrap();
        assert_eq!(changed["input"].as_array().unwrap().len(), 3);
        assert_eq!(changed["input"][0]["content"], "local summary");
        assert_eq!(
            changed["input"][1]["call_id"],
            changed["input"][2]["call_id"]
        );
        assert!(changed["input"][1].get("id").is_none());
        assert_eq!(changed["store"], false);
        assert!(portable_body(&mut json!({"previous_response_id":"old"}), "second", None).is_err());
        assert!(portable_body(
            &mut json!({"input":[{"type":"compaction","encrypted_content":"old"}]}),
            "second",
            None
        )
        .is_err());
    }
    #[test]
    fn nested_private_references_are_rejected_before_forwarding() {
        for input in [
            json!([{"type":"message","role":"user","content":[{"type":"input_image","file_id":"private"}]}]),
            json!([{"type":"function_call_output","call_id":"call","output":[{"type":"encrypted_content","encrypted_content":"private"}]}]),
        ] {
            assert!(portable_body(&mut json!({"input":input}), "second", None).is_err());
        }
        let mut portable = json!({"input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":"data:image/png;base64,AA"}]}]});
        assert!(portable_body(&mut portable, "second", None).is_ok());
    }

    #[test]
    fn official_turn_state_is_only_replayed_within_its_originating_turn() {
        let mut headers = HeaderMap::new();
        headers.insert("session_id", "thread".parse().unwrap());
        let token = uuid::Uuid::new_v4().to_string();
        let scope = ReasoningScope::new(&token, "model", "provider", None, &headers).unwrap();
        headers.insert(
            "x-codex-turn-metadata",
            r#"{"turn_id":"first"}"#.parse().unwrap(),
        );
        let first = scope.turn(&headers).unwrap();
        let mut response = axum::response::Response::new(axum::body::Body::empty());
        response
            .headers_mut()
            .insert("x-codex-turn-state", "opaque".parse().unwrap());
        protect_turn_state(&mut response, Some(&first));
        let protected = response.headers()["x-codex-turn-state"].to_str().unwrap();
        assert_eq!(first.unwrap(protected), Some("opaque"));
        headers.insert(
            "x-codex-turn-metadata",
            r#"{"turn_id":"second"}"#.parse().unwrap(),
        );
        assert!(scope.turn(&headers).unwrap().unwrap(protected).is_none());
        let other_account =
            ReasoningScope::new(&token, "model", "provider", Some("other-account"), &headers)
                .unwrap();
        assert!(other_account.unwrap(protected).is_none());
        protect_turn_state(&mut response, None);
        assert!(!response.headers().contains_key("x-codex-turn-state"));
    }
}
