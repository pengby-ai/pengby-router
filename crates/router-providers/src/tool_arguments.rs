use router_core::RouterError;
use serde_json::{Value, json};

/// A replayed call's arguments as JSON. A call of a tool without parameters
/// may come back with none written at all, which is no arguments, not
/// malformed ones.
pub(crate) fn parse(arguments: &str) -> Result<Value, RouterError> {
    if arguments.trim().is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_str(arguments).map_err(|error| {
        RouterError::invalid(
            format!("tool arguments are not valid JSON: {error}"),
            "messages.tool_calls.function.arguments",
        )
    })
}
