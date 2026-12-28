//! The environment variables the router reads by name.
//!
//! The router was called Haarness Router first, and its variables started with
//! `HAARNESS_`. Where one of today's names has no value, the one it had is
//! read, so an environment set up then goes on working.
use std::{env::VarError, ffi::OsString};

const PREFIX: &str = "PENGBY_";
const FORMER_PREFIX: &str = "HAARNESS_";

/// The former name of `name`, if it is one of the router's own.
#[must_use]
pub fn former_name(name: &str) -> Option<String> {
    name.strip_prefix(PREFIX)
        .map(|rest| format!("{FORMER_PREFIX}{rest}"))
}

/// The value of `name`, or of its former name where it is unset or empty.
#[must_use]
pub fn variable(name: &str) -> Option<OsString> {
    variable_from(|name| std::env::var_os(name), name)
}

fn variable_from(read: impl Fn(&str) -> Option<OsString>, name: &str) -> Option<OsString> {
    let current = read(name);
    if current.as_ref().is_some_and(|value| !value.is_empty()) {
        return current;
    }
    former_name(name)
        .and_then(|former| read(&former))
        .filter(|value| current.is_none() || !value.is_empty())
        .or(current)
}

/// [`variable`] as text, as [`std::env::var`] gives it.
pub fn text(name: &str) -> Result<String, VarError> {
    variable(name)
        .ok_or(VarError::NotPresent)?
        .into_string()
        .map_err(VarError::NotUnicode)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_former_name_counts_where_the_new_one_has_no_value() {
        type Set = &'static [(&'static str, &'static str)];
        let read = |pairs: Set| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| OsString::from(value))
            }
        };
        let cases: [(Set, Option<&str>); 6] = [
            (&[], None),
            (&[("HAARNESS_ROUTER_KEY", "old")], Some("old")),
            (&[("PENGBY_ROUTER_KEY", "new")], Some("new")),
            (
                &[("PENGBY_ROUTER_KEY", "new"), ("HAARNESS_ROUTER_KEY", "old")],
                Some("new"),
            ),
            (
                &[("PENGBY_ROUTER_KEY", ""), ("HAARNESS_ROUTER_KEY", "old")],
                Some("old"),
            ),
            (&[("PENGBY_ROUTER_KEY", "")], Some("")),
        ];
        for (pairs, expected) in cases {
            assert_eq!(
                variable_from(read(pairs), "PENGBY_ROUTER_KEY"),
                expected.map(OsString::from),
                "{pairs:?}"
            );
        }
        // A name of the person's own is read as it is written.
        let read = read(&[("HAARNESS_KEY", "old")]);
        assert_eq!(variable_from(read, "MY_KEY"), None);
        assert_eq!(variable_from(read, "HAARNESS_KEY"), Some("old".into()));
        assert_eq!(former_name("OPENAI_API_KEY"), None);
    }
}
