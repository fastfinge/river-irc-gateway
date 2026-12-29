//! The JSONL event model of `riverctl message stream --format json`.
//!
//! Deliberately forgiving. riverctl's own README tells consumers to key off
//! `type` and tolerate unknown fields, because new fields are added to these
//! events regularly and an unknown *event kind* arrives with a riverctl
//! upgrade. So nothing here is strict: every field is optional, an unknown
//! `type` becomes [`RiverEvent::Unknown`], and unparseable lines are dropped
//! with a warning rather than killing the stream.

use std::collections::HashMap;

use serde::Deserialize;

/// One line of the stream.
#[derive(Debug, Clone, PartialEq)]
pub enum RiverEvent {
    /// A new message. `content` is set.
    Message(MessageFields),
    /// An existing message's content changed.
    Edit(MessageFields),
    /// An existing message was deleted. No `content`.
    Delete(MessageFields),
    /// The reactions on a message changed.
    Reaction(MessageFields),
    MemberAdded(MemberFields),
    MemberRemoved(MemberFields),
    NicknameChanged(NicknameFields),
    BanAdded(BanFields),
    BanRemoved(BanFields),
    ConfigChanged(ConfigFields),
    /// A kind this build does not know. Ignored, but visible in debug logs so
    /// an operator can see that a riverctl upgrade added a kind.
    Unknown {
        kind: String,
    },
}

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct MessageFields {
    #[serde(default)]
    pub message_id: Option<String>,
    #[serde(default)]
    pub room: Option<String>,
    /// Short 8-character member id. Display only: never a trust decision.
    #[serde(default)]
    pub author: Option<String>,
    /// The author's full base58 verifying key. `null` when the author has left
    /// the room.
    #[serde(default)]
    pub author_verifying_key: Option<String>,
    #[serde(default)]
    pub nickname: Option<String>,
    #[serde(default)]
    pub content: Option<String>,
    /// riverctl's signed timestamp. Kept as raw JSON because its shape is
    /// riverctl's business, not ours.
    #[serde(default)]
    pub timestamp: Option<serde_json::Value>,
    #[serde(default)]
    pub edited: bool,
    #[serde(default)]
    pub reply_to: Option<ReplyTo>,
    /// emoji -> count (a `reaction` event) or whatever a future riverctl puts
    /// here. Rendered generically.
    #[serde(default)]
    pub reactions: Option<serde_json::Value>,
    #[serde(default)]
    pub reactors: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct ReplyTo {
    /// A display nickname, NOT a member id — riverctl is explicit about this.
    #[serde(default)]
    pub author: Option<String>,
    #[serde(default)]
    pub author_id: Option<String>,
    #[serde(default)]
    pub message_id: Option<String>,
    #[serde(default)]
    pub preview: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct MemberFields {
    #[serde(default)]
    pub room: Option<String>,
    #[serde(default)]
    pub member: Option<String>,
    #[serde(default)]
    pub member_verifying_key: Option<String>,
    #[serde(default)]
    pub nickname: Option<String>,
    #[serde(default)]
    pub how: Option<String>,
    #[serde(default)]
    pub provisional: bool,
    #[serde(default)]
    pub invited_by: Option<String>,
    #[serde(default)]
    pub invited_by_verifying_key: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct NicknameFields {
    #[serde(default)]
    pub room: Option<String>,
    #[serde(default)]
    pub member: Option<String>,
    #[serde(default)]
    pub member_verifying_key: Option<String>,
    #[serde(default)]
    pub previous_nickname: Option<String>,
    #[serde(default)]
    pub nickname: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct BanFields {
    #[serde(default)]
    pub room: Option<String>,
    #[serde(default)]
    pub ban_id: Option<String>,
    #[serde(default)]
    pub banned_member: Option<String>,
    #[serde(default)]
    pub banned_member_verifying_key: Option<String>,
    #[serde(default)]
    pub banned_by: Option<String>,
    #[serde(default)]
    pub banned_by_verifying_key: Option<String>,
    #[serde(default)]
    pub banned_at: Option<String>,
    #[serde(default)]
    pub provisional: bool,
    #[serde(default)]
    pub effective: bool,
}

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct ConfigFields {
    #[serde(default)]
    pub room: Option<String>,
    #[serde(default)]
    pub configuration_version: Option<u64>,
    #[serde(default)]
    pub previous_configuration_version: Option<u64>,
    #[serde(default)]
    pub changed: Vec<String>,
}

/// Parse one stream line. `Ok(None)` means "nothing to do" (an empty line, or
/// a stray non-JSON banner); `Err` means the line was not JSON at all.
pub fn parse_line(line: &str) -> anyhow::Result<Option<RiverEvent>> {
    let line = line.trim();
    if line.is_empty() {
        return Ok(None);
    }
    let value: serde_json::Value =
        serde_json::from_str(line).map_err(|e| anyhow::anyhow!("not JSON: {e}"))?;
    let Some(kind) = value.get("type").and_then(|t| t.as_str()) else {
        return Ok(None);
    };
    let event = match kind {
        "message" => RiverEvent::Message(from_value(value)?),
        "edit" => RiverEvent::Edit(from_value(value)?),
        "delete" => RiverEvent::Delete(from_value(value)?),
        "reaction" => RiverEvent::Reaction(from_value(value)?),
        "member_added" => RiverEvent::MemberAdded(from_value(value)?),
        "member_removed" => RiverEvent::MemberRemoved(from_value(value)?),
        "nickname_changed" => RiverEvent::NicknameChanged(from_value(value)?),
        "ban_added" => RiverEvent::BanAdded(from_value(value)?),
        "ban_removed" => RiverEvent::BanRemoved(from_value(value)?),
        "config_changed" => RiverEvent::ConfigChanged(from_value(value)?),
        other => RiverEvent::Unknown {
            kind: other.to_string(),
        },
    };
    Ok(Some(event))
}

fn from_value<T: for<'de> Deserialize<'de>>(value: serde_json::Value) -> anyhow::Result<T> {
    serde_json::from_value(value).map_err(|e| anyhow::anyhow!("unexpected event shape: {e}"))
}

impl RiverEvent {
    pub fn kind(&self) -> &str {
        match self {
            RiverEvent::Message(_) => "message",
            RiverEvent::Edit(_) => "edit",
            RiverEvent::Delete(_) => "delete",
            RiverEvent::Reaction(_) => "reaction",
            RiverEvent::MemberAdded(_) => "member_added",
            RiverEvent::MemberRemoved(_) => "member_removed",
            RiverEvent::NicknameChanged(_) => "nickname_changed",
            RiverEvent::BanAdded(_) => "ban_added",
            RiverEvent::BanRemoved(_) => "ban_removed",
            RiverEvent::ConfigChanged(_) => "config_changed",
            RiverEvent::Unknown { kind } => kind,
        }
    }

    /// The room this event belongs to, when the event says.
    pub fn room(&self) -> Option<&str> {
        match self {
            RiverEvent::Message(f) | RiverEvent::Edit(f) | RiverEvent::Delete(f) => {
                f.room.as_deref()
            }
            RiverEvent::Reaction(f) => f.room.as_deref(),
            RiverEvent::MemberAdded(f) | RiverEvent::MemberRemoved(f) => f.room.as_deref(),
            RiverEvent::NicknameChanged(f) => f.room.as_deref(),
            RiverEvent::BanAdded(f) | RiverEvent::BanRemoved(f) => f.room.as_deref(),
            RiverEvent::ConfigChanged(f) => f.room.as_deref(),
            RiverEvent::Unknown { .. } => None,
        }
    }

    /// The member this event is about, when it has one. `verifying_key` is the
    /// trustworthy id; `member_id` is the 8-character display label.
    pub fn member(&self) -> Option<MemberRef<'_>> {
        match self {
            RiverEvent::MemberAdded(f) | RiverEvent::MemberRemoved(f) => Some(MemberRef {
                member_id: f.member.as_deref(),
                verifying_key: f.member_verifying_key.as_deref(),
                nickname: f.nickname.as_deref(),
            }),
            _ => None,
        }
    }
}

pub struct MemberRef<'a> {
    pub member_id: Option<&'a str>,
    pub verifying_key: Option<&'a str>,
    pub nickname: Option<&'a str>,
}

/// Render a riverctl timestamp for display. riverctl's signed timestamps are
/// not plain strings, so this accepts whatever shape appears and falls back to
/// nothing rather than guessing wrong.
pub fn timestamp_display(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => n.as_u64().map(crate::auth::format_epoch),
        serde_json::Value::Object(map) => {
            for key in ["timestamp", "time", "secs", "seconds", "unix", "at"] {
                if let Some(inner) = map.get(key) {
                    if let Some(s) = timestamp_display(inner) {
                        return Some(s);
                    }
                }
            }
            None
        }
        _ => None,
    }
}

/// Render a reactions value (`{ "👍": 2 }`) as a human phrase.
pub fn render_reactions(value: &serde_json::Value) -> Option<String> {
    let map: HashMap<String, serde_json::Value> = match value {
        serde_json::Value::Object(map) => map.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        _ => return None,
    };
    if map.is_empty() {
        return None;
    }
    let mut parts: Vec<String> = map
        .into_iter()
        .map(|(emoji, count)| {
            let n = match &count {
                serde_json::Value::Number(n) => n.as_u64().unwrap_or(1),
                serde_json::Value::Array(a) => a.len() as u64,
                _ => 1,
            };
            if n > 1 {
                format!("{emoji} x{n}")
            } else {
                emoji
            }
        })
        .collect();
    parts.sort();
    Some(parts.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_message_event() {
        let line = r#"{"type":"message","message_id":"42","room":"ROOMKEY","author":"abc",
            "author_verifying_key":"VERKEY","nickname":"Sam","content":"hello",
            "timestamp":1700000000,"edited":false}"#;
        let event = parse_line(line).unwrap().unwrap();
        match event {
            RiverEvent::Message(f) => {
                assert_eq!(f.message_id.as_deref(), Some("42"));
                assert_eq!(f.content.as_deref(), Some("hello"));
                assert_eq!(f.nickname.as_deref(), Some("Sam"));
                assert_eq!(f.room.as_deref(), Some("ROOMKEY"));
                assert_eq!(
                    timestamp_display(f.timestamp.as_ref().unwrap()).as_deref(),
                    Some("2023-11-14T22:13:20Z")
                );
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn tolerates_unknown_fields() {
        let line = r#"{"type":"message","message_id":"1","content":"x","brand_new_field":{"a":1}}"#;
        assert!(matches!(
            parse_line(line).unwrap().unwrap(),
            RiverEvent::Message(_)
        ));
    }

    #[test]
    fn missing_fields_do_not_fail() {
        let line = r#"{"type":"message"}"#;
        assert!(matches!(
            parse_line(line).unwrap().unwrap(),
            RiverEvent::Message(_)
        ));
    }

    #[test]
    fn unknown_event_kinds_are_kept_not_rejected() {
        let line = r#"{"type":"something_new","room":"R"}"#;
        let event = parse_line(line).unwrap().unwrap();
        assert_eq!(event.kind(), "something_new");
        assert_eq!(event.room(), None);
    }

    #[test]
    fn non_json_and_banners_are_handled() {
        assert!(parse_line("").unwrap().is_none());
        assert!(parse_line("   ").unwrap().is_none());
        assert!(parse_line(r#"{"no_type":1}"#).unwrap().is_none());
        assert!(parse_line("warning: something").is_err());
    }

    #[test]
    fn parses_room_events() {
        let added = r#"{"type":"member_added","room":"R","member":"abc","member_verifying_key":"VK",
            "nickname":"Sam","how":"invited","provisional":false,"invited_by":"def",
            "invited_by_verifying_key":"VK2"}"#;
        match parse_line(added).unwrap().unwrap() {
            RiverEvent::MemberAdded(f) => {
                assert_eq!(f.nickname.as_deref(), Some("Sam"));
                assert_eq!(f.how.as_deref(), Some("invited"));
            }
            other => panic!("wrong variant: {other:?}"),
        }

        let removed = r#"{"type":"member_removed","room":"R","member":"abc",
            "member_verifying_key":"VK","nickname":null,"provisional":false,"reason":"banned"}"#;
        match parse_line(removed).unwrap().unwrap() {
            RiverEvent::MemberRemoved(f) => {
                assert_eq!(f.reason.as_deref(), Some("banned"));
                assert!(f.nickname.is_none());
            }
            other => panic!("wrong variant: {other:?}"),
        }

        let nick = r#"{"type":"nickname_changed","room":"R","member":"abc","member_verifying_key":"VK",
            "previous_nickname":"Old","nickname":"New"}"#;
        match parse_line(nick).unwrap().unwrap() {
            RiverEvent::NicknameChanged(f) => {
                assert_eq!(f.previous_nickname.as_deref(), Some("Old"));
                assert_eq!(f.nickname.as_deref(), Some("New"));
            }
            other => panic!("wrong variant: {other:?}"),
        }

        let ban = r#"{"type":"ban_added","room":"R","ban_id":"b1","banned_member":"abc",
            "banned_member_verifying_key":"VK","banned_by":"def","banned_by_verifying_key":"VK2",
            "banned_at":"1700000000","provisional":false,"effective":true}"#;
        assert!(matches!(
            parse_line(ban).unwrap().unwrap(),
            RiverEvent::BanAdded(_)
        ));

        let cfg = r#"{"type":"config_changed","room":"R","configuration_version":2,
            "previous_configuration_version":1,"changed":["name"]}"#;
        match parse_line(cfg).unwrap().unwrap() {
            RiverEvent::ConfigChanged(f) => assert_eq!(f.changed, vec!["name".to_string()]),
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn parses_reaction_counts() {
        let line = r#"{"type":"reaction","message_id":"7","room":"R","author":"a",
            "author_verifying_key":"VK","nickname":"Sam","reactions":{"👍":2,"🎉":1},
            "reactors":{"👍":["a","b"]}}"#;
        match parse_line(line).unwrap().unwrap() {
            RiverEvent::Reaction(f) => {
                let rendered = render_reactions(f.reactions.as_ref().unwrap()).unwrap();
                assert_eq!(rendered, "🎉, 👍 x2");
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn render_reactions_handles_junk() {
        assert_eq!(render_reactions(&serde_json::json!({})), None);
        assert_eq!(render_reactions(&serde_json::json!("nope")), None);
        assert_eq!(render_reactions(&serde_json::json!(null)), None);
        assert_eq!(
            render_reactions(&serde_json::json!({"👍": ["a","b","c"]})).as_deref(),
            Some("👍 x3")
        );
    }

    #[test]
    fn timestamp_display_accepts_several_shapes() {
        assert_eq!(
            timestamp_display(&serde_json::json!("2026-01-01T00:00:00Z")).as_deref(),
            Some("2026-01-01T00:00:00Z")
        );
        assert_eq!(
            timestamp_display(&serde_json::json!({"timestamp": 0})).as_deref(),
            Some("1970-01-01T00:00:00Z")
        );
        assert_eq!(timestamp_display(&serde_json::json!(true)), None);
    }

    #[test]
    fn parses_a_reply() {
        let line = r#"{"type":"message","message_id":"9","content":"yes","reply_to":
            {"author":"Sam","author_id":"abc","message_id":"8","preview":"are you there?"}}"#;
        match parse_line(line).unwrap().unwrap() {
            RiverEvent::Message(f) => {
                let reply = f.reply_to.unwrap();
                assert_eq!(reply.message_id.as_deref(), Some("8"));
                assert_eq!(reply.preview.as_deref(), Some("are you there?"));
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }
}
