//! IRC wire protocol: parsing inbound lines, formatting outbound ones.
//!
//! Deliberately self-contained and dependency-free so it can be unit-tested
//! without a socket. Implements the subset of RFC 1459 / RFC 2812 plus the
//! IRCv3 pieces this gateway needs: message tags, `CAP`, `AUTHENTICATE`.

/// A parsed IRC message: `[@tags] [:prefix] COMMAND [params...] [:trailing]`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Message {
    pub tags: Vec<(String, String)>,
    pub prefix: Option<String>,
    pub command: String,
    pub params: Vec<String>,
}

impl Message {
    pub fn new(command: impl Into<String>) -> Self {
        Self {
            command: command.into(),
            ..Default::default()
        }
    }

    pub fn with_params<I, S>(command: impl Into<String>, params: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            command: command.into(),
            params: params.into_iter().map(Into::into).collect(),
            ..Default::default()
        }
    }

    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    pub fn tag(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.tags.push((key.into(), value.into()));
        self
    }

    pub fn get_tag(&self, key: &str) -> Option<&str> {
        self.tags
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    /// Uppercased command, for matching against the constants in this module.
    pub fn cmd(&self) -> String {
        self.command.to_ascii_uppercase()
    }

    /// The `n`th parameter, if present.
    pub fn param(&self, n: usize) -> Option<&str> {
        self.params.get(n).map(|s| s.as_str())
    }

    /// All parameters joined by a single space. Used for free-text commands
    /// (`PRIVMSG`, `NOTICE`, `TOPIC`) where a client may or may not use the
    /// trailing-parameter form.
    pub fn trailing(&self) -> String {
        self.params.join(" ")
    }

    /// The parameters from `start` on, joined by a space. This is the "message
    /// body" of a command like `PRIVMSG <target> :<text>`, and it tolerates a
    /// body that was not sent in the trailing form.
    pub fn trailing_from(&self, start: usize) -> String {
        if start >= self.params.len() {
            return String::new();
        }
        self.params[start..].join(" ")
    }

    /// Render as a wire line. The caller is responsible for the length limit
    /// (see [`MAX_LINE_BYTES`] / [`split_for_irc`]); this returns a line with
    /// CRLF appended, and IRC-illegal characters scrubbed.
    pub fn to_wire(&self) -> String {
        let mut out = String::with_capacity(128);
        if !self.tags.is_empty() {
            out.push('@');
            for (i, (k, v)) in self.tags.iter().enumerate() {
                if i > 0 {
                    out.push(';');
                }
                out.push_str(k);
                if !v.is_empty() {
                    out.push('=');
                    out.push_str(&escape_tag_value(v));
                }
            }
            out.push(' ');
        }
        if let Some(prefix) = &self.prefix {
            out.push(':');
            out.push_str(&scrub(prefix));
            out.push(' ');
        }
        out.push_str(&scrub(&self.command));
        for (i, p) in self.params.iter().enumerate() {
            out.push(' ');
            let is_last = i + 1 == self.params.len();
            if is_last && needs_trailing(p) {
                out.push(':');
            }
            out.push_str(&scrub(p));
        }
        out.push_str("\r\n");
        out
    }
}

/// IRC messages may not contain CR, LF or NUL. A remote-controlled string
/// (a River nickname, room name or message body) must never be able to inject
/// a line, so every field is scrubbed on the way out.
pub fn scrub(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '\r' | '\n' | '\0' => ' ',
            c => c,
        })
        .collect()
}

/// A parameter needs the trailing `:` form when it is empty or contains a
/// space or starts with `:`.
fn needs_trailing(p: &str) -> bool {
    p.is_empty() || p.contains(' ') || p.starts_with(':')
}

/// Escape a message-tag value per IRCv3: `;` -> `\:`, ` ` -> `\s`, `\` -> `\\`,
/// CR -> `\r`, LF -> `\n`.
fn escape_tag_value(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            ';' => out.push_str("\\:"),
            ' ' => out.push_str("\\s"),
            '\\' => out.push_str("\\\\"),
            '\r' => out.push_str("\\r"),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

fn unescape_tag_value(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    let mut chars = v.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some(':') => out.push(';'),
            Some('s') => out.push(' '),
            Some('\\') => out.push('\\'),
            Some('r') => out.push('\r'),
            Some('n') => out.push('\n'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

/// Lowercase a nickname/channel per RFC 1459 casemapping: `[]\~` fold to `{}|^`.
pub fn irc_lower(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            'A'..='Z' => c.to_ascii_lowercase(),
            '[' => '{',
            ']' => '}',
            '\\' => '|',
            '~' => '^',
            c => c,
        })
        .collect()
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ParseError {
    #[error("empty line")]
    Empty,
    #[error("line is longer than the server's limit")]
    TooLong,
}

/// The protocol maximum for a message this server *sends*, including CRLF.
pub const MAX_LINE_BYTES: usize = 512;

/// How much we accept from a client. Real clients stay under 512; a little
/// headroom costs nothing and avoids dropping a slightly chatty client.
pub const MAX_INBOUND_BYTES: usize = 8192;

/// Parse one line (without CRLF; a trailing CRLF is tolerated).
pub fn parse(line: &str) -> Result<Message, ParseError> {
    let line = line.strip_suffix("\r\n").unwrap_or(line);
    let line = line.strip_suffix('\n').unwrap_or(line);
    if line.is_empty() {
        return Err(ParseError::Empty);
    }
    if line.len() > MAX_INBOUND_BYTES {
        return Err(ParseError::TooLong);
    }

    let mut rest = line;
    let mut tags = Vec::new();
    if let Some(after) = rest.strip_prefix('@') {
        let (tag_str, tail) = match after.find(' ') {
            Some(i) => (&after[..i], &after[i + 1..]),
            None => (after, ""),
        };
        for pair in tag_str.split(';').filter(|s| !s.is_empty()) {
            let (k, v) = match pair.split_once('=') {
                Some((k, v)) => (k, unescape_tag_value(v)),
                None => (pair, String::new()),
            };
            tags.push((k.to_string(), v));
        }
        rest = tail;
    }

    let mut prefix = None;
    if let Some(after) = rest.strip_prefix(':') {
        let (p, tail) = match after.find(' ') {
            Some(i) => (&after[..i], &after[i + 1..]),
            None => (after, ""),
        };
        prefix = Some(p.to_string());
        rest = tail;
    }

    let (command, mut rest) = match rest.find(' ') {
        Some(i) => (&rest[..i], &rest[i + 1..]),
        None => (rest, ""),
    };
    if command.is_empty() {
        return Err(ParseError::Empty);
    }

    let mut params = Vec::new();
    loop {
        if rest.is_empty() {
            break;
        }
        if let Some(trailing) = rest.strip_prefix(':') {
            params.push(trailing.to_string());
            break;
        }
        let (param, tail) = match rest.find(' ') {
            Some(i) => (&rest[..i], &rest[i + 1..]),
            None => (rest, ""),
        };
        params.push(param.to_string());
        rest = tail;
    }

    Ok(Message {
        tags,
        prefix,
        command: command.to_ascii_uppercase(),
        params,
    })
}

/// Split a long body into chunks that fit an IRC PRIVMSG, breaking on word
/// boundaries where possible and always on UTF-8 character boundaries.
///
/// `budget` is the number of bytes available for the body itself (the caller
/// subtracts the prefix, command, target and tag overhead). Chunks of more
/// than one get a `[i/n]` marker, which is included in the budget.
pub fn split_for_irc(body: &str, budget: usize) -> Vec<String> {
    let budget = budget.max(64);
    if body.len() <= budget {
        return vec![body.to_string()];
    }

    // First pass: split at the budget with a `[i/n]` marker reserved. The
    // marker width depends on n, so estimate with the worst case (n <= 99).
    let reserve = 8; // " [99/99]"
    let usable = budget.saturating_sub(reserve).max(32);

    let mut chunks: Vec<String> = Vec::new();
    let mut current = String::new();
    for word in split_keeping_whitespace(body) {
        if current.len() + word.len() <= usable {
            current.push_str(word);
            continue;
        }
        if !current.is_empty() {
            chunks.push(std::mem::take(&mut current));
        }
        if word.len() <= usable {
            current.push_str(word);
        } else {
            // A single token longer than a line: hard-split on char boundaries.
            let mut buf = String::new();
            for ch in word.chars() {
                if buf.len() + ch.len_utf8() > usable {
                    chunks.push(std::mem::take(&mut buf));
                }
                buf.push(ch);
            }
            current = buf;
        }
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    if chunks.len() <= 1 {
        return chunks;
    }

    let n = chunks.len();
    chunks
        .into_iter()
        .enumerate()
        .map(|(i, c)| format!("{} [{}/{}]", c.trim_end(), i + 1, n))
        .collect()
}

/// Split into word-ish pieces that keep their trailing whitespace, so
/// re-joining the pieces reproduces the original text exactly.
fn split_keeping_whitespace(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut prev_ws = false;
    for (i, c) in s.char_indices() {
        let ws = c.is_whitespace();
        if prev_ws && !ws {
            out.push(&s[start..i]);
            start = i;
        }
        prev_ws = ws;
    }
    if start < s.len() {
        out.push(&s[start..]);
    }
    out
}

/// Numeric replies this gateway emits. Numeric values are part of the wire
/// protocol; names make call sites readable.
pub mod numeric {
    pub const RPL_WELCOME: &str = "001";
    pub const RPL_YOURHOST: &str = "002";
    pub const RPL_CREATED: &str = "003";
    pub const RPL_MYINFO: &str = "004";
    pub const RPL_ISUPPORT: &str = "005";
    pub const RPL_UMODEIS: &str = "221";
    pub const RPL_AWAY: &str = "301";
    pub const RPL_UNAWAY: &str = "305";
    pub const RPL_NOWAWAY: &str = "306";
    pub const RPL_WHOISUSER: &str = "311";
    pub const RPL_WHOISSERVER: &str = "312";
    pub const RPL_ENDOFWHOIS: &str = "318";
    pub const RPL_LISTSTART: &str = "321";
    pub const RPL_LIST: &str = "322";
    pub const RPL_LISTEND: &str = "323";
    pub const RPL_CHANNELMODEIS: &str = "324";
    pub const RPL_NOTOPIC: &str = "331";
    pub const RPL_TOPIC: &str = "332";
    pub const RPL_TOPICWHOTIME: &str = "333";
    pub const RPL_INVITING: &str = "341";
    pub const RPL_WHOREPLY: &str = "352";
    pub const RPL_NAMREPLY: &str = "353";
    pub const RPL_ENDOFNAMES: &str = "366";
    pub const RPL_MOTD: &str = "372";
    pub const RPL_MOTDSTART: &str = "375";
    pub const RPL_ENDOFMOTD: &str = "376";
    pub const ERR_NOSUCHNICK: &str = "401";
    pub const ERR_NOSUCHCHANNEL: &str = "403";
    pub const ERR_CANNOTSENDTOCHAN: &str = "404";
    pub const ERR_TOOMANYCHANNELS: &str = "405";
    pub const ERR_NORECIPIENT: &str = "411";
    pub const ERR_NOTEXTTOSEND: &str = "412";
    pub const ERR_UNKNOWNCOMMAND: &str = "421";
    pub const ERR_NOMOTD: &str = "422";
    pub const ERR_NONICKNAMEGIVEN: &str = "431";
    pub const ERR_ERRONEUSNICKNAME: &str = "432";
    pub const ERR_NICKNAMEINUSE: &str = "433";
    pub const ERR_NOTONCHANNEL: &str = "442";
    pub const ERR_NOTREGISTERED: &str = "451";
    pub const ERR_ALREADYREGISTERED: &str = "462";
    pub const ERR_PASSWDMISMATCH: &str = "464";
    pub const ERR_NEEDMOREPARAMS: &str = "461";
    pub const ERR_CHANOPRIVSNEEDED: &str = "482";
    pub const ERR_UMODEUNKNOWNFLAG: &str = "501";
    pub const RPL_LOGGEDIN: &str = "900";
    pub const RPL_LOGGEDOUT: &str = "901";
    pub const RPL_SASLSUCCESS: &str = "903";
    pub const ERR_SASLFAIL: &str = "904";
    pub const ERR_SASLTOOLONG: &str = "905";
    pub const ERR_SASLABORTED: &str = "906";
    pub const ERR_SASLALREADY: &str = "907";
}

/// Capabilities this gateway implements.
pub const SUPPORTED_CAPS: &[&str] = &[
    "cap-notify",
    "echo-message",
    "message-tags",
    "server-time",
    "batch",
    "labeled-response",
    "standard-replies",
    "draft/message-redaction",
    "sasl",
];

/// The tags that make replies, reactions and edits work, in every name they
/// have been given.
///
/// The IRCv3 `reply` client tag is final, so its name is `+reply`; the versions
/// in the wild (The Lounge, gamja, Halloy, WeeChat) were written against the
/// work-in-progress name `+draft/reply`, and clients ignore tags they do not
/// know, so the gateway sends both. Reactions are still a work in progress and
/// the spec insists on the draft prefix, so `+draft/react` and `+draft/unreact`
/// are the only names to use there. Editing has no ratified name at all: the
/// convention clients implement is `+draft/edit=<msgid>` on the replacement
/// `PRIVMSG`, which is what this gateway sends and accepts.
pub const TAG_REPLY: &str = "+reply";
pub const TAG_DRAFT_REPLY: &str = "+draft/reply";
pub const TAG_DRAFT_REACT: &str = "+draft/react";
pub const TAG_DRAFT_UNREACT: &str = "+draft/unreact";
pub const TAG_DRAFT_EDIT: &str = "+draft/edit";

/// The tag names a client may use for the same meaning, ours first. A client
/// that speaks the final name rather than the draft one is just as correct.
pub const REPLY_TAGS: &[&str] = &[TAG_DRAFT_REPLY, TAG_REPLY];
pub const REACT_TAGS: &[&str] = &[TAG_DRAFT_REACT, "+react"];
pub const UNREACT_TAGS: &[&str] = &[TAG_DRAFT_UNREACT, "+unreact"];
pub const EDIT_TAGS: &[&str] = &[TAG_DRAFT_EDIT, "+edit", "draft/edit"];

/// The `sasl` capability's value (`sasl=PLAIN`).
pub const SASL_MECHS: &str = "PLAIN";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_simple_privmsg() {
        let m = parse("PRIVMSG #chan :hello world").unwrap();
        assert_eq!(m.command, "PRIVMSG");
        assert_eq!(m.params, vec!["#chan", "hello world"]);
        assert_eq!(m.prefix, None);
    }

    #[test]
    fn parses_prefix_tags_and_trailing() {
        let m =
            parse("@time=2026-12-29T00:00:00Z;draft/x=1 :nick!u@h PRIVMSG #c :hi there").unwrap();
        assert_eq!(m.prefix.as_deref(), Some("nick!u@h"));
        assert_eq!(m.command, "PRIVMSG");
        assert_eq!(m.params, vec!["#c", "hi there"]);
        assert_eq!(m.get_tag("time"), Some("2026-12-29T00:00:00Z"));
        assert_eq!(m.get_tag("draft/x"), Some("1"));
    }

    #[test]
    fn parses_tag_without_value_and_escapes() {
        let m = parse("@bot;msg=a\\sb :x PING :y").unwrap();
        assert_eq!(m.get_tag("bot"), Some(""));
        assert_eq!(m.get_tag("msg"), Some("a b"));
    }

    #[test]
    fn command_is_uppercased_and_matched_case_insensitively() {
        assert_eq!(parse("privmsg #c :x").unwrap().cmd(), "PRIVMSG");
    }

    #[test]
    fn parses_sasl_authenticate() {
        let m = parse("AUTHENTICATE AHRlc3Q=").unwrap();
        assert_eq!(m.command, "AUTHENTICATE");
        assert_eq!(m.param(0), Some("AHRlc3Q="));
    }

    #[test]
    fn rejects_empty_and_blank_lines() {
        assert_eq!(parse(""), Err(ParseError::Empty));
        assert_eq!(parse("\r\n"), Err(ParseError::Empty));
    }

    #[test]
    fn tolerates_trailing_crlf() {
        assert_eq!(parse("PING :x\r\n").unwrap().params, vec!["x"]);
    }

    #[test]
    fn formats_a_privmsg_with_trailing_parameter() {
        let m = Message::with_params("PRIVMSG", ["#chan", "hello world"]).prefix("nick!u@h");
        assert_eq!(m.to_wire(), ":nick!u@h PRIVMSG #chan :hello world\r\n");
    }

    #[test]
    fn formats_a_numeric_with_trailing() {
        let m =
            Message::with_params("001", ["nick", "Welcome to the River gateway"]).prefix("gateway");
        assert_eq!(
            m.to_wire(),
            ":gateway 001 nick :Welcome to the River gateway\r\n"
        );
    }

    #[test]
    fn trailing_colon_is_used_only_when_needed() {
        assert_eq!(
            Message::with_params("JOIN", ["#chan"]).to_wire(),
            "JOIN #chan\r\n"
        );
        assert_eq!(
            Message::with_params("JOIN", ["#chan", ""]).to_wire(),
            "JOIN #chan :\r\n"
        );
    }

    #[test]
    fn scrub_prevents_line_injection() {
        let evil = "hello\r\nQUIT :bye";
        let m = Message::with_params("PRIVMSG", ["#chan", evil]);
        let wire = m.to_wire();
        assert_eq!(wire.matches("\r\n").count(), 1);
        assert!(wire.ends_with("\r\n"));
    }

    #[test]
    fn tag_values_are_escaped() {
        let m = Message::with_params("TAGMSG", ["#chan"]).tag("k", "a b;c\\d");
        assert_eq!(m.to_wire(), "@k=a\\sb\\:c\\\\d TAGMSG #chan\r\n");
    }

    #[test]
    fn irc_lower_folds_the_rfc1459_specials() {
        assert_eq!(irc_lower("NiCk[1]\\~"), "nick{1}|^");
    }

    #[test]
    fn irc_lower_leaves_other_unicode_alone() {
        assert_eq!(irc_lower("Ünïcode"), "Ünïcode");
    }

    #[test]
    fn split_leaves_short_bodies_alone() {
        assert_eq!(split_for_irc("short", 400), vec!["short"]);
    }

    #[test]
    fn split_marks_chunks_and_loses_nothing_important() {
        let body = "word ".repeat(200);
        let chunks = split_for_irc(&body, 100);
        assert!(chunks.len() > 1);
        for (i, c) in chunks.iter().enumerate() {
            assert!(c.len() <= 100, "chunk over budget: {}", c.len());
            assert!(c.ends_with(&format!("[{}/{}]", i + 1, chunks.len())));
        }
    }

    #[test]
    fn split_respects_utf8_boundaries() {
        let body = "é".repeat(500);
        for c in split_for_irc(&body, 100) {
            assert!(c.len() <= 100);
            // Would panic on a broken char boundary when re-encoding.
            assert!(c.chars().count() > 0);
        }
    }

    #[test]
    fn split_hard_splits_a_single_enormous_token() {
        let body = "x".repeat(1000);
        let chunks = split_for_irc(&body, 100);
        assert!(chunks.len() >= 10);
        for c in &chunks {
            assert!(c.len() <= 100);
        }
    }

    #[test]
    fn empty_body_splits_to_one_empty_chunk() {
        assert_eq!(split_for_irc("", 200), vec![""]);
    }
}
