//! Minimal, zero-`unsafe`, panic-free RFC 8259 JSON encoder and strict bounded parser.
//!
//! Replaces `serde_json` in the Android release library to drop `zmij` (~120 KB),
//! `itoa` (~16 KB), and generic `Value`/`BTreeMap` machinery while preserving exact
//! wire semantics. `serde_json` remains in `[dev-dependencies]` for differential tests.

#![forbid(unsafe_code)]

use core::fmt::Write as _;

const MAX_JSON_DEPTH: usize = 32;

// -----------------------------------------------------------------------------
// Streaming RFC 8259 encoder
// -----------------------------------------------------------------------------

pub(super) struct JsonWriter(String);

impl JsonWriter {
    pub(super) fn with_capacity(cap: usize) -> Self {
        Self(String::with_capacity(cap))
    }

    pub(super) fn object_string(f: impl FnOnce(&mut JsonObject<'_>)) -> String {
        let mut w = Self::with_capacity(128);
        w.write_object(f);
        w.into_string()
    }

    pub(super) fn into_string(self) -> String {
        self.0
    }

    pub(super) fn write_object(&mut self, f: impl FnOnce(&mut JsonObject<'_>)) {
        self.0.push('{');
        let mut obj = JsonObject {
            w: self,
            first: true,
        };
        f(&mut obj);
        self.0.push('}');
    }

    pub(super) fn write_array(&mut self, f: impl FnOnce(&mut JsonArray<'_>)) {
        self.0.push('[');
        let mut arr = JsonArray {
            w: self,
            first: true,
        };
        f(&mut arr);
        self.0.push(']');
    }

    pub(super) fn write_null(&mut self) {
        self.0.push_str("null");
    }

    pub(super) fn write_bool(&mut self, v: bool) {
        self.0.push_str(if v { "true" } else { "false" });
    }

    pub(super) fn write_u8(&mut self, v: u8) {
        let _ = write!(self.0, "{v}");
    }

    pub(super) fn write_u32(&mut self, v: u32) {
        let _ = write!(self.0, "{v}");
    }

    pub(super) fn write_u64(&mut self, v: u64) {
        let _ = write!(self.0, "{v}");
    }

    pub(super) fn write_f32(&mut self, v: f32) {
        if !v.is_finite() {
            self.write_null();
            return;
        }
        let start = self.0.len();
        let _ = write!(self.0, "{v}");
        // Match serde_json float formatting so integer-valued floats stay floats (`0.0`, `1.0`).
        if !self.0[start..]
            .bytes()
            .any(|b| b == b'.' || b == b'e' || b == b'E')
        {
            self.0.push_str(".0");
        }
    }

    pub(super) fn write_str(&mut self, s: &str) {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        self.0.push('"');
        let bytes = s.as_bytes();
        let mut start = 0usize;
        for (i, &b) in bytes.iter().enumerate() {
            let esc = match b {
                b'"' => Some("\\\""),
                b'\\' => Some("\\\\"),
                0x08 => Some("\\b"),
                0x0c => Some("\\f"),
                b'\n' => Some("\\n"),
                b'\r' => Some("\\r"),
                b'\t' => Some("\\t"),
                0x00..=0x1f => {
                    if start < i {
                        self.0.push_str(&s[start..i]);
                    }
                    self.0.push_str("\\u00");
                    self.0.push(HEX[(b >> 4) as usize] as char);
                    self.0.push(HEX[(b & 0x0f) as usize] as char);
                    start = i + 1;
                    continue;
                }
                _ => None,
            };
            if let Some(rep) = esc {
                if start < i {
                    self.0.push_str(&s[start..i]);
                }
                self.0.push_str(rep);
                start = i + 1;
            }
        }
        if start < bytes.len() {
            self.0.push_str(&s[start..]);
        }
        self.0.push('"');
    }
}

pub(super) struct JsonObject<'a> {
    w: &'a mut JsonWriter,
    first: bool,
}

impl JsonObject<'_> {
    fn key(&mut self, k: &str) {
        if !self.first {
            self.w.0.push(',');
        }
        self.first = false;
        self.w.write_str(k);
        self.w.0.push(':');
    }

    pub(super) fn field_str(&mut self, k: &str, v: &str) {
        self.key(k);
        self.w.write_str(v);
    }

    pub(super) fn field_bool(&mut self, k: &str, v: bool) {
        self.key(k);
        self.w.write_bool(v);
    }

    pub(super) fn field_u8(&mut self, k: &str, v: u8) {
        self.key(k);
        self.w.write_u8(v);
    }

    pub(super) fn field_u32(&mut self, k: &str, v: u32) {
        self.key(k);
        self.w.write_u32(v);
    }

    pub(super) fn field_u64(&mut self, k: &str, v: u64) {
        self.key(k);
        self.w.write_u64(v);
    }

    pub(super) fn field_f32(&mut self, k: &str, v: f32) {
        self.key(k);
        self.w.write_f32(v);
    }

    pub(super) fn field_with(&mut self, k: &str, f: impl FnOnce(&mut JsonWriter)) {
        self.key(k);
        f(self.w);
    }

    pub(super) fn field_opt<T>(
        &mut self,
        k: &str,
        opt: Option<T>,
        f: impl FnOnce(&mut JsonWriter, T),
    ) {
        self.key(k);
        match opt {
            Some(v) => f(self.w, v),
            None => self.w.write_null(),
        }
    }

    pub(super) fn field_u32_array(&mut self, k: &str, items: &[u32]) {
        self.key(k);
        self.w.write_array(|a| {
            for &item in items {
                a.push_u32(item);
            }
        });
    }

    pub(super) fn field_str_array(&mut self, k: &str, items: &[String]) {
        self.key(k);
        self.w.write_array(|a| {
            for item in items {
                a.push_str(item);
            }
        });
    }
}

pub(super) struct JsonArray<'a> {
    w: &'a mut JsonWriter,
    first: bool,
}

impl JsonArray<'_> {
    fn comma(&mut self) {
        if !self.first {
            self.w.0.push(',');
        }
        self.first = false;
    }

    pub(super) fn push_object(&mut self, f: impl FnOnce(&mut JsonObject<'_>)) {
        self.comma();
        self.w.write_object(f);
    }

    pub(super) fn push_str(&mut self, v: &str) {
        self.comma();
        self.w.write_str(v);
    }

    pub(super) fn push_u32(&mut self, v: u32) {
        self.comma();
        self.w.write_u32(v);
    }
}

// -----------------------------------------------------------------------------
// Strict bounded RFC 8259 parser
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct JsonObj(Vec<(String, JsonVal)>);

impl JsonObj {
    pub(super) fn keys(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(|(k, _)| k.as_str())
    }

    pub(super) fn get(&self, key: &str) -> Option<&JsonVal> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    fn insert(&mut self, key: String, val: JsonVal) {
        if let Some((_, slot)) = self.0.iter_mut().find(|(k, _)| *k == key) {
            *slot = val;
        } else {
            self.0.push((key, val));
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum JsonVal {
    Null,
    Bool(bool),
    Uint(u64),
    OtherNum,
    Str(String),
    Array(Vec<JsonVal>),
    Object(JsonObj),
}

impl JsonVal {
    pub(super) fn as_u64(&self) -> Option<u64> {
        match *self {
            Self::Uint(n) => Some(n),
            _ => None,
        }
    }

    pub(super) fn as_bool(&self) -> Option<bool> {
        match *self {
            Self::Bool(b) => Some(b),
            _ => None,
        }
    }

    pub(super) fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub(super) fn as_array(&self) -> Option<&[JsonVal]> {
        match self {
            Self::Array(a) => Some(a.as_slice()),
            _ => None,
        }
    }

    pub(super) fn as_object(&self) -> Option<&JsonObj> {
        match self {
            Self::Object(o) => Some(o),
            _ => None,
        }
    }
}

pub(super) fn parse_value(input: &str) -> anyhow::Result<JsonVal> {
    let mut p = Parser {
        input,
        bytes: input.as_bytes(),
        pos: 0,
    };
    p.skip_ws();
    let val = p.parse_val(0)?;
    p.skip_ws();
    if p.pos != p.bytes.len() {
        anyhow::bail!("unexpected trailing data at byte {}", p.pos);
    }
    Ok(val)
}

struct Parser<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn next_byte(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.pos += 1;
        Some(b)
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.pos += 1;
        }
    }

    fn expect_lit(&mut self, lit: &[u8]) -> anyhow::Result<()> {
        let end = self
            .pos
            .checked_add(lit.len())
            .ok_or_else(|| anyhow::anyhow!("unexpected EOF"))?;
        if self.bytes.get(self.pos..end) != Some(lit) {
            anyhow::bail!("invalid token at byte {}", self.pos);
        }
        self.pos = end;
        Ok(())
    }

    fn parse_val(&mut self, depth: usize) -> anyhow::Result<JsonVal> {
        if depth > MAX_JSON_DEPTH {
            anyhow::bail!("JSON nesting exceeds maximum depth {MAX_JSON_DEPTH}");
        }
        match self.peek() {
            Some(b'n') => {
                self.expect_lit(b"null")?;
                Ok(JsonVal::Null)
            }
            Some(b't') => {
                self.expect_lit(b"true")?;
                Ok(JsonVal::Bool(true))
            }
            Some(b'f') => {
                self.expect_lit(b"false")?;
                Ok(JsonVal::Bool(false))
            }
            Some(b'"') => Ok(JsonVal::Str(self.parse_str()?)),
            Some(b'[') => self.parse_array(depth + 1),
            Some(b'{') => self.parse_object(depth + 1),
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            Some(_) => anyhow::bail!("unexpected character at byte {}", self.pos),
            None => anyhow::bail!("unexpected EOF"),
        }
    }

    fn parse_array(&mut self, depth: usize) -> anyhow::Result<JsonVal> {
        if depth > MAX_JSON_DEPTH {
            anyhow::bail!("JSON nesting exceeds maximum depth {MAX_JSON_DEPTH}");
        }
        self.pos += 1; // '['
        self.skip_ws();
        let mut items = Vec::new();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonVal::Array(items));
        }
        loop {
            let val = self.parse_val(depth)?;
            items.push(val);
            self.skip_ws();
            match self.next_byte() {
                Some(b',') => self.skip_ws(),
                Some(b']') => return Ok(JsonVal::Array(items)),
                _ => anyhow::bail!("expected ',' or ']' in array at byte {}", self.pos),
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> anyhow::Result<JsonVal> {
        if depth > MAX_JSON_DEPTH {
            anyhow::bail!("JSON nesting exceeds maximum depth {MAX_JSON_DEPTH}");
        }
        self.pos += 1; // '{'
        self.skip_ws();
        let mut obj = JsonObj(Vec::new());
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonVal::Object(obj));
        }
        loop {
            if self.peek() != Some(b'"') {
                anyhow::bail!("expected string key in object at byte {}", self.pos);
            }
            let key = self.parse_str()?;
            self.skip_ws();
            if self.next_byte() != Some(b':') {
                anyhow::bail!("expected ':' after object key at byte {}", self.pos);
            }
            self.skip_ws();
            let val = self.parse_val(depth)?;
            obj.insert(key, val);
            self.skip_ws();
            match self.next_byte() {
                Some(b',') => self.skip_ws(),
                Some(b'}') => return Ok(JsonVal::Object(obj)),
                _ => anyhow::bail!("expected ',' or '}}' in object at byte {}", self.pos),
            }
        }
    }

    fn parse_hex4(&mut self) -> anyhow::Result<u16> {
        let end = self
            .pos
            .checked_add(4)
            .ok_or_else(|| anyhow::anyhow!("truncated \\u escape"))?;
        let slice = self
            .bytes
            .get(self.pos..end)
            .ok_or_else(|| anyhow::anyhow!("truncated \\u escape"))?;
        let mut out = 0u16;
        for &b in slice {
            let d = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => anyhow::bail!("invalid hex digit in \\u escape at byte {}", self.pos),
            };
            out = (out << 4) | d;
        }
        self.pos = end;
        Ok(out)
    }

    fn parse_str(&mut self) -> anyhow::Result<String> {
        self.pos += 1; // opening '"'
        let mut out = String::new();
        let mut seg_start = self.pos;
        while let Some(&b) = self.bytes.get(self.pos) {
            if b == b'"' {
                if seg_start < self.pos {
                    let seg = self
                        .input
                        .get(seg_start..self.pos)
                        .ok_or_else(|| anyhow::anyhow!("invalid UTF-8 boundary"))?;
                    out.push_str(seg);
                }
                self.pos += 1;
                return Ok(out);
            }
            if b < 0x20 {
                anyhow::bail!("unescaped control character at byte {}", self.pos);
            }
            if b == b'\\' {
                if seg_start < self.pos {
                    let seg = self
                        .input
                        .get(seg_start..self.pos)
                        .ok_or_else(|| anyhow::anyhow!("invalid UTF-8 boundary"))?;
                    out.push_str(seg);
                }
                self.pos += 1;
                match self.next_byte() {
                    Some(b'"') => out.push('"'),
                    Some(b'\\') => out.push('\\'),
                    Some(b'/') => out.push('/'),
                    Some(b'b') => out.push('\x08'),
                    Some(b'f') => out.push('\x0c'),
                    Some(b'n') => out.push('\n'),
                    Some(b'r') => out.push('\r'),
                    Some(b't') => out.push('\t'),
                    Some(b'u') => {
                        let code = self.parse_hex4()?;
                        if (0xd800..=0xdbff).contains(&code) {
                            if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                anyhow::bail!("unpaired high surrogate at byte {}", self.pos);
                            }
                            self.pos += 2;
                            let low = self.parse_hex4()?;
                            if !(0xdc00..=0xdfff).contains(&low) {
                                anyhow::bail!("invalid low surrogate at byte {}", self.pos);
                            }
                            let cp = 0x1_0000
                                + (((code - 0xd800) as u32) << 10)
                                + ((low - 0xdc00) as u32);
                            let ch = char::from_u32(cp)
                                .ok_or_else(|| anyhow::anyhow!("invalid unicode scalar value"))?;
                            out.push(ch);
                        } else if (0xdc00..=0xdfff).contains(&code) {
                            anyhow::bail!("unpaired low surrogate at byte {}", self.pos);
                        } else {
                            let ch = char::from_u32(code as u32)
                                .ok_or_else(|| anyhow::anyhow!("invalid unicode scalar value"))?;
                            out.push(ch);
                        }
                    }
                    _ => anyhow::bail!("invalid escape sequence at byte {}", self.pos),
                }
                seg_start = self.pos;
            } else {
                self.pos += 1;
            }
        }
        anyhow::bail!("unterminated string")
    }

    fn parse_number(&mut self) -> anyhow::Result<JsonVal> {
        let start = self.pos;
        let mut is_uint = true;
        if self.peek() == Some(b'-') {
            is_uint = false;
            self.pos += 1;
        }
        match self.next_byte() {
            Some(b'0') => {
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    anyhow::bail!("leading zero in number at byte {start}");
                }
            }
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => anyhow::bail!("invalid number at byte {start}"),
        }
        if self.peek() == Some(b'.') {
            is_uint = false;
            self.pos += 1;
            if !matches!(self.next_byte(), Some(b'0'..=b'9')) {
                anyhow::bail!("invalid fraction in number at byte {start}");
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_uint = false;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.next_byte(), Some(b'0'..=b'9')) {
                anyhow::bail!("invalid exponent in number at byte {start}");
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if !is_uint {
            return Ok(JsonVal::OtherNum);
        }
        let s = self
            .input
            .get(start..self.pos)
            .ok_or_else(|| anyhow::anyhow!("invalid number slice"))?;
        Ok(match s.parse::<u64>() {
            Ok(n) => JsonVal::Uint(n),
            Err(_) => JsonVal::OtherNum,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn encodes_all_control_chars_and_unicode_matching_serde_json() {
        let mut s = String::new();
        for b in 0u8..=0x1f {
            s.push(b as char);
        }
        s.push_str(r#"quote" backslash\ slash/ emoji😀 café"#);
        let encoded = JsonWriter::object_string(|o| {
            o.field_str("s", &s);
            o.field_bool("t", true);
            o.field_bool("f", false);
            o.field_u32("u32", u32::MAX);
            o.field_u64("u64", u64::MAX);
            o.field_opt("none", None::<&str>, |w, v| w.write_str(v));
        });
        let parsed: Value = serde_json::from_str(&encoded).expect("valid JSON");
        assert_eq!(parsed["s"].as_str(), Some(s.as_str()));
        assert_eq!(parsed["t"], true);
        assert_eq!(parsed["f"], false);
        assert_eq!(parsed["u32"], u32::MAX);
        assert_eq!(parsed["u64"], u64::MAX);
        assert!(parsed["none"].is_null());
    }

    #[test]
    fn encodes_f32_edge_values_matching_serde_json() {
        let cases: &[(f32, &str)] = &[
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1.0, "1.0"),
            (0.5, "0.5"),
            (-12.25, "-12.25"),
            (f32::NAN, "null"),
            (f32::INFINITY, "null"),
            (f32::NEG_INFINITY, "null"),
        ];
        for &(val, expected_raw) in cases {
            let mut w = JsonWriter::with_capacity(16);
            w.write_f32(val);
            let out = w.into_string();
            assert_eq!(out, expected_raw, "for {val:?}");
            let parsed: Value = serde_json::from_str(&out).expect("valid JSON");
            if val.is_finite() {
                assert!(parsed.is_f64(), "expected float for {val:?}, got {out}");
            } else {
                assert!(parsed.is_null());
            }
        }
    }

    #[test]
    fn parser_decodes_escapes_surrogates_and_duplicate_keys() {
        let input = r#"{"a":1,"a":2,"s":"\uD83D\uDE00\b\f\n\r\t\/\"\\","arr":[true,false,null,0,18446744073709551615,18446744073709551616,-1,1.0,1e2]}"#;
        let v = parse_value(input).unwrap();
        let obj = v.as_object().unwrap();
        assert_eq!(obj.get("a").and_then(JsonVal::as_u64), Some(2));
        assert_eq!(
            obj.get("s").and_then(JsonVal::as_str),
            Some("😀\x08\x0c\n\r\t/\"\\")
        );
        let arr = obj.get("arr").and_then(JsonVal::as_array).unwrap();
        assert_eq!(arr[0].as_bool(), Some(true));
        assert_eq!(arr[1].as_bool(), Some(false));
        assert_eq!(arr[2], JsonVal::Null);
        assert_eq!(arr[3].as_u64(), Some(0));
        assert_eq!(arr[4].as_u64(), Some(u64::MAX));
        assert_eq!(arr[5].as_u64(), None);
        assert_eq!(arr[6].as_u64(), None);
        assert_eq!(arr[7].as_u64(), None);
        assert_eq!(arr[8].as_u64(), None);
    }

    #[test]
    fn parser_rejects_malformed_and_deeply_nested_inputs() {
        let bad = [
            "",
            "   ",
            "01",
            "-01",
            "1.",
            "1e",
            "1e+",
            "[1,]",
            r#"{"a":1,}"#,
            r#"{a:1}"#,
            r#"{"a" 1}"#,
            r#""\uD83D""#,
            r#""\uDE00""#,
            r#""\uD83D\u0041""#,
            r#""\x41""#,
            r#""\u123""#,
            "\"\n\"",
            "true false",
            "[1, 2",
            r#"{"a":1"#,
            "nul",
        ];
        for s in bad {
            assert!(parse_value(s).is_err(), "expected error for {s:?}");
        }
        let deep = format!(
            "{}{}",
            "[".repeat(MAX_JSON_DEPTH + 1),
            "]".repeat(MAX_JSON_DEPTH + 1)
        );
        assert!(parse_value(&deep).is_err());
        let ok_depth = format!(
            "{}{}",
            "[".repeat(MAX_JSON_DEPTH),
            "]".repeat(MAX_JSON_DEPTH)
        );
        assert!(parse_value(&ok_depth).is_ok());
    }
}
