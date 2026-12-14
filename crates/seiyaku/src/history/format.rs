use std::io::{self, BufRead, Write};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    Aux, Event, Header, History, HistoryError, Limits, RecordedResult, Termination, VERSION,
};
use crate::contract::Verdict;

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum HeaderKind {
    Header,
}

#[derive(Serialize)]
struct WireHeader<'a> {
    kind: HeaderKind,
    v: u64,
    #[serde(flatten)]
    body: &'a Header,
}

#[derive(Deserialize)]
struct ReadHeader {
    kind: HeaderKind,
    v: u64,
    #[serde(flatten)]
    body: Header,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FooterKind {
    Footer,
}

#[derive(Serialize)]
struct FooterPrefix<'a> {
    kind: FooterKind,
    v: u64,
    termination: Termination,
    event_count: u64,
    result: &'a RecordedResult,
}

#[derive(Serialize)]
struct WireFooter<'a> {
    #[serde(flatten)]
    prefix: FooterPrefix<'a>,
    series_hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    aux: Option<&'a Aux>,
}

#[derive(Deserialize)]
struct ReadFooter {
    kind: FooterKind,
    v: u64,
    termination: Termination,
    event_count: u64,
    result: RecordedResult,
    series_hash: String,
    aux: Option<Aux>,
}

#[derive(Deserialize)]
struct EventPrefix {
    v: u64,
    kind: String,
}

// Feed SHA-256 a complete canonical line at a time, rather than updating
// it separately for every JSON token. Reuse the scratch space across records.
fn serialize_line(
    canonical: &mut Vec<u8>,
    record: &impl Serialize,
    line: u64,
) -> Result<(), HistoryError> {
    canonical.clear();
    serde_json::to_writer(&mut *canonical, record).map_err(|error| format_error(line, error))?;
    canonical.push(b'\n');
    Ok(())
}

pub(super) fn encode(history: &History, limits: Limits) -> Result<Vec<u8>, HistoryError> {
    let event_count = history.events.len();
    if event_count > limits.max_events {
        return Err(HistoryError::TooLarge);
    }

    let mut output = Vec::new();
    let header = WireHeader {
        kind: HeaderKind::Header,
        v: VERSION,
        body: &history.header,
    };
    write_line(&mut output, limits, &header)?;

    for event in &history.events {
        write_line(&mut output, limits, event)?;
    }

    let prefix = FooterPrefix {
        kind: FooterKind::Footer,
        v: VERSION,
        termination: history.termination,
        event_count: event_count as u64,
        result: &history.result,
    };
    // The prefix is hashed with its own newline, then replaced by the full footer.
    let footer_start = output.len();
    write_line(&mut output, limits, &prefix)?;
    let digest = Sha256::digest(&output);
    output.truncate(footer_start);
    let footer = WireFooter {
        prefix,
        series_hash: format!("{digest:x}"),
        aux: history.aux.as_ref(),
    };
    write_line(&mut output, limits, &footer)?;
    Ok(output)
}

pub(super) fn read(reader: impl BufRead, limits: Limits) -> Result<History, HistoryError> {
    let mut reader = BoundedLines::new(reader, limits);
    let mut hash = Sha256::new();
    let mut canonical = Vec::new();

    let Some((line, raw)) = reader.next()? else {
        return Err(format_error(1, "missing header"));
    };
    let header = parse::<ReadHeader>(raw, line).or_else(|error| {
        // Preserve version diagnostics even if a newer schema cannot be decoded.
        checked_prefix(raw, line)?;
        Err(error)
    })?;
    serialize_line(
        &mut canonical,
        &WireHeader {
            kind: header.kind,
            v: header.v,
            body: &header.body,
        },
        line,
    )?;
    if canonical == raw.as_bytes() {
        check_version(header.v, line)?;
    } else {
        checked_prefix(raw, line)?;
    }
    hash.update(&canonical);

    let mut events = Vec::new();
    let footer = loop {
        let Some((line, raw)) = reader.next()? else {
            return Err(HistoryError::MissingFooter);
        };
        if let Some(event) =
            read_event(raw, line, events.len() >= limits.max_events, &mut canonical)?
        {
            validate_event(events.last(), &event, line)?;
            hash.update(&canonical);
            events.push(event);
        } else {
            let footer: ReadFooter = parse(raw, line)?;
            validate_result(footer.termination, &footer.result, line)?;
            if footer.event_count != events.len() as u64 {
                return Err(format_error(line, "footer event count does not match"));
            }
            serialize_line(
                &mut canonical,
                &FooterPrefix {
                    kind: footer.kind,
                    v: footer.v,
                    termination: footer.termination,
                    event_count: footer.event_count,
                    result: &footer.result,
                },
                line,
            )?;
            hash.update(&canonical);
            if footer.series_hash != format!("{:x}", hash.finalize()) {
                return Err(format_error(line, "series hash does not match"));
            }
            break footer;
        }
    };

    if let Some((line, _)) = reader.next()? {
        return Err(format_error(line, "unexpected data after footer"));
    }

    Ok(History {
        header: header.body,
        events,
        termination: footer.termination,
        result: footer.result,
        aux: footer.aux,
    })
}

fn checked_prefix(raw: &str, line: u64) -> Result<EventPrefix, HistoryError> {
    let prefix: EventPrefix = parse(raw, line)?;
    check_version(prefix.v, line)?;
    Ok(prefix)
}

// On success, canonical contains the complete event line for hashing.
// None designates a footer, which is still allowed at the event limit.
fn read_event(
    raw: &str,
    line: u64,
    at_limit: bool,
    canonical: &mut Vec<u8>,
) -> Result<Option<Event>, HistoryError> {
    // Only exact re-encoding proves the prefix has one string kind and
    // one numeric v. The leading bytes alone are just a dispatch hint.
    if !at_limit && raw.starts_with(r#"{"v":"#) {
        if let Ok(event) = serde_json::from_str::<Event>(raw) {
            serialize_line(canonical, &event, line)?;
            if canonical == raw.as_bytes() {
                check_version(event.v, line)?;
            } else if checked_prefix(raw, line)?.kind == "footer" {
                return Ok(None);
            }
            return Ok(Some(event));
        }
    }
    if checked_prefix(raw, line)?.kind == "footer" {
        return Ok(None);
    }
    if at_limit {
        return Err(HistoryError::TooLarge);
    }
    let event: Event = parse(raw, line)?;
    serialize_line(canonical, &event, line)?;
    Ok(Some(event))
}

pub(super) fn validate_event(
    previous: Option<&Event>,
    event: &Event,
    line: u64,
) -> Result<(), HistoryError> {
    let expected = previous.map_or(Ok(1), |last| {
        last.seq
            .checked_add(1)
            .ok_or_else(|| format_error(line, "sequence number overflow"))
    })?;
    if event.seq != expected {
        return Err(format_error(
            line,
            format_args!("expected seq {expected}, got {}", event.seq),
        ));
    }
    if previous.is_some_and(|last| event.tick < last.tick) {
        return Err(format_error(line, "tick decreased"));
    }
    Ok(())
}

pub(super) fn validate_result(
    termination: Termination,
    result: &RecordedResult,
    line: u64,
) -> Result<(), HistoryError> {
    if termination != Termination::Normal && *result == RecordedResult::Verdict(Verdict::Pass) {
        return Err(format_error(
            line,
            "only normal termination can record Pass",
        ));
    }
    Ok(())
}

fn check_version(version: u64, line: u64) -> Result<(), HistoryError> {
    if version != VERSION {
        return Err(HistoryError::UnsupportedVersion { line, version });
    }
    Ok(())
}

fn parse<'a, T: Deserialize<'a>>(line: &'a str, line_number: u64) -> Result<T, HistoryError> {
    serde_json::from_str(line).map_err(|error| format_error(line_number, error))
}

fn format_error(line: u64, reason: impl ToString) -> HistoryError {
    HistoryError::Format {
        line,
        reason: reason.to_string(),
    }
}

struct BoundedLines<R> {
    reader: R,
    limits: Limits,
    consumed: usize,
    line: u64,
    buffer: Vec<u8>,
}

impl<R: BufRead> BoundedLines<R> {
    fn new(reader: R, limits: Limits) -> Self {
        Self {
            reader,
            limits,
            consumed: 0,
            line: 0,
            buffer: Vec::new(),
        }
    }

    fn next(&mut self) -> Result<Option<(u64, &str)>, HistoryError> {
        self.buffer.clear();
        loop {
            let available = self.reader.fill_buf().map_err(HistoryError::Io)?;
            if available.is_empty() {
                break;
            }
            let remaining = (self.limits.max_file_bytes - self.consumed)
                .min(self.limits.max_line_bytes - self.buffer.len());
            let scan = available.len().min(remaining);
            let delimiter = available[..scan].iter().position(|&byte| byte == b'\n');
            if delimiter.is_none() && available.len() > remaining {
                return Err(HistoryError::TooLarge);
            }
            let amount = delimiter.map_or(available.len(), |index| index + 1);
            self.buffer.extend_from_slice(&available[..amount]);
            self.consumed += amount;
            self.reader.consume(amount);
            if delimiter.is_some() {
                break;
            }
        }
        if self.buffer.is_empty() {
            return Ok(None);
        }
        self.line = self.line.checked_add(1).ok_or(HistoryError::TooLarge)?;
        let line =
            std::str::from_utf8(&self.buffer).map_err(|error| format_error(self.line, error))?;
        Ok(Some((self.line, line)))
    }
}

struct LimitedAppend<'a> {
    output: &'a mut Vec<u8>,
    remaining: usize,
}

impl Write for LimitedAppend<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.write_all(bytes)?;
        Ok(bytes.len())
    }

    #[inline]
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() > self.remaining {
            return Err(io::Error::other("history limit exceeded"));
        }
        self.output.extend_from_slice(bytes);
        self.remaining -= bytes.len();
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_line(
    output: &mut Vec<u8>,
    limits: Limits,
    value: &impl Serialize,
) -> Result<(), HistoryError> {
    let remaining = limits
        .max_line_bytes
        .min(limits.max_file_bytes.saturating_sub(output.len()));
    let mut writer = LimitedAppend { output, remaining };
    serde_json::to_writer(&mut writer, value).map_err(|error| {
        if error.is_io() {
            HistoryError::TooLarge
        } else {
            format_error(0, error)
        }
    })?;
    writer
        .write_all(b"\n")
        .map_err(|_| HistoryError::TooLarge)?;
    Ok(())
}
