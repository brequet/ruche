//! Bounded per-Run transcript artifacts persisted inside each Workspace.
//!
//! Every observed standard-output, standard-error or status entry is written
//! as one JSON line in `.ruche.transcript.jsonl`. Long text keeps its tail and
//! is marked truncated; when the artifact would exceed its total byte or entry
//! cap, the oldest entries are dropped and a marker entry makes the loss
//! visible. Reads are bounded by the artifact cap.

use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::app::Workspace;
use crate::domain::RunId;

use super::shell::RUNS_DIR;

/// Name of the transcript artifact inside a Run's Workspace.
pub(crate) const TRANSCRIPT_FILE: &str = ".ruche.transcript.jsonl";

/// Maximum bytes of text kept from one stream entry; longer text keeps its tail.
pub(crate) const MAX_ENTRY_BYTES: usize = 8 * 1024;

/// Maximum bytes read from the tail of a spool for outcomes and transcripts.
///
/// A few bytes more than [`MAX_ENTRY_BYTES`] so a UTF-8 boundary trim cannot
/// shrink a large read below the transcript cap and truncation stays visible.
pub(crate) const MAX_SPOOL_TAIL_BYTES: usize = MAX_ENTRY_BYTES + 4;

/// Maximum bytes of the serialized transcript artifact.
pub(crate) const MAX_TRANSCRIPT_BYTES: usize = 256 * 1024;

/// Maximum entries kept in the transcript artifact.
pub(crate) const MAX_ENTRIES: usize = 256;

/// Stream label of a standard-output entry.
pub(crate) const STREAM_STDOUT: &str = "stdout";

/// Stream label of a standard-error entry.
pub(crate) const STREAM_STDERR: &str = "stderr";

/// Stream label of an outcome entry.
pub(crate) const STREAM_STATUS: &str = "status";

/// Stream label of the marker entry written when older entries are dropped.
pub(crate) const STREAM_TRUNCATED: &str = "truncated";

/// Runner label of a shell entry.
pub(crate) const RUNNER_SHELL: &str = "shell";

/// Runner label of a Harness entry.
pub(crate) const RUNNER_OPENCODE: &str = "opencode";

/// Text of the marker entry written when older entries are dropped.
const TRUNCATED_MARKER_TEXT: &str =
    "the transcript was trimmed to its size cap; earlier entries were omitted";

/// One entry stored in a Run's transcript artifact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TranscriptEntry {
    /// Runner that observed the text (`shell` or `opencode`).
    pub runner: String,
    /// Stream label (`stdout`, `stderr`, `status` or `truncated`).
    pub stream: String,
    /// Bounded observed text.
    pub text: String,
    /// Whether this entry's text was cut to the per-entry cap.
    #[serde(default)]
    pub truncated: bool,
}

/// What reading a Run's transcript artifact found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TranscriptReading {
    /// Whether at least one entry is stored.
    pub exists: bool,
    /// Whether an entry or the artifact was cut at a cap.
    pub truncated: bool,
    /// Stored entries in observation order, bounded.
    pub entries: Vec<TranscriptEntry>,
}

/// Append standard output, standard error and the outcome of one step.
pub(crate) fn record_step(
    workspace: &Path,
    runner: &str,
    stdout: &str,
    stderr: &str,
    status: &str,
) -> io::Result<()> {
    if !stdout.is_empty() {
        append(workspace, runner, STREAM_STDOUT, stdout)?;
    }
    if !stderr.is_empty() {
        append(workspace, runner, STREAM_STDERR, stderr)?;
    }
    append(workspace, runner, STREAM_STATUS, status)
}

/// Append one bounded entry to the transcript inside `workspace`.
pub(crate) fn append(workspace: &Path, runner: &str, stream: &str, text: &str) -> io::Result<()> {
    let (text, truncated) = bound_text(text);
    append_entry(
        workspace,
        TranscriptEntry {
            runner: runner.to_owned(),
            stream: stream.to_owned(),
            text,
            truncated,
        },
    )
}

/// Read the bounded transcript inside `workspace`.
///
/// A missing or empty artifact is an empty reading, not an error.
pub(crate) fn read(workspace: &Path) -> io::Result<TranscriptReading> {
    let path = transcript_path(workspace);
    let metadata = match fs::metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(empty_reading());
        }
        Err(error) => return Err(error),
    };
    if !metadata.is_file() {
        return Ok(empty_reading());
    }

    let (entries, cut) = load_entries(&path)?;
    let truncated = cut
        || entries
            .iter()
            .any(|entry| entry.truncated || entry.stream == STREAM_TRUNCATED);
    Ok(TranscriptReading {
        exists: !entries.is_empty(),
        truncated,
        entries,
    })
}

/// Read the transcript of `run` inside the Daemon's `state_dir`.
pub(crate) fn read_for_run(state_dir: &Path, run: &RunId) -> io::Result<TranscriptReading> {
    let workspace = Workspace::under(&state_dir.join(RUNS_DIR), run);
    read(workspace.path())
}

fn empty_reading() -> TranscriptReading {
    TranscriptReading {
        exists: false,
        truncated: false,
        entries: Vec::new(),
    }
}

fn append_entry(workspace: &Path, entry: TranscriptEntry) -> io::Result<()> {
    fs::create_dir_all(workspace)?;
    let path = transcript_path(workspace);
    let (mut entries, cut) = load_entries(&path)?;
    if cut
        && !entries.is_empty()
        && entries
            .first()
            .is_none_or(|first| first.stream != STREAM_TRUNCATED)
    {
        entries.insert(0, marker_entry(&entry));
    }
    entries.push(entry);

    if entries.len() > MAX_ENTRIES || encoded_len(&entries)? > MAX_TRANSCRIPT_BYTES {
        let marker = entries
            .first()
            .filter(|first| first.stream == STREAM_TRUNCATED)
            .cloned()
            .unwrap_or_else(|| marker_entry(entries.last().unwrap_or(&entries[0])));
        if entries
            .first()
            .is_some_and(|first| first.stream != STREAM_TRUNCATED)
        {
            entries.insert(0, marker);
        }
        while entries.len() > MAX_ENTRIES || encoded_len(&entries)? > MAX_TRANSCRIPT_BYTES {
            if entries.len() <= 2 {
                break;
            }
            entries.remove(1);
        }
    }

    write_entries(&path, &entries)
}

fn marker_entry(reference: &TranscriptEntry) -> TranscriptEntry {
    TranscriptEntry {
        runner: reference.runner.clone(),
        stream: STREAM_TRUNCATED.to_owned(),
        text: TRUNCATED_MARKER_TEXT.to_owned(),
        truncated: true,
    }
}

fn load_entries(path: &Path) -> io::Result<(Vec<TranscriptEntry>, bool)> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), false)),
        Err(error) => return Err(error),
    };

    let mut bytes = Vec::new();
    file.take((MAX_TRANSCRIPT_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    let mut cut = bytes.len() > MAX_TRANSCRIPT_BYTES;
    if cut {
        bytes.truncate(MAX_TRANSCRIPT_BYTES);
    }

    let mut entries = Vec::new();
    for line in String::from_utf8_lossy(&bytes).lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str::<TranscriptEntry>(line) {
            Ok(entry) => entries.push(entry),
            Err(_) => cut = true,
        }
    }
    if entries.len() > MAX_ENTRIES {
        let excess = entries.len() - MAX_ENTRIES;
        entries.drain(..excess);
        cut = true;
    }
    Ok((entries, cut))
}

fn write_entries(path: &Path, entries: &[TranscriptEntry]) -> io::Result<()> {
    let mut contents = String::new();
    for entry in entries {
        contents.push_str(&encoded_line(entry)?);
    }
    let staging = path.with_file_name(format!("{TRANSCRIPT_FILE}.tmp"));
    if let Err(error) = fs::write(&staging, contents.as_bytes()) {
        let _ = fs::remove_file(&staging);
        return Err(error);
    }
    if let Err(error) = fs::rename(&staging, path) {
        let _ = fs::remove_file(&staging);
        return Err(error);
    }
    Ok(())
}

fn encoded_len(entries: &[TranscriptEntry]) -> io::Result<usize> {
    let mut total = 0usize;
    for entry in entries {
        total = total.saturating_add(encoded_line(entry)?.len());
    }
    Ok(total)
}

fn encoded_line(entry: &TranscriptEntry) -> io::Result<String> {
    let mut line = serde_json::to_string(entry).map_err(io::Error::other)?;
    line.push('\n');
    Ok(line)
}

fn bound_text(text: &str) -> (String, bool) {
    if text.len() <= MAX_ENTRY_BYTES {
        return (text.to_owned(), false);
    }
    let mut start = text.len() - MAX_ENTRY_BYTES;
    while !text.is_char_boundary(start) {
        start += 1;
    }
    (text[start..].to_owned(), true)
}

fn transcript_path(workspace: &Path) -> PathBuf {
    workspace.join(TRANSCRIPT_FILE)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    struct TempDir {
        path: PathBuf,
    }

    static NEXT: AtomicU32 = AtomicU32::new(0);

    impl TempDir {
        fn new() -> Self {
            let unique = format!(
                "ruche-transcript-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let path = std::env::temp_dir().join(unique);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    #[test]
    fn a_missing_transcript_reads_as_empty() {
        let temp = TempDir::new();

        let reading = read(&temp.path.join("runs").join("run-1")).unwrap();

        assert!(!reading.exists);
        assert!(!reading.truncated);
        assert!(reading.entries.is_empty());
    }

    #[test]
    fn every_step_is_retained_in_observation_order() {
        let temp = TempDir::new();
        let workspace = temp.path.join("runs").join("run-1");

        record_step(
            &workspace,
            RUNNER_SHELL,
            "before\n",
            "before error\n",
            "succeeded",
        )
        .unwrap();
        record_step(&workspace, RUNNER_SHELL, "body\n", "", "succeeded").unwrap();
        record_step(&workspace, RUNNER_SHELL, "after\n", "", "failed").unwrap();

        let reading = read(&workspace).unwrap();
        assert!(reading.exists);
        assert!(!reading.truncated);
        let observed: Vec<(&str, &str, &str)> = reading
            .entries
            .iter()
            .map(|entry| {
                (
                    entry.runner.as_str(),
                    entry.stream.as_str(),
                    entry.text.as_str(),
                )
            })
            .collect();
        assert_eq!(
            observed,
            vec![
                (RUNNER_SHELL, STREAM_STDOUT, "before\n"),
                (RUNNER_SHELL, STREAM_STDERR, "before error\n"),
                (RUNNER_SHELL, STREAM_STATUS, "succeeded"),
                (RUNNER_SHELL, STREAM_STDOUT, "body\n"),
                (RUNNER_SHELL, STREAM_STATUS, "succeeded"),
                (RUNNER_SHELL, STREAM_STDOUT, "after\n"),
                (RUNNER_SHELL, STREAM_STATUS, "failed"),
            ]
        );
    }

    #[test]
    fn an_oversized_entry_keeps_its_tail_and_marks_truncation() {
        let temp = TempDir::new();
        let workspace = temp.path.join("runs").join("run-1");
        let text = format!("{}TAIL", "x".repeat(MAX_ENTRY_BYTES + 100));

        append(&workspace, RUNNER_SHELL, STREAM_STDOUT, &text).unwrap();

        let reading = read(&workspace).unwrap();
        assert!(reading.exists);
        assert!(reading.truncated);
        assert_eq!(reading.entries.len(), 1);
        let entry = &reading.entries[0];
        assert!(entry.truncated);
        assert_eq!(entry.text.len(), MAX_ENTRY_BYTES);
        assert!(entry.text.ends_with("TAIL"));
        let file_bytes = fs::metadata(workspace.join(TRANSCRIPT_FILE)).unwrap().len();
        assert!(file_bytes <= MAX_TRANSCRIPT_BYTES as u64);
    }

    #[test]
    fn the_total_cap_drops_the_earliest_entries_and_records_a_marker() {
        let temp = TempDir::new();
        let workspace = temp.path.join("runs").join("run-1");
        let chunk = "y".repeat(6_000);

        for index in 0..80 {
            append(
                &workspace,
                RUNNER_OPENCODE,
                STREAM_STDOUT,
                &format!("entry-{index:03}-{chunk}"),
            )
            .unwrap();
        }

        let reading = read(&workspace).unwrap();
        assert!(reading.exists);
        assert!(reading.truncated);
        assert_eq!(reading.entries.first().unwrap().stream, STREAM_TRUNCATED);
        assert!(reading.entries.iter().any(|entry| {
            entry.stream == STREAM_STDOUT && entry.text.starts_with("entry-079-")
        }));
        assert!(
            !reading
                .entries
                .iter()
                .any(|entry| entry.text.starts_with("entry-000-"))
        );
        let file_bytes = fs::metadata(workspace.join(TRANSCRIPT_FILE)).unwrap().len();
        assert!(
            file_bytes <= MAX_TRANSCRIPT_BYTES as u64,
            "transcript grew to {file_bytes} bytes"
        );
    }

    #[test]
    fn the_entry_cap_keeps_a_bounded_number_of_entries() {
        let temp = TempDir::new();
        let workspace = temp.path.join("runs").join("run-1");

        for index in 0..(MAX_ENTRIES + 25) {
            append(
                &workspace,
                RUNNER_SHELL,
                STREAM_STATUS,
                &format!("step-{index}"),
            )
            .unwrap();
        }

        let reading = read(&workspace).unwrap();
        assert!(reading.truncated);
        assert!(reading.entries.len() <= MAX_ENTRIES);
        assert_eq!(reading.entries.first().unwrap().stream, STREAM_TRUNCATED);
        assert!(
            reading
                .entries
                .last()
                .unwrap()
                .text
                .contains(&format!("step-{}", MAX_ENTRIES + 24))
        );
    }
}
