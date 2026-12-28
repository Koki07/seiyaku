use std::env::temp_dir;
use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Output};

use seiyaku::contract::Verdict;
use seiyaku::history::{
    ArtifactIdentity, Header, HistoryBuilder, Limits, RecordedResult, ReplayIdentity, Termination,
};
use seiyaku::report::Report;

struct InputFile(PathBuf);

impl InputFile {
    fn new(name: &str, bytes: &[u8]) -> Self {
        let dir = temp_dir().join(format!("seiyaku-cli-{}-{name}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join(name);
        let mut file = File::create_new(&path).unwrap();
        file.write_all(bytes).unwrap();
        Self(path)
    }

    fn write(&self, bytes: &[u8]) {
        File::create(&self.0).unwrap().write_all(bytes).unwrap();
    }

    fn invoke(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
            .current_dir(self.0.parent().unwrap())
            .args(args)
            .arg(self.0.file_name().unwrap())
            .output()
            .unwrap()
    }
}

impl Drop for InputFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
        let _ = fs::remove_dir(self.0.parent().unwrap());
    }
}

fn failing_history() -> Vec<u8> {
    let identity = ArtifactIdentity {
        name: "an independent application's artifact".into(),
        version: "1".into(),
        content_hash: "fixture".into(),
    };
    let history = HistoryBuilder::new(Header {
        generator: identity.clone(),
        replay: ReplayIdentity {
            prng_version: "example".into(),
            strategy_version: "example".into(),
            contract: identity.clone(),
            reference_model: identity.clone(),
            adapter: identity,
            target_source_version: "sample".into(),
        },
        seed: 0,
        run_config: Default::default(),
        initial_state: Vec::new(),
        inputs: Vec::new(),
        fault_plan: Vec::new(),
    })
    .finish(
        Termination::Normal,
        RecordedResult::Verdict(Verdict::Fail),
        None,
    )
    .unwrap();
    history.encode(Limits::default()).unwrap()
}

const VALIDATION_JSON: &[u8] =
    b"{\"v\":1,\"events\":0,\"termination\":\"normal\",\"format_validated\":true}\n";

#[test]
fn history_json_omits_the_stored_verdict_and_requires_valid_input() {
    let bytes = failing_history();
    let file = InputFile::new("validation.jsonl", &bytes);
    let args = &["validate-history", "--json"];
    let output = file.invoke(args);
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(output.stdout, VALIDATION_JSON);

    let raw = String::from_utf8(bytes).unwrap();
    let tampered = raw.replacen(r#""seed":0"#, r#""seed":1"#, 1);
    for invalid in [b"invalid".as_slice(), tampered.as_bytes()] {
        file.write(invalid);
        let output = file.invoke(args);
        assert_eq!(output.status.code(), Some(3));
        assert!(output.stdout.is_empty());
    }
}

#[test]
fn history_separator_accepts_hyphen_prefixed_paths() {
    for name in ["-weird.jsonl", "--json"] {
        let file = InputFile::new(name, &failing_history());
        let text = file.invoke(&["validate-history", "--"]);
        assert_eq!(text.status.code(), Some(0));
        assert_eq!(
            text.stdout,
            b"History v1 format validated (0 events, recorded termination Normal)\n"
        );
        let json = file.invoke(&["validate-history", "--json", "--"]);
        assert_eq!(json.status.code(), Some(0));
        assert_eq!(json.stdout, VALIDATION_JSON);
    }
}

#[test]
fn invalid_history_arguments_print_usage() {
    for args in [
        &["--xml"][..],
        &["-x"],
        &["-"],
        &["--"],
        &["--json"],
        &["--json", "--"],
        &["history.jsonl", "--json"],
        &["--json", "--xml"],
        &["--json", "--json"],
        &["--json", "history.jsonl", "extra"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
            .arg("validate-history")
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(3), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
        assert!(output.stderr.starts_with(b"usage:"), "{args:?}");
    }
}

#[test]
fn history_format_success_is_independent_of_the_stored_verdict() {
    let bytes = failing_history();
    let file = InputFile::new("history.jsonl", &bytes);
    let output = file.invoke(&["validate-history"]);
    assert_eq!(output.status.code(), Some(0));
    let message = String::from_utf8(output.stdout).unwrap();
    assert!(message.contains("format validated"));
    assert!(!message.contains("Pass"));

    let first_newline = bytes.iter().position(|&byte| byte == b'\n').unwrap();
    file.write(&bytes[..=first_newline]);
    let output = file.invoke(&["validate-history"]);
    assert_eq!(output.status.code(), Some(3));
    assert!(output.stdout.is_empty());

    let raw = String::from_utf8(bytes).unwrap();
    for changed in [
        raw.replacen(r#""seed":0"#, r#""seed":1"#, 1),
        raw.replacen(r#""v":1"#, r#""v":42"#, 1),
    ] {
        file.write(changed.as_bytes());
        let output = file.invoke(&["validate-history"]);
        assert_eq!(output.status.code(), Some(3));
        assert!(output.stdout.is_empty());
    }

    assert_eq!(file.invoke(&["replay"]).status.code(), Some(3));
}

#[test]
fn report_display_preserves_the_recorded_incomplete_status() {
    let report = Report::new(false, Vec::new(), vec!["More schedules remain".into()]).unwrap();
    let mut bytes = Vec::new();
    report.write(&mut bytes).unwrap();
    let file = InputFile::new("report.json", &bytes);
    let output = file.invoke(&["show-report"]);
    assert_eq!(output.status.code(), Some(2));
    let message = String::from_utf8(output.stdout).unwrap();
    assert!(message.contains("Recorded report (format validated)"));
    assert!(message.contains("Campaign incomplete"));
    assert!(message.contains("More schedules remain"));

    let unknown_version = String::from_utf8(bytes)
        .unwrap()
        .replacen(r#""v":1"#, r#""v":42"#, 1);
    file.write(unknown_version.as_bytes());
    let output = file.invoke(&["show-report"]);
    assert_eq!(output.status.code(), Some(3));
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("unsupported report version 42")
    );
}

#[test]
fn version_flag_prints_package_version_and_rejects_extra_args() {
    let expected = format!("seiyaku-cli {}\n", env!("CARGO_PKG_VERSION"));
    for flag in ["-V", "--version"] {
        let output = Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
            .arg(flag)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(0));
        assert_eq!(String::from_utf8(output.stdout).unwrap(), expected);
        assert!(output.stderr.is_empty());

        let extra = Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
            .arg(flag)
            .arg("extra")
            .output()
            .unwrap();
        assert_eq!(extra.status.code(), Some(3));
        assert!(extra.stdout.is_empty());
        assert!(
            String::from_utf8(extra.stderr)
                .unwrap()
                .contains("--version")
        );
    }
}

#[test]
fn show_report_json_outputs_summary_and_preserves_exit_code() {
    let report = Report::new(false, Vec::new(), vec!["More schedules remain".into()]).unwrap();
    let mut bytes = Vec::new();
    report.write(&mut bytes).unwrap();
    let file = InputFile::new("report-json.json", &bytes);

    let output = Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
        .args(["show-report", "--json"])
        .arg(&file.0)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stderr.is_empty());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.ends_with('\n'));
    assert_eq!(
        stdout.trim_end(),
        concat!(
            r#"{"v":1,"exit_code":2,"campaign":{"completed":false,"#,
            r#""counts":{"pass":0,"fail":0,"inconclusive":0,"error":0},"#,
            r#""unverified_scope":["More schedules remain"]},"scenarios":[]}"#,
        )
    );

    let missing_path = Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
        .args(["show-report", "--json"])
        .output()
        .unwrap();
    assert_eq!(missing_path.status.code(), Some(3));
    assert!(missing_path.stdout.is_empty());
    assert!(
        String::from_utf8(missing_path.stderr)
            .unwrap()
            .contains("usage:")
    );

    let unknown_flag = Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
        .args(["show-report", "--xml"])
        .output()
        .unwrap();
    assert_eq!(unknown_flag.status.code(), Some(3));
    assert!(unknown_flag.stdout.is_empty());
    assert!(
        String::from_utf8(unknown_flag.stderr)
            .unwrap()
            .contains("usage:")
    );

    let unknown_flag_with_path = Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
        .args(["show-report", "--xml"])
        .arg(&file.0)
        .output()
        .unwrap();
    assert_eq!(unknown_flag_with_path.status.code(), Some(3));
    assert!(unknown_flag_with_path.stdout.is_empty());
    assert!(
        String::from_utf8(unknown_flag_with_path.stderr)
            .unwrap()
            .contains("usage:")
    );

    let unknown_flag_after_json = Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
        .args(["show-report", "--json", "--xml"])
        .output()
        .unwrap();
    assert_eq!(unknown_flag_after_json.status.code(), Some(3));
    assert!(unknown_flag_after_json.stdout.is_empty());
    assert!(
        String::from_utf8(unknown_flag_after_json.stderr)
            .unwrap()
            .contains("usage:")
    );

    let hyphen_name = format!("-seiyaku-cli-{}-hyphen.json", std::process::id());
    let hyphen_file = InputFile::new(&hyphen_name, &bytes);

    let bare_hyphen = hyphen_file.invoke(&["show-report"]);
    assert_eq!(bare_hyphen.status.code(), Some(3));
    assert!(bare_hyphen.stdout.is_empty());
    assert!(
        String::from_utf8(bare_hyphen.stderr)
            .unwrap()
            .contains("usage:")
    );

    let escaped_hyphen_text = hyphen_file.invoke(&["show-report", "--"]);
    assert_eq!(escaped_hyphen_text.status.code(), Some(2));
    assert!(escaped_hyphen_text.stderr.is_empty());
    assert!(
        String::from_utf8(escaped_hyphen_text.stdout)
            .unwrap()
            .contains("Recorded report (format validated)")
    );

    let escaped_hyphen_json = hyphen_file.invoke(&["show-report", "--json", "--"]);
    assert_eq!(escaped_hyphen_json.status.code(), Some(2));
    assert!(escaped_hyphen_json.stderr.is_empty());
    assert_eq!(
        String::from_utf8(escaped_hyphen_json.stdout)
            .unwrap()
            .trim_end(),
        stdout.trim_end()
    );

    let trailing_flag = Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
        .arg("show-report")
        .arg(&file.0)
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(trailing_flag.status.code(), Some(3));
    assert!(trailing_flag.stdout.is_empty());
    assert!(
        String::from_utf8(trailing_flag.stderr)
            .unwrap()
            .contains("usage:")
    );

    let unknown_version = String::from_utf8(bytes)
        .unwrap()
        .replacen(r#""v":1"#, r#""v":42"#, 1);
    file.write(unknown_version.as_bytes());
    let invalid = Command::new(env!("CARGO_BIN_EXE_seiyaku-cli"))
        .args(["show-report", "--json"])
        .arg(&file.0)
        .output()
        .unwrap();
    assert_eq!(invalid.status.code(), Some(3));
    assert!(invalid.stdout.is_empty());
    assert!(
        String::from_utf8(invalid.stderr)
            .unwrap()
            .contains("unsupported report version 42")
    );
}
