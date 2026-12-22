use fed::config::{Config, Parameter};
use fed::parameter::Resolver;
use serde_yaml::Value;

mod support;

#[test]
fn test_basic_parameter_resolution() {
    let mut resolver = Resolver::new();
    let mut config = Config::default();

    let param = Parameter {
        default: Some(Value::String("param-value".to_string())),
        ..Default::default()
    };

    config.parameters.insert("TEST_VAR".to_string(), param);

    resolver.resolve_parameters(&mut config).unwrap();

    let resolved = resolver.get_resolved_parameters();
    assert_eq!(resolved.get("TEST_VAR").unwrap(), "param-value");
}

#[test]
fn explicit_value_overrides_templated_default_and_reaches_service() {
    let mut config = support::parse_checked(
        r#"
parameters:
  HOST:
    default: localhost
  ENDPOINT:
    default: "http://{{HOST}}:3000"
  DESCRIPTION:
    default: "{{ENDPOINT}}/description"
services:
  app:
    process: "echo ready"
    environment:
      ENDPOINT: "{{ENDPOINT}}"
      DESCRIPTION: "{{DESCRIPTION}}"
"#,
    );
    config.parameters.get_mut("ENDPOINT").unwrap().value = Some("https://example.test".into());
    let mut resolver = Resolver::new();
    resolver.resolve_parameters(&mut config).unwrap();
    let resolved = resolver.resolve_config(&config).unwrap();

    assert_eq!(
        resolved.services["app"].environment["ENDPOINT"],
        "https://example.test"
    );
    assert_eq!(
        resolved.services["app"].environment["DESCRIPTION"],
        "https://example.test/description"
    );
}

#[test]
fn env_file_value_overrides_templated_default() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(".env"), "ENDPOINT=https://example.test\n").unwrap();
    let mut config = support::parse_checked(
        r#"
env_file: [.env]
parameters:
  HOST:
    default: localhost
  ENDPOINT:
    default: "http://{{HOST}}:3000"
services:
  app:
    process: "echo ready"
    environment:
      ENDPOINT: "{{ENDPOINT}}"
"#,
    );
    let mut resolver = Resolver::new();
    resolver.set_work_dir(dir.path());
    resolver.resolve_parameters(&mut config).unwrap();
    let resolved = resolver.resolve_config(&config).unwrap();

    assert_eq!(
        resolved.services["app"].environment["ENDPOINT"],
        "https://example.test"
    );
}

#[test]
fn env_file_literal_value_does_not_validate_unused_template_default() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(".env"), "TEXT='literal {{UNEXPANDED}}'\n").unwrap();
    let mut config = support::parse_checked(
        r#"
env_file: [.env]
parameters:
  TEXT:
    default: "{{MISSING}}"
services:
  app:
    process: "echo ready"
    environment:
      TEXT: "{{TEXT}}"
"#,
    );
    let mut resolver = Resolver::new();
    resolver.set_work_dir(dir.path());
    resolver.resolve_parameters(&mut config).unwrap();
    let resolved = resolver.resolve_config(&config).unwrap();

    assert_eq!(
        resolved.services["app"].environment["TEXT"],
        "literal {{UNEXPANDED}}"
    );
}

#[test]
fn generate_commands_run_in_the_project_directory() {
    let temp_dir = tempfile::tempdir().unwrap();
    std::fs::write(temp_dir.path().join("VERSION"), "1.2.3\n").unwrap();
    let mut config = support::parse_checked(
        r#"
parameters:
  VERSION: { generate: "cat ./VERSION" }
  STAMP: { type: secret, generate: "cat ./VERSION" }
services:
  web: { process: "echo {{VERSION}} {{STAMP}}" }
"#,
    );

    let mut resolver = fed::parameter::Resolver::new();
    resolver.set_work_dir(temp_dir.path());
    resolver.resolve_parameters(&mut config).unwrap();

    let resolved = resolver.resolve_config(&config).unwrap();
    assert_eq!(
        resolved.services["web"].process.as_deref(),
        Some("echo 1.2.3 1.2.3")
    );
}

#[test]
fn validate_reports_unknown_placeholders_and_circular_defaults() {
    let temp_dir = tempfile::tempdir().unwrap();
    let validate = |yaml: &str| {
        std::fs::write(temp_dir.path().join("fed.yaml"), yaml).unwrap();
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_fed"))
            .arg("validate")
            .current_dir(temp_dir.path())
            .output()
            .unwrap();
        (
            output.status.success(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    };

    for (yaml, expected) in [
        ("services:\n  web: { process: 'echo {{NOPE}}' }\n", "NOPE"),
        (
            "services:\n  web: { process: sleep 1, environment: { A: '{{NOPE}}' } }\n",
            "NOPE",
        ),
        (
            "services:\n  web: { process: sleep 1 }\nscripts:\n  check: { script: 'echo {{NOPE}}' }\n",
            "NOPE",
        ),
        (
            "parameters:\n  A: { default: '{{NOPE}}' }\nservices:\n  web: { process: sleep 1 }\n",
            "'NOPE'",
        ),
        (
            "parameters:\n  A: { default: '{{B}}' }\n  B: { default: '{{A}}' }\nservices:\n  web: { process: sleep 1 }\n",
            "A -> B -> A",
        ),
        (
            "parameters:\n  A: { type: secret, generate: 'echo {{B}}' }\n  B: { type: secret, generate: 'echo {{A}}' }\nservices:\n  web: { process: sleep 1 }\n",
            "Circular dependency",
        ),
    ] {
        let (valid, stderr) = validate(yaml);
        assert!(!valid, "accepted: {yaml}");
        assert!(stderr.contains(expected), "{yaml}: {stderr}");
    }

    // Names that are declared, built in or supplied by an env_file are fine,
    // and so is a Go template in a field fed leaves alone when it names nothing.
    std::fs::write(temp_dir.path().join(".env"), "A=from-env\n").unwrap();
    let (valid, stderr) = validate(
        r#"
env_file: [.env]
parameters:
  A: { default: "{{NOPE}}" }
  B: { default: "{{A}}-{{FED_PROJECT_ID}}" }
  C: { type: secret, source: manual }
services:
  web:
    image: alpine
    command: "--format {{.Name}}"
    environment: { B: "{{B}}", C: "{{C}}" }
"#,
    );
    assert!(valid, "{stderr}");
    assert!(!temp_dir.path().join(".fed").exists());
}

#[test]
fn validate_warns_about_an_unknown_parameter_type() {
    let temp_dir = tempfile::tempdir().unwrap();
    std::fs::write(
        temp_dir.path().join("fed.yaml"),
        "parameters:\n  PORT: { type: prot, default: 8080 }\n  NAME: { type: string, default: web }\nservices:\n  web: { process: sleep 1 }\n",
    )
    .unwrap();

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_fed"))
        .arg("validate")
        .current_dir(temp_dir.path())
        .output()
        .unwrap();

    assert!(output.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        text.contains("parameter 'PORT': unknown type 'prot'"),
        "{text}"
    );
    assert!(!text.contains("'NAME'"), "{text}");
}
