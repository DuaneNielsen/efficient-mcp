//! Effective configuration uses the parsed application value and preserves its input schema's visibility.
use emcp::{AppBuilder, AppIdentity, ConfigSource, JsonSchema, resolve_config};
use serde::{Deserialize, Serialize};

fn builder() -> AppBuilder {
    AppBuilder::new(AppIdentity {
        name: "display-test",
        version: "1",
        env_prefix: "DISPLAY_TEST",
        config_file: "display-test.yaml",
        data_dir: "./data",
    })
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Settings {
    nested: Nested,
    entries: Vec<Nested>,
}

#[derive(Default, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
struct Nested {
    #[serde(deserialize_with = "uppercase")]
    name: String,
    #[serde(default = "default_count")]
    count: u32,
    #[schemars(extend("writeOnly" = true))]
    credential: String,
    // A serializer may expose a computed or private field that isn't a supported input.
    #[serde(skip_deserializing)]
    #[schemars(skip)]
    internal: String,
}

fn uppercase<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    Ok(String::deserialize(d)?.to_uppercase())
}

fn default_count() -> u32 {
    7
}

#[test]
fn displays_typed_defaults_and_masks_nested_secret_fields() {
    let app = builder().config_schema_with_effective_values::<Settings>().build().unwrap();
    let src = ConfigSource {
        base_yaml: Some("app: {entries: [{name: second, credential: private-array-value}]}".into()),
        env: [("DISPLAY_TEST__APP__NESTED".into(), "{name: first, credential: private-object-value}".into())].into(),
        ..Default::default()
    };
    let cfg = resolve_config(&app, &src).unwrap();
    assert_eq!(cfg.app_raw["nested"]["name"], "first");
    let shown = cfg.render();
    assert!(shown.contains("app.nested.name = \"FIRST\"  # env:DISPLAY_TEST__APP__NESTED"));
    assert!(shown.contains("app.nested.count = 7  # default"));
    assert!(shown.contains("app.nested.credential = \"********\""));
    assert!(shown.contains("SECOND"));
    assert!(!shown.contains("private-array-value"));
    assert!(!shown.contains("private-object-value"));
    assert!(!shown.contains("internal"));
}

#[test]
fn resolved_display_keeps_unknown_input_rejection() {
    let app = builder().config_schema_with_effective_values::<Settings>().build().unwrap();
    let src = ConfigSource {
        base_yaml: Some("app: {nested: {unknown: ignored}, entries: []}".into()),
        ..Default::default()
    };
    let errors = resolve_config(&app, &src).err().unwrap();
    assert!(errors.iter().any(|e| e.to_string().contains("app.nested.unknown")));
}

#[test]
fn serializer_failure_keeps_the_report_available_and_masked() {
    #[derive(Deserialize, JsonSchema)]
    struct CannotPrint {
        #[schemars(extend("writeOnly" = true))]
        credential: String,
    }
    impl Serialize for CannotPrint {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom(&self.credential))
        }
    }
    let app = builder().config_schema_with_effective_values::<CannotPrint>().build().unwrap();
    let src = ConfigSource {
        base_yaml: Some("app: {credential: private-fallback-value}".into()),
        ..Default::default()
    };
    let shown = resolve_config(&app, &src).unwrap().render();
    assert!(shown.contains("Could not serialize resolved application configuration"));
    assert!(shown.contains("app.credential = \"********\""));
    assert!(!shown.contains("private-fallback-value"));
}
