use std::{
    collections::BTreeMap,
    fmt::{Display, Write},
};
struct Family {
    help: &'static str,
    kind: &'static str,
    samples: Vec<String>,
}
#[derive(Default)]
pub(super) struct Exposition(BTreeMap<&'static str, Family>);
impl Exposition {
    pub fn gauge(
        &mut self,
        name: &'static str,
        help: &'static str,
        labels: &str,
        value: impl Display,
    ) {
        self.sample(name, help, "gauge", labels, value)
    }
    pub fn counter(&mut self, name: &'static str, help: &'static str, labels: &str, value: u64) {
        self.sample(name, help, "counter", labels, value)
    }
    fn sample(
        &mut self,
        name: &'static str,
        help: &'static str,
        kind: &'static str,
        labels: &str,
        value: impl Display,
    ) {
        let labels = if labels.is_empty() {
            String::new()
        } else {
            format!("{{{labels}}}")
        };
        self.0
            .entry(name)
            .or_insert_with(|| Family {
                help,
                kind,
                samples: Vec::new(),
            })
            .samples
            .push(format!("{name}{labels} {value}\n"));
    }
    pub fn finish(self) -> String {
        let mut body = String::new();
        for (name, family) in self.0 {
            let _ = writeln!(
                body,
                "# HELP {name} {}\n# TYPE {name} {}",
                family.help, family.kind
            );
            for sample in family.samples {
                body.push_str(&sample)
            }
        }
        body
    }
}
