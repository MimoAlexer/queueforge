use std::process::{Command, Output};
fn cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_queueforge"))
        .args(args)
        .output()
        .unwrap()
}
#[test]
fn starvation() {
    let o = cli(&["traces/starvation.csv", "--window", "12"]);
    assert!(o.status.success());
    let s = String::from_utf8(o.stdout).unwrap();
    assert!(s.contains("backup=0, batch=12, interactive=0"));
    assert!(s.contains("backup=3, batch=5, interactive=4"));
    assert!(s.contains("0.9600"));
}
#[test]
fn idle_gap_and_tail() {
    let o = cli(&["traces/bursty.csv", "--quantum", "2", "--json"]);
    assert!(o.status.success());
    let s = String::from_utf8(o.stdout).unwrap();
    assert_eq!(s.matches(r#""busy":36,"end":47"#).count(), 2);
    assert!(s.contains(r#""p50":7,"p95":15"#));
    assert!(s.contains(r#""p50":9,"p95":14"#));
}
#[test]
fn invalid_flags() {
    for arg in [["--window", "132"], ["--quantum", "0"], ["--xyz", "2"]] {
        let o = cli(&["traces/starvation.csv", arg[0], arg[1]]);
        assert_eq!(o.status.code(), Some(2));
        assert!(o.stdout.is_empty());
    }
}
#[test]
fn repeatable() {
    let args = ["traces/bursty.csv", "--json"];
    let o = cli(&args);
    assert!(o.status.success());
    assert_eq!(o.stdout, cli(&args).stdout)
}
