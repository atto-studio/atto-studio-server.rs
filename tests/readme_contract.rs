//! README contract tests for atto-studio-server.rs.
//!
//! The README is this repository's public contract: it defines what the
//! repository covers, how work qualifies, and how contributors engage.
//! These tests fail when the contract drifts — a missing, reordered or
//! unlisted section is a breaking change to the repository itself.

const README_H1: &str = "# atto-studio-server.rs";

const REQUIRED_SECTIONS: &[&str] = &[
    "Status",
    "Implementation status",
    "Build and test",
    "Verification record",
    "Known limitations and non-claims",
    "Scope and ownership",
    "Planned capabilities",
    "Security and correctness requirements",
    "Qualification criteria",
    "First implementation milestone",
    "Ecosystem",
    "Engineering principles",
    "Development roadmap",
    "Contributing",
];

fn read_readme() -> String {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/README.md");
    std::fs::read_to_string(path).expect("README.md must be readable")
}

fn h1_lines(readme: &str) -> Vec<&str> {
    readme
        .lines()
        .filter(|line| line.starts_with("# "))
        .map(str::trim_end)
        .collect()
}

fn h2_titles(readme: &str) -> Vec<String> {
    readme
        .lines()
        .filter(|line| line.starts_with("## "))
        .map(|line| line["## ".len()..].trim().to_owned())
        .collect()
}

#[test]
fn readme_has_exactly_one_h1_and_it_names_the_repository() {
    assert_eq!(h1_lines(&read_readme()), vec![README_H1]);
}

#[test]
fn required_sections_exist_in_order() {
    let titles = h2_titles(&read_readme());
    let mut cursor = titles.iter();
    for required in REQUIRED_SECTIONS {
        assert!(
            cursor.any(|title| title == required),
            "missing or out-of-order section: {required:?} (found: {titles:?})"
        );
    }
}

#[test]
fn there_are_no_unlisted_sections() {
    let titles = h2_titles(&read_readme());
    assert_eq!(
        titles, REQUIRED_SECTIONS,
        "the ## section list must match REQUIRED_SECTIONS exactly"
    );
}
