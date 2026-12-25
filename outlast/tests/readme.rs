#[test]
fn the_readme_of_the_crate_is_the_readme_of_the_repository() {
    assert_eq!(
        include_str!("../README.md"),
        include_str!("../../README.md")
    );
}

#[test]
fn the_readme_shows_the_first_message_example_as_it_compiles() {
    let example = include_str!("../examples/first_message.rs");
    assert!(include_str!("../README.md").contains(example));
}

#[test]
fn the_first_message_example_has_no_more_lines_than_the_roadmap_allows() {
    let lines = include_str!("../examples/first_message.rs").lines().count();
    assert!(lines <= 53, "{lines} lines");
}

#[test]
fn the_readme_installs_the_release_that_its_example_is_written_for() {
    let (_, install) = include_str!("../README.md")
        .split_once("\n## Install\n")
        .unwrap();
    let install = install.split("\n## ").next().unwrap();
    let asked: Vec<&str> = install
        .lines()
        .filter(|line| line.starts_with("outlast = "))
        .map(|line| {
            line.split('"')
                .find(|part| part.starts_with(|c: char| c.is_ascii_digit()))
                .unwrap()
        })
        .collect();
    let stable = concat!(
        env!("CARGO_PKG_VERSION_MAJOR"),
        ".",
        env!("CARGO_PKG_VERSION_MINOR")
    );
    let release = if env!("CARGO_PKG_VERSION_PRE").is_empty() {
        stable
    } else {
        env!("CARGO_PKG_VERSION")
    };
    assert_eq!(asked, [release, release]);
}
