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
