use std::path::{Path, PathBuf};

#[test]
fn dockerignore_excludes_local_build_state() {
    let dockerignore =
        std::fs::read_to_string(repo_root().join(".dockerignore")).expect("read .dockerignore");

    for ignored_path in ["target/", ".git/", ".worktrees/"] {
        assert!(
            dockerignore.lines().any(|line| line == ignored_path),
            ".dockerignore should exclude {ignored_path}"
        );
    }
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("xtask lives under tools/xtask")
        .to_path_buf()
}
