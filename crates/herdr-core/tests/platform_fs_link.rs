use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use herdr_core::platform::fs_link::{
    EntryKind, FsLinkError, LinkKind, create_dir_link, create_file_link, default_dir_link_kind,
    ensure_contained_within, ensure_parent_within, inspect_link, is_link_no_follow, is_outside_boundary,
    remove_link_only, resolve_physical_ancestor,
};

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let base = std::env::var_os("HC_TEST_TMPDIR")
            .map(PathBuf::from)
            .filter(|p| p.is_dir())
            .unwrap_or_else(std::env::temp_dir);
        let path = base.join(format!("herdr-fs-link-{label}-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create scratch dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn dir_link_create_inspect_resolve_and_remove_preserves_target() {
    let scratch = ScratchDir::new("dir-link");
    let target = scratch.path().join("shared/datasets");
    let nested = target.join("nested");
    std::fs::create_dir_all(&nested).expect("create target tree");
    let marker = target.join("sample.txt");
    let nested_marker = nested.join("weights.bin");
    std::fs::write(&marker, b"dataset-payload").expect("write marker");
    std::fs::write(&nested_marker, b"weights-payload").expect("write nested marker");

    let worktree = scratch.path().join("worktree");
    std::fs::create_dir_all(&worktree).expect("create worktree");
    let link = worktree.join("datasets");

    let created_kind = create_dir_link(&target, &link).expect("create directory link");
    assert_eq!(created_kind, default_dir_link_kind());

    assert!(is_link_no_follow(&link).expect("probe link"));
    let info = inspect_link(&link).expect("inspect link");
    assert_eq!(info.kind, EntryKind::Link(created_kind));
    assert!(info.exists());
    assert!(info.is_link());
    assert_eq!(info.link_kind(), Some(created_kind));
    assert!(!info.is_dangling_link());
    assert!(!info.is_regular_file());
    assert!(!info.is_real_dir());
    assert!(info.target.is_some());
    assert_eq!(info.resolved_target, Some(target.canonicalize().expect("canonical target")));

    // Trailing slash must still inspect the link itself without traversing into the target.
    let trailing = PathBuf::from(format!("{}{}", link.display(), std::path::MAIN_SEPARATOR));
    assert!(is_link_no_follow(&trailing).expect("probe link with trailing separator"));
    let trailing_info = inspect_link(&trailing).expect("inspect link with trailing separator");
    assert_eq!(trailing_info.kind, EntryKind::Link(created_kind));
    assert_eq!(trailing_info.resolved_target, info.resolved_target);

    // Content is readable through the link.
    assert_eq!(std::fs::read(link.join("sample.txt")).expect("read through link"), b"dataset-payload");
    assert_eq!(std::fs::read(link.join("nested/weights.bin")).expect("read nested through link"), b"weights-payload");

    // Removing the link removes only the link entry and leaves target contents untouched.
    let removed_kind = remove_link_only(&trailing).expect("remove link only");
    assert_eq!(removed_kind, created_kind);
    assert!(!is_link_no_follow(&link).expect("probe removed link"));
    assert_eq!(inspect_link(&link).expect("inspect removed link").kind, EntryKind::Missing);
    assert_eq!(std::fs::read(&marker).expect("target file preserved"), b"dataset-payload");
    assert_eq!(std::fs::read(&nested_marker).expect("nested target file preserved"), b"weights-payload");
}

#[test]
fn file_link_create_or_typed_capability_refusal_preserves_target() {
    let scratch = ScratchDir::new("file-link");
    let target = scratch.path().join("source.env");
    std::fs::write(&target, b"KEY=VALUE\n").expect("write target file");
    let link = scratch.path().join("linked.env");

    match create_file_link(&target, &link) {
        Ok(kind) => {
            assert_eq!(kind, LinkKind::Symlink);
            assert!(is_link_no_follow(&link).expect("probe file link"));
            let info = inspect_link(&link).expect("inspect file link");
            assert_eq!(info.kind, EntryKind::Link(LinkKind::Symlink));
            assert_eq!(info.resolved_target, Some(target.canonicalize().expect("canonical target file")));
            assert_eq!(std::fs::read(&link).expect("read through file link"), b"KEY=VALUE\n");

            assert_eq!(remove_link_only(&link).expect("remove file link"), LinkKind::Symlink);
            assert_eq!(inspect_link(&link).expect("inspect removed file link").kind, EntryKind::Missing);
            assert_eq!(std::fs::read(&target).expect("target file preserved"), b"KEY=VALUE\n");
        }
        Err(err @ FsLinkError::CapabilityUnsupported { .. }) => {
            assert_eq!(err.code(), "link_capability_unsupported");
            // Must never silently fall back to copying the file.
            assert_eq!(inspect_link(&link).expect("no silent copy created").kind, EntryKind::Missing);
        }
        Err(other) => panic!("unexpected create_file_link error: {other}"),
    }
}

#[test]
fn inspect_link_distinguishes_missing_file_directory_and_dangling_link() {
    let scratch = ScratchDir::new("inspect-kinds");
    let missing = scratch.path().join("does-not-exist");
    let file = scratch.path().join("regular.txt");
    let dir = scratch.path().join("real-dir");
    let ephemeral_target = scratch.path().join("ephemeral-target");
    let dangling = scratch.path().join("dangling-link");

    std::fs::write(&file, b"hello").expect("write regular file");
    std::fs::create_dir_all(&dir).expect("create real dir");
    std::fs::create_dir_all(&ephemeral_target).expect("create ephemeral target");
    let kind = create_dir_link(&ephemeral_target, &dangling).expect("create link before removing target");
    std::fs::remove_dir(&ephemeral_target).expect("remove target to create dangling link");

    let missing_info = inspect_link(&missing).expect("inspect missing");
    assert_eq!(missing_info.kind, EntryKind::Missing);
    assert!(!missing_info.exists());
    assert!(!missing_info.is_link());
    assert!(!is_link_no_follow(&missing).expect("probe missing"));

    let file_info = inspect_link(&file).expect("inspect regular file");
    assert_eq!(file_info.kind, EntryKind::File);
    assert!(file_info.exists());
    assert!(file_info.is_regular_file());
    assert!(!file_info.is_link());
    assert!(file_info.target.is_none());
    assert!(file_info.resolved_target.is_none());
    assert!(!is_link_no_follow(&file).expect("probe regular file"));

    let dir_info = inspect_link(&dir).expect("inspect real dir");
    assert_eq!(dir_info.kind, EntryKind::Directory);
    assert!(dir_info.exists());
    assert!(dir_info.is_real_dir());
    assert!(!dir_info.is_link());
    assert!(dir_info.target.is_none());
    assert!(dir_info.resolved_target.is_none());
    assert!(!is_link_no_follow(&dir).expect("probe real dir"));

    let dangling_info = inspect_link(&dangling).expect("inspect dangling link");
    assert_eq!(dangling_info.kind, EntryKind::Link(kind));
    assert!(dangling_info.exists());
    assert!(dangling_info.is_link());
    assert!(dangling_info.is_dangling_link());
    assert!(dangling_info.target.is_some());
    assert!(dangling_info.resolved_target.is_none());
    assert!(is_link_no_follow(&dangling).expect("probe dangling link"));

    assert_eq!(remove_link_only(&dangling).expect("remove dangling link"), kind);
    assert_eq!(inspect_link(&dangling).expect("inspect removed dangling link").kind, EntryKind::Missing);
}

#[test]
fn remove_link_only_refuses_non_links_and_preserves_disk_entries() {
    let scratch = ScratchDir::new("remove-refuses");
    let file = scratch.path().join("keep.txt");
    let dir = scratch.path().join("keep-dir");
    let nested = dir.join("inside.txt");
    let missing = scratch.path().join("missing");

    std::fs::write(&file, b"keep-file").expect("write keep file");
    std::fs::create_dir_all(&dir).expect("create keep dir");
    std::fs::write(&nested, b"keep-nested").expect("write nested file");

    let file_err = remove_link_only(&file).expect_err("must refuse regular file");
    assert!(matches!(file_err, FsLinkError::NotALink { found: EntryKind::File, .. }));
    assert_eq!(file_err.code(), "not_a_link");
    assert_eq!(std::fs::read(&file).expect("regular file intact"), b"keep-file");

    let dir_err = remove_link_only(&dir).expect_err("must refuse real directory");
    assert!(matches!(dir_err, FsLinkError::NotALink { found: EntryKind::Directory, .. }));
    assert_eq!(dir_err.code(), "not_a_link");
    assert_eq!(std::fs::read(&nested).expect("directory content intact"), b"keep-nested");

    let missing_err = remove_link_only(&missing).expect_err("must refuse missing path");
    assert!(matches!(missing_err, FsLinkError::NotALink { found: EntryKind::Missing, .. }));
}

#[test]
fn create_link_validates_target_and_never_overwrites_existing_entry() {
    let scratch = ScratchDir::new("validate-targets");
    let file = scratch.path().join("file.txt");
    let dir = scratch.path().join("dir");
    let missing = scratch.path().join("missing");
    let existing = scratch.path().join("existing.txt");

    std::fs::write(&file, b"file").expect("write file");
    std::fs::create_dir_all(&dir).expect("create dir");
    std::fs::write(&existing, b"do-not-overwrite").expect("write existing");

    let dir_on_file = create_dir_link(&file, &scratch.path().join("bad-dir-link")).expect_err("reject file target");
    assert!(matches!(dir_on_file, FsLinkError::InvalidTarget { .. }));
    assert_eq!(dir_on_file.code(), "invalid_link_target");

    let dir_on_missing =
        create_dir_link(&missing, &scratch.path().join("missing-dir-link")).expect_err("reject missing dir target");
    assert!(matches!(dir_on_missing, FsLinkError::InvalidTarget { .. }));

    let file_on_dir = create_file_link(&dir, &scratch.path().join("bad-file-link")).expect_err("reject dir target");
    assert!(matches!(file_on_dir, FsLinkError::InvalidTarget { .. }));

    let file_on_missing =
        create_file_link(&missing, &scratch.path().join("missing-file-link")).expect_err("reject missing file target");
    assert!(matches!(file_on_missing, FsLinkError::InvalidTarget { .. }));

    let overwrite_err = create_dir_link(&dir, &existing).expect_err("must not overwrite existing path");
    assert!(matches!(
        overwrite_err,
        FsLinkError::Io { ref source, .. } if source.kind() == std::io::ErrorKind::AlreadyExists
    ));
    assert_eq!(std::fs::read(&existing).expect("existing file intact"), b"do-not-overwrite");
}

#[test]
fn physical_ancestor_resolution_and_containment_block_symlink_escape() {
    let scratch = ScratchDir::new("containment");
    let worktree = scratch.path().join("worktree");
    let sibling = scratch.path().join("worktree-sibling");
    let outside = scratch.path().join("outside");
    let real_inside = worktree.join("real-inside");
    std::fs::create_dir_all(&real_inside).expect("create worktree/real-inside");
    std::fs::create_dir_all(&sibling).expect("create sibling");
    std::fs::create_dir_all(&outside).expect("create outside");

    let canonical_wt = worktree.canonicalize().expect("canonical worktree");

    // Non-existent nested path resolves against canonical physical ancestor.
    let nested = worktree.join("new-a/new-b/leaf");
    assert_eq!(
        resolve_physical_ancestor(&nested).expect("resolve non-existent nested path"),
        canonical_wt.join("new-a/new-b/leaf")
    );
    assert_eq!(
        ensure_parent_within(&worktree, Path::new("new-a/new-b/leaf")).expect("parent within boundary"),
        canonical_wt.join("new-a/new-b/leaf")
    );
    assert_eq!(
        ensure_contained_within(&worktree, Path::new("new-a/new-b/leaf")).expect("path contained within boundary"),
        canonical_wt.join("new-a/new-b/leaf")
    );
    assert_eq!(ensure_contained_within(&worktree, &worktree).expect("boundary contains itself"), canonical_wt);

    // Direct escape via intermediate link pointing outside worktree.
    let escape_link = worktree.join("escape");
    create_dir_link(&outside, &escape_link).expect("create escape link");
    let parent_escape = ensure_parent_within(&worktree, Path::new("escape/child")).expect_err("block ancestor escape");
    assert!(matches!(parent_escape, FsLinkError::PathEscape { .. }));
    assert_eq!(parent_escape.code(), "path_escape_refused");

    assert!(matches!(
        ensure_parent_within(&worktree, Path::new("escape/deep/child")),
        Err(FsLinkError::PathEscape { .. })
    ));
    assert!(matches!(ensure_contained_within(&worktree, &escape_link), Err(FsLinkError::PathEscape { .. })));

    // A managed link at the leaf itself still has a valid parent inside the worktree.
    assert_eq!(
        ensure_parent_within(&worktree, &escape_link).expect("leaf link parent is inside worktree"),
        canonical_wt.join("escape")
    );

    // Bounce-out-and-back chain (worktree/out -> outside, outside/back -> worktree/real-inside).
    let bounce_back = outside.join("back");
    create_dir_link(&real_inside, &bounce_back).expect("create bounce-back link");
    assert!(matches!(
        ensure_parent_within(&worktree, Path::new("escape/back/leaf")),
        Err(FsLinkError::PathEscape { .. })
    ));
    assert!(matches!(
        ensure_contained_within(&worktree, Path::new("escape/back/leaf")),
        Err(FsLinkError::PathEscape { .. })
    ));

    // Dangling link ancestor cannot be skipped or trusted.
    let gone = scratch.path().join("gone-dir");
    std::fs::create_dir_all(&gone).expect("create gone dir");
    let dangling = worktree.join("dangling");
    create_dir_link(&gone, &dangling).expect("create dangling link");
    std::fs::remove_dir(&gone).expect("remove gone dir");
    assert!(matches!(resolve_physical_ancestor(&dangling.join("leaf")), Err(FsLinkError::PathEscape { .. })));
    assert!(matches!(ensure_parent_within(&worktree, Path::new("dangling/leaf")), Err(FsLinkError::PathEscape { .. })));

    // Regular file ancestor cannot host child entries.
    let plain_file = worktree.join("plain-file");
    std::fs::write(&plain_file, b"file").expect("write plain file");
    assert!(matches!(
        ensure_parent_within(&worktree, Path::new("plain-file/child")),
        Err(FsLinkError::PathEscape { .. })
    ));
    assert!(matches!(
        ensure_parent_within(&worktree, Path::new("plain-file/sub/child")),
        Err(FsLinkError::PathEscape { .. })
    ));

    // Parent-directory traversal (`..`), boundary root as leaf, and sibling prefix confusion.
    assert!(matches!(resolve_physical_ancestor(&worktree.join("a/../b")), Err(FsLinkError::PathEscape { .. })));
    assert!(matches!(
        ensure_parent_within(&worktree, Path::new("../outside/child")),
        Err(FsLinkError::PathEscape { .. })
    ));
    assert!(matches!(
        ensure_contained_within(&worktree, Path::new("real-inside/../../outside")),
        Err(FsLinkError::PathEscape { .. })
    ));
    assert!(matches!(ensure_parent_within(&worktree, &worktree), Err(FsLinkError::PathEscape { .. })));
    assert!(matches!(ensure_parent_within(&worktree, Path::new(".")), Err(FsLinkError::PathEscape { .. })));
    assert!(matches!(ensure_parent_within(&worktree, &sibling.join("child")), Err(FsLinkError::PathEscape { .. })));

    // Disjoint outside-boundary checks.
    assert!(is_outside_boundary(&worktree, &outside).expect("outside dir is disjoint"));
    assert!(is_outside_boundary(&worktree, &sibling).expect("sibling dir is disjoint"));
    assert!(!is_outside_boundary(&worktree, &real_inside).expect("child dir is not outside"));
    assert!(!is_outside_boundary(&worktree, &worktree).expect("worktree itself is not outside"));
    assert!(!is_outside_boundary(&worktree, scratch.path()).expect("ancestor dir is not outside"));
}
