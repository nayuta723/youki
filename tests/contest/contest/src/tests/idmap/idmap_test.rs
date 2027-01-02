use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use nix::mount::{MsFlags, mount, umount};
use nix::unistd::{Gid, Uid, chown};
use oci_spec::runtime::{
    Linux, LinuxIdMapping, LinuxIdMappingBuilder, LinuxNamespaceBuilder, LinuxNamespaceType, Mount,
    MountBuilder, ProcessBuilder, Spec, SpecBuilder, get_default_mounts, get_default_namespaces,
};
use tempfile::TempDir;
use test_framework::{Test, TestGroup, TestResult, test_result};

use crate::utils::test_inside_container;
use crate::utils::test_utils::CreateOptions;

fn mapping(container_id: u32, host_id: u32, size: u32) -> Vec<LinuxIdMapping> {
    vec![
        LinuxIdMappingBuilder::default()
            .container_id(container_id)
            .host_id(host_id)
            .size(size)
            .build()
            .unwrap(),
    ]
}

/// Mount-level `(uid_mappings, gid_mappings)`.
type MountMappings = (Vec<LinuxIdMapping>, Vec<LinuxIdMapping>);

fn idmap_mount(
    destination: &str,
    source: &Path,
    options: &[&str],
    mappings: Option<MountMappings>,
) -> Result<Mount> {
    let mut builder = MountBuilder::default();
    builder = builder
        .destination(destination)
        .typ("bind")
        .source(source)
        .options(options.iter().map(|o| o.to_string()).collect::<Vec<_>>());
    if let Some((uid_mappings, gid_mappings)) = mappings {
        builder = builder
            .uid_mappings(uid_mappings)
            .gid_mappings(gid_mappings);
    }
    builder.build().context("failed to build idmapped mount")
}

/// `container_userns` is the container's `(uid_mappings, gid_mappings)`.
fn create_spec(added_mounts: Vec<Mount>, container_userns: Option<MountMappings>) -> Result<Spec> {
    let mut mounts = get_default_mounts();
    mounts.extend(added_mounts);

    let mut linux = Linux::default();
    if let Some((uid_mappings, gid_mappings)) = container_userns {
        let mut namespaces = get_default_namespaces();
        namespaces.push(
            LinuxNamespaceBuilder::default()
                .typ(LinuxNamespaceType::User)
                .build()?,
        );
        linux
            .set_namespaces(Some(namespaces))
            .set_uid_mappings(Some(uid_mappings))
            .set_gid_mappings(Some(gid_mappings));
    }

    SpecBuilder::default()
        .mounts(mounts)
        .linux(linux)
        .process(
            ProcessBuilder::default()
                .args(vec!["runtimetest".to_string(), "idmap".to_string()])
                .build()?,
        )
        .build()
        .context("failed to build spec")
}

/// Writes a probe file owned by `owner` on the host. runtimetest checks that
/// it is seen as owned by `expected` inside the container.
fn write_probe(path: &Path, owner: (u32, u32), expected: (u32, u32)) -> Result<()> {
    fs::write(path, format!("{}:{}", expected.0, expected.1))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o644))?;
    chown(
        path,
        Some(Uid::from_raw(owner.0)),
        Some(Gid::from_raw(owner.1)),
    )?;
    Ok(())
}

fn source_dir(base: &Path, name: &str) -> Result<PathBuf> {
    let dir = base.join(name);
    fs::create_dir(&dir)?;
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755))?;
    Ok(dir)
}

/// Prepares the mount sources under a temporary directory with `setup`, which
/// returns the spec, and runs runtimetest with it.
fn run(setup: impl FnOnce(&Path) -> Result<Spec>) -> TestResult {
    let base = test_result!(TempDir::new().context("failed to create source base"));
    let spec = test_result!(setup(base.path()));
    test_inside_container(&spec, &CreateOptions::default(), &|rootfs| {
        create_mountpoints(&spec, rootfs)
    })
}

/// Creates the mount points in the image beforehand: init cannot create them
/// once it is container root in a user namespace, as the image is owned by
/// host root.
fn create_mountpoints(spec: &Spec, rootfs: &Path) -> Result<()> {
    for mount in spec.mounts().as_deref().unwrap_or_default() {
        let (Some(source), Ok(dest)) = (mount.source(), mount.destination().strip_prefix("/"))
        else {
            continue;
        };
        if mount.typ().as_deref() != Some("bind") || dest.as_os_str().is_empty() {
            continue;
        }
        let dest = rootfs.join(dest);
        if source.is_dir() {
            fs::create_dir_all(&dest)?;
        } else if !dest.exists() {
            fs::write(&dest, "")?;
        }
    }
    Ok(())
}

fn same_mapping(host_id: u32) -> MountMappings {
    (mapping(0, host_id, 65536), mapping(0, host_id, 65536))
}

// Mount-level mappings, with different uid and gid mappings.
fn idmap_mount_mappings_test() -> TestResult {
    run(|base| {
        let src = source_dir(base, "src")?;
        write_probe(&src.join("root"), (0, 0), (100000, 200000))?;
        write_probe(&src.join("user"), (1000, 1000), (101000, 201000))?;
        let mappings = (mapping(0, 100000, 65536), mapping(0, 200000, 65536));
        let mount = idmap_mount("/idmap", &src, &["bind", "idmap"], Some(mappings))?;
        create_spec(vec![mount], None)
    })
}

// Mount-level mappings make an idmapped mount without the "idmap" option.
fn mount_mappings_without_idmap_option_test() -> TestResult {
    run(|base| {
        let src = source_dir(base, "src")?;
        write_probe(&src.join("root"), (0, 0), (100000, 100000))?;
        let mount = idmap_mount("/idmap", &src, &["bind"], Some(same_mapping(100000)))?;
        create_spec(vec![mount], None)
    })
}

// "idmap" without mount-level mappings uses the container's mappings, so files
// owned by host root are owned by container root.
fn idmap_container_userns_test() -> TestResult {
    run(|base| {
        let src = source_dir(base, "src")?;
        write_probe(&src.join("root"), (0, 0), (0, 0))?;
        write_probe(&src.join("user"), (1000, 1000), (1000, 1000))?;
        let mount = idmap_mount("/idmap", &src, &["bind", "idmap"], None)?;
        create_spec(vec![mount], Some(same_mapping(100000)))
    })
}

// Mount-level mappings take precedence over the container's mappings.
fn idmap_mount_mappings_in_container_userns_test() -> TestResult {
    run(|base| {
        let src = source_dir(base, "src")?;
        write_probe(&src.join("root"), (0, 0), (1000, 2000))?;
        let mappings = (mapping(0, 101000, 1000), mapping(0, 102000, 1000));
        let mount = idmap_mount("/idmap", &src, &["bind", "idmap"], Some(mappings))?;
        create_spec(vec![mount], Some(same_mapping(100000)))
    })
}

// Mounts with the same mapping share a user namespace in the main process, so
// check that each mount still gets its own mapping.
fn idmap_multiple_mounts_test() -> TestResult {
    run(|base| {
        let mut mounts = Vec::new();
        for (name, host_id) in [("a", 100000), ("b", 100000), ("c", 300000)] {
            let src = source_dir(base, name)?;
            write_probe(&src.join("root"), (0, 0), (host_id, host_id))?;
            mounts.push(idmap_mount(
                &format!("/idmap-{name}"),
                &src,
                &["bind", "idmap"],
                Some(same_mapping(host_id)),
            )?);
        }
        create_spec(mounts, None)
    })
}

fn idmap_file_test() -> TestResult {
    run(|base| {
        let src = base.join("file");
        write_probe(&src, (0, 0), (100000, 100000))?;
        let mount = idmap_mount(
            "/idmap-file",
            &src,
            &["bind", "idmap"],
            Some(same_mapping(100000)),
        )?;
        create_spec(vec![mount], None)
    })
}

fn idmap_ro_test() -> TestResult {
    run(|base| {
        let src = source_dir(base, "src")?;
        write_probe(&src.join("root"), (0, 0), (100000, 100000))?;
        let mount = idmap_mount(
            "/idmap",
            &src,
            &["bind", "ro", "idmap"],
            Some(same_mapping(100000)),
        )?;
        create_spec(vec![mount], None)
    })
}

/// Unmounts the tmpfs submount of an rbind test source when dropped.
struct Submount(PathBuf);

impl Drop for Submount {
    fn drop(&mut self) {
        let _ = umount(&self.0);
    }
}

/// Runs an rbind test over a source directory with a tmpfs submount, whose
/// probe is expected as `sub_expected`.
fn check_rbind(option: &str, sub_expected: (u32, u32)) -> TestResult {
    let base = test_result!(TempDir::new().context("failed to create source base"));
    // Declared after `base` so that the submount is unmounted before `base` is removed.
    let mut submount = None;
    let spec = test_result!((|| {
        let src = source_dir(base.path(), "src")?;
        let sub = src.join("sub");
        fs::create_dir(&sub)?;
        mount::<str, Path, str, str>(
            Some("tmpfs"),
            &sub,
            Some("tmpfs"),
            MsFlags::empty(),
            Some("mode=0755"),
        )?;
        submount = Some(Submount(sub.clone()));
        write_probe(&src.join("root"), (0, 0), (100000, 100000))?;
        write_probe(&sub.join("root"), (0, 0), sub_expected)?;
        let mount = idmap_mount(
            "/idmap",
            &src,
            &["rbind", option],
            Some(same_mapping(100000)),
        )?;
        create_spec(vec![mount], None)
    })());
    test_inside_container(&spec, &CreateOptions::default(), &|rootfs| {
        create_mountpoints(&spec, rootfs)
    })
}

// "ridmap" id-maps the submounts of an rbind too.
fn ridmap_rbind_test() -> TestResult {
    check_rbind("ridmap", (100000, 100000))
}

// "idmap" on an rbind id-maps only the top mount.
fn idmap_rbind_test() -> TestResult {
    check_rbind("idmap", (0, 0))
}

pub fn get_idmap_test() -> TestGroup {
    let mut tg = TestGroup::new("idmap");
    tg.add(vec![
        Box::new(Test::new(
            "idmap_mount_mappings",
            Box::new(idmap_mount_mappings_test),
        )),
        Box::new(Test::new(
            "mount_mappings_without_idmap_option",
            Box::new(mount_mappings_without_idmap_option_test),
        )),
        Box::new(Test::new(
            "idmap_container_userns",
            Box::new(idmap_container_userns_test),
        )),
        Box::new(Test::new(
            "idmap_mount_mappings_in_container_userns",
            Box::new(idmap_mount_mappings_in_container_userns_test),
        )),
        Box::new(Test::new(
            "idmap_multiple_mounts",
            Box::new(idmap_multiple_mounts_test),
        )),
        Box::new(Test::new("idmap_file", Box::new(idmap_file_test))),
        Box::new(Test::new("idmap_ro", Box::new(idmap_ro_test))),
        Box::new(Test::new("ridmap_rbind", Box::new(ridmap_rbind_test))),
        Box::new(Test::new("idmap_rbind", Box::new(idmap_rbind_test))),
    ]);
    tg
}

test_framework::register_test_group!(get_idmap_test);
