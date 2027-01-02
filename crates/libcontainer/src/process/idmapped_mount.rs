//! Idmapped mounts, ported from crun.
//!
//! `mount_setattr(MOUNT_ATTR_IDMAP)` needs privileges over the target user
//! namespace that the container init process no longer has, so the main
//! process creates every idmapped mount up front, once init exists in its user
//! namespace, and sends them to init in mount order. Init attaches them with
//! `move_mount(2)` during rootfs setup. The main process stays in the host
//! mount namespace, where the mount sources are, so it needs no thread.
//!
//! The functions map onto crun's `src/libcrun/linux.c` as follows:
//!
//! - [`send_idmapped_mounts`] is `prepare_and_send_mount_mounts`
//! - [`receive_idmapped_mounts`] is `receive_mounts`
//! - [`create_idmapped_mount`] is `maybe_get_idmapped_mount`
//! - `UsernsHelper::spawn` is `maybe_create_userns_for_idmapped_mount`

use std::fmt::Write as _;
use std::fs::{self, File};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::path::Path;

use nix::errno::Errno;
use nix::sys::signal::{self, Signal};
use nix::sys::wait::waitpid;
use nix::unistd::Pid;
use oci_spec::runtime::{Linux, LinuxIdMapping, LinuxNamespaceType, Mount, Spec};

use crate::container::mount_validation::is_idmapped_mount;
use crate::process::{channel, fork};
use crate::syscall::{Syscall, SyscallError, linux};

#[derive(Debug, thiserror::Error)]
pub enum IdmappedMountError {
    #[error("mount {0:?} has no source")]
    NoSource(std::path::PathBuf),
    #[error("failed to create userns for the id-mapping of {destination:?}: {reason}")]
    Userns {
        destination: std::path::PathBuf,
        reason: String,
    },
    #[error("open_tree(OPEN_TREE_CLONE) {source_path:?}")]
    OpenTree {
        source_path: std::path::PathBuf,
        #[source]
        source: SyscallError,
    },
    #[error("failed to set MOUNT_ATTR_IDMAP on {destination:?}{hint}")]
    SetIdmap {
        destination: std::path::PathBuf,
        hint: &'static str,
        #[source]
        source: SyscallError,
    },
    #[error(transparent)]
    Channel(#[from] channel::ChannelError),
}

type Result<T> = std::result::Result<T, IdmappedMountError>;

/// Returns the idmapped mounts of `spec` in mount order. Only an init container
/// prepares the rootfs, so a tenant container has none.
pub(crate) fn idmapped_mounts(spec: &Spec, is_init_container: bool) -> Vec<&Mount> {
    if !is_init_container {
        return Vec::new();
    }
    spec.mounts()
        .as_deref()
        .unwrap_or_default()
        .iter()
        .filter(|m| is_idmapped_mount(m))
        .collect()
}

/// Creates the idmapped mounts and sends them to init, one `MountFdReply` per
/// mount in mount order. On failure, init gets a `MountFdError` in place of the
/// mount, so it does not wait forever.
pub(crate) fn send_idmapped_mounts(
    syscall: &dyn Syscall,
    spec: &Spec,
    mounts: &[&Mount],
    init_pid: Pid,
    init_sender: &mut channel::InitSender,
) -> Result<()> {
    let linux = spec.linux().as_ref();
    for mount in mounts {
        match create_idmapped_mount(syscall, linux, mount, init_pid) {
            // SCM_RIGHTS duplicates the fd, so it can be dropped after sending it.
            Ok(mount_fd) => init_sender.send_mount_fd_reply(mount_fd.as_raw_fd())?,
            Err(err) => {
                if let Err(send_err) = init_sender.send_mount_fd_error(err.to_string()) {
                    tracing::warn!(?send_err, "failed to send mount fd error to init");
                }
                return Err(err);
            }
        }
    }
    Ok(())
}

/// Receives the `count` mounts sent by [`send_idmapped_mounts`].
pub(crate) fn receive_idmapped_mounts(
    init_receiver: &mut channel::InitReceiver,
    count: usize,
) -> Result<Vec<OwnedFd>> {
    (0..count)
        .map(|_| Ok(init_receiver.wait_for_mount_fd_reply()?))
        .collect()
}

/// Creates a detached open_tree(2) mount of `mount.source` with
/// MOUNT_ATTR_IDMAP applied, in the caller's mount namespace.
///
/// Like crun, the mapping is the user namespace of init, unless the mount has
/// its own mappings that differ from the container's.
pub(crate) fn create_idmapped_mount(
    syscall: &dyn Syscall,
    linux: Option<&Linux>,
    mount: &Mount,
    init_pid: Pid,
) -> Result<OwnedFd> {
    let destination = mount.destination();
    let source = mount
        .source()
        .as_ref()
        .ok_or_else(|| IdmappedMountError::NoSource(destination.clone()))?;
    let options = mount.options().as_deref().unwrap_or_default();

    let helper = match (mount.uid_mappings(), mount.gid_mappings()) {
        (Some(uid_mappings), Some(gid_mappings))
            if !has_same_mappings(linux, uid_mappings, gid_mappings) =>
        {
            Some(
                UsernsHelper::spawn(uid_mappings, gid_mappings).map_err(|reason| {
                    IdmappedMountError::Userns {
                        destination: destination.clone(),
                        reason,
                    }
                })?,
            )
        }
        _ => None,
    };
    let userns_pid = helper.as_ref().map_or(init_pid, |helper| helper.0);
    let userns_path = format!("/proc/{userns_pid}/ns/user");
    let userns = File::open(&userns_path).map_err(|err| IdmappedMountError::Userns {
        destination: destination.clone(),
        reason: format!("open {userns_path}: {err}"),
    })?;
    // The userns fd keeps the namespace alive.
    drop(helper);

    let source_str = source
        .to_str()
        .ok_or_else(|| IdmappedMountError::OpenTree {
            source_path: source.clone(),
            source: SyscallError::Nix(Errno::EINVAL),
        })?;
    let mut open_tree_flags = libc::OPEN_TREE_CLONE as libc::c_uint
        | libc::OPEN_TREE_CLOEXEC as libc::c_uint
        | libc::AT_NO_AUTOMOUNT as libc::c_uint;
    if options.iter().any(|o| o == "rbind") {
        open_tree_flags |= linux::AT_RECURSIVE;
    }
    let mount_fd = syscall
        .open_tree(libc::AT_FDCWD, Some(source_str), open_tree_flags)
        .map_err(|err| IdmappedMountError::OpenTree {
            source_path: source.clone(),
            source: err,
        })?;

    let mut setattr_flags = linux::AT_EMPTY_PATH;
    // "ridmap" applies the id-mapping to every mount of an rbind tree.
    if options.iter().any(|o| o == "ridmap") {
        setattr_flags |= linux::AT_RECURSIVE;
    }
    let mount_attr = linux::MountAttr {
        attr_set: linux::MOUNT_ATTR_IDMAP,
        attr_clr: 0,
        propagation: 0,
        userns_fd: userns.as_raw_fd() as u64,
    };
    syscall
        .mount_setattr(
            mount_fd.as_fd(),
            Path::new(""),
            setattr_flags,
            &mount_attr,
            std::mem::size_of::<linux::MountAttr>(),
        )
        .map_err(|err| IdmappedMountError::SetIdmap {
            destination: destination.clone(),
            hint: match err {
                SyscallError::Nix(Errno::EINVAL) => {
                    " (maybe the filesystem used doesn't support idmap mounts on this kernel?)"
                }
                _ => "",
            },
            source: err,
        })?;

    Ok(mount_fd)
}

/// Whether the mount mappings are the ones of the container's user namespace,
/// which init already lives in.
fn has_same_mappings(
    linux: Option<&Linux>,
    uid_mappings: &[LinuxIdMapping],
    gid_mappings: &[LinuxIdMapping],
) -> bool {
    let Some(linux) = linux else {
        return false;
    };
    let has_userns = linux
        .namespaces()
        .as_deref()
        .unwrap_or_default()
        .iter()
        .any(|ns| ns.typ() == LinuxNamespaceType::User);
    has_userns
        && linux.uid_mappings().as_deref() == Some(uid_mappings)
        && linux.gid_mappings().as_deref() == Some(gid_mappings)
}

/// A dummy process in a new user namespace with the requested mapping. Nothing
/// runs in it; it only gives the mapping a `/proc/$pid/ns/user`. It is killed
/// when dropped.
struct UsernsHelper(Pid);

impl UsernsHelper {
    fn spawn(
        uid_mappings: &[LinuxIdMapping],
        gid_mappings: &[LinuxIdMapping],
    ) -> std::result::Result<Self, String> {
        let pid = fork::container_clone_with_flags(
            Box::new(|| {
                // SAFETY: prctl(2) and pause(2) are async-signal-safe.
                unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) };
                loop {
                    unsafe { libc::pause() };
                }
            }),
            libc::CLONE_NEWUSER as u64,
        )
        .map_err(|err| format!("clone: {err}"))?;
        let helper = Self(pid);

        // crun leaves setgroups alone as it runs as root, but an unprivileged
        // writer of gid_map needs "deny". Nothing runs in this namespace, so
        // denying setgroups(2) costs nothing. The file is missing before
        // Linux 3.19.
        let setgroups = format!("/proc/{pid}/setgroups");
        match fs::write(&setgroups, "deny") {
            Err(err) if err.kind() != std::io::ErrorKind::NotFound => {
                return Err(format!("write {setgroups}: {err}"));
            }
            _ => {}
        }
        write_mapping_file(pid, "uid_map", uid_mappings)?;
        write_mapping_file(pid, "gid_map", gid_mappings)?;
        Ok(helper)
    }
}

impl Drop for UsernsHelper {
    fn drop(&mut self) {
        // There is not much we can do about errors here.
        let _ = signal::kill(self.0, Signal::SIGKILL);
        while let Err(Errno::EINTR) = waitpid(self.0, None) {}
    }
}

fn write_mapping_file(
    pid: Pid,
    file: &str,
    mappings: &[LinuxIdMapping],
) -> std::result::Result<(), String> {
    let mut content = String::new();
    for m in mappings {
        let _ = writeln!(content, "{} {} {}", m.container_id(), m.host_id(), m.size());
    }
    let path = format!("/proc/{pid}/{file}");
    // The kernel accepts only a single write(2) to the map files.
    fs::write(&path, content).map_err(|err| format!("write {path}: {err}"))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::MetadataExt;
    use std::path::PathBuf;

    use oci_spec::runtime::{
        LinuxBuilder, LinuxIdMappingBuilder, LinuxNamespaceBuilder, MountBuilder, SpecBuilder,
    };

    use super::*;
    use crate::syscall::test::{ArgName, TestHelperSyscall};

    fn mapping(container_id: u32, host_id: u32) -> Vec<LinuxIdMapping> {
        vec![
            LinuxIdMappingBuilder::default()
                .container_id(container_id)
                .host_id(host_id)
                .size(1_u32)
                .build()
                .unwrap(),
        ]
    }

    fn userns_linux(host_id: u32) -> Linux {
        LinuxBuilder::default()
            .namespaces(vec![
                LinuxNamespaceBuilder::default()
                    .typ(LinuxNamespaceType::User)
                    .build()
                    .unwrap(),
            ])
            .uid_mappings(mapping(0, host_id))
            .gid_mappings(mapping(0, host_id))
            .build()
            .unwrap()
    }

    fn idmap_mount(options: &[&str], mappings: Option<u32>) -> Mount {
        let mut builder = MountBuilder::default()
            .destination(PathBuf::from("/idmap"))
            .typ("bind")
            .source(PathBuf::from("/src"))
            .options(options.iter().map(|o| o.to_string()).collect::<Vec<_>>());
        if let Some(host_id) = mappings {
            builder = builder
                .uid_mappings(mapping(0, host_id))
                .gid_mappings(mapping(0, host_id));
        }
        builder.build().unwrap()
    }

    fn ns_ino(path: impl AsRef<Path>) -> u64 {
        fs::metadata(path).unwrap().ino()
    }

    #[test]
    fn has_same_mappings_requires_container_userns() {
        let linux = userns_linux(1000);
        assert!(has_same_mappings(
            Some(&linux),
            &mapping(0, 1000),
            &mapping(0, 1000)
        ));
        assert!(!has_same_mappings(
            Some(&linux),
            &mapping(0, 1000),
            &mapping(0, 2000)
        ));

        let mut no_userns = linux.clone();
        no_userns.set_namespaces(Some(vec![]));
        assert!(!has_same_mappings(
            Some(&no_userns),
            &mapping(0, 1000),
            &mapping(0, 1000)
        ));
        assert!(!has_same_mappings(
            None,
            &mapping(0, 1000),
            &mapping(0, 1000)
        ));
    }

    #[test]
    fn idmapped_mounts_only_for_init_container() {
        let spec = SpecBuilder::default()
            .mounts(vec![
                idmap_mount(&["bind"], None),
                idmap_mount(&["bind", "idmap"], None),
                idmap_mount(&["bind"], Some(1000)),
            ])
            .build()
            .unwrap();
        assert_eq!(idmapped_mounts(&spec, true).len(), 2);
        assert!(idmapped_mounts(&spec, false).is_empty());
    }

    #[test]
    fn create_idmapped_mount_uses_init_userns() {
        let syscall = TestHelperSyscall::default();
        let mount = idmap_mount(&["rbind", "ridmap"], None);

        create_idmapped_mount(&syscall, Some(&userns_linux(1000)), &mount, Pid::this()).unwrap();

        let open_tree = syscall.get_open_tree_args();
        assert_eq!(open_tree.len(), 1);
        assert_eq!(open_tree[0].path.as_deref(), Some("/src"));
        assert_ne!(
            open_tree[0].flags & libc::OPEN_TREE_CLONE as libc::c_uint,
            0
        );
        assert_ne!(open_tree[0].flags & linux::AT_RECURSIVE, 0);
        let setattr = syscall.get_mount_setattr_args();
        assert_eq!(setattr.len(), 1);
        assert_eq!(setattr[0].flags, linux::AT_EMPTY_PATH | linux::AT_RECURSIVE);
        assert_eq!(setattr[0].attr_set, linux::MOUNT_ATTR_IDMAP);
    }

    #[test]
    fn create_idmapped_mount_is_not_recursive_by_default() {
        let syscall = TestHelperSyscall::default();
        let mount = idmap_mount(&["bind", "idmap"], None);

        create_idmapped_mount(&syscall, Some(&userns_linux(1000)), &mount, Pid::this()).unwrap();

        assert_eq!(
            syscall.get_open_tree_args()[0].flags & linux::AT_RECURSIVE,
            0
        );
        assert_eq!(
            syscall.get_mount_setattr_args()[0].flags,
            linux::AT_EMPTY_PATH
        );
    }

    #[test]
    fn create_idmapped_mount_reports_open_tree_error() {
        let syscall = TestHelperSyscall::default();
        syscall.set_ret_err(ArgName::OpenTree, || Err(SyscallError::Nix(Errno::ENOENT)));
        let mount = idmap_mount(&["bind", "idmap"], None);

        let err = create_idmapped_mount(&syscall, Some(&userns_linux(1000)), &mount, Pid::this())
            .unwrap_err();

        assert!(matches!(err, IdmappedMountError::OpenTree { .. }));
        assert!(syscall.get_mount_setattr_args().is_empty());
    }

    #[test]
    fn userns_helper_has_requested_mapping() {
        // Mapping our own ids needs no privileges.
        let uid = nix::unistd::geteuid().as_raw();
        let gid = nix::unistd::getegid().as_raw();

        let helper = UsernsHelper::spawn(&mapping(0, uid), &mapping(0, gid)).unwrap();

        assert_ne!(
            ns_ino(format!("/proc/{}/ns/user", helper.0)),
            ns_ino("/proc/self/ns/user")
        );
        assert_eq!(
            fs::read_to_string(format!("/proc/{}/uid_map", helper.0))
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>(),
            ["0", &uid.to_string(), "1"]
        );
        let pid = helper.0;
        drop(helper);
        assert!(!Path::new(&format!("/proc/{pid}")).exists());
    }

    #[test]
    fn send_idmapped_mounts_sends_mounts_in_order() -> anyhow::Result<()> {
        let syscall = TestHelperSyscall::default();
        let (mut init_sender, mut init_receiver) = channel::init_channel()?;
        let spec = SpecBuilder::default()
            .linux(userns_linux(1000))
            .mounts(vec![
                idmap_mount(&["bind", "idmap"], None),
                idmap_mount(&["bind", "idmap"], None),
            ])
            .build()?;
        let mounts = idmapped_mounts(&spec, true);

        send_idmapped_mounts(&syscall, &spec, &mounts, Pid::this(), &mut init_sender)?;

        assert_eq!(receive_idmapped_mounts(&mut init_receiver, 2)?.len(), 2);
        assert_eq!(syscall.get_open_tree_args().len(), 2);
        Ok(())
    }

    #[test]
    fn send_idmapped_mounts_reports_error_to_init() -> anyhow::Result<()> {
        let syscall = TestHelperSyscall::default();
        syscall.set_ret_err(ArgName::OpenTree, || Err(SyscallError::Nix(Errno::ENOENT)));
        let (mut init_sender, mut init_receiver) = channel::init_channel()?;
        let spec = SpecBuilder::default()
            .linux(userns_linux(1000))
            .mounts(vec![idmap_mount(&["bind", "idmap"], None)])
            .build()?;
        let mounts = idmapped_mounts(&spec, true);

        let err = send_idmapped_mounts(&syscall, &spec, &mounts, Pid::this(), &mut init_sender)
            .unwrap_err();

        assert!(matches!(err, IdmappedMountError::OpenTree { .. }));
        assert!(matches!(
            receive_idmapped_mounts(&mut init_receiver, 1),
            Err(IdmappedMountError::Channel(
                channel::ChannelError::MountFdError(_)
            ))
        ));
        Ok(())
    }
}
