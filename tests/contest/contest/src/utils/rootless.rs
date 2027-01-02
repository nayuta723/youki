use std::path::Path;

use nix::libc;
use nix::sched::{CloneFlags, unshare};
use nix::sys::wait::{WaitStatus, waitpid};
use nix::unistd::{ForkResult, fork, getegid, geteuid};
use oci_spec::runtime::Spec;

use crate::utils::{is_cgroup_v2, is_runtime_runc};

/// Returns the spec to start from in a test that runs both as root and as a non-root user.
/// Change only what the test needs: replacing the whole `linux` section would drop the user
/// namespace and the id mappings of a non-root run.
pub fn base_spec() -> Spec {
    if geteuid().is_root() {
        Spec::default()
    } else {
        Spec::rootless(geteuid().as_raw(), getegid().as_raw())
    }
}

// Asks the kernel instead of reading sysctls. The limit can come from
// kernel.unprivileged_userns_clone, from user.max_user_namespaces of this or any ancestor
// namespace, or from seccomp or an LSM that denies the unshare. Ubuntu's AppArmor
// restriction lets the unshare succeed, so it is not caught here.
fn can_create_user_namespace() -> bool {
    // SAFETY: the child makes only async-signal-safe calls before it exits
    match unsafe { fork() } {
        Ok(ForkResult::Child) => {
            let code = unshare(CloneFlags::CLONE_NEWUSER).is_err() as i32;
            unsafe { libc::_exit(code) }
        }
        // anything but a clear "no" from the child lets the test decide
        Ok(ForkResult::Parent { child }) => {
            !matches!(waitpid(child, None), Ok(WaitStatus::Exited(_, 1)))
        }
        Err(_) => true,
    }
}

/// Returns why a container cannot be created as a non-root user on this host, if so.
pub fn missing_rootless_prerequisite() -> Option<&'static str> {
    if geteuid().is_root() {
        return Some("needs a non-root user");
    }
    if !can_create_user_namespace() {
        return Some("cannot create a user namespace");
    }
    // runc uses cgroupfs here; youki uses the systemd cgroup manager for a container
    // with its own user namespace, through the user session bus. That is only on cgroup
    // v2: on a legacy or hybrid host youki takes the v1 manager, which has no rootless
    // fallback
    if is_runtime_runc() {
        return None;
    }
    if !is_cgroup_v2() {
        return Some("needs cgroup v2");
    }
    if !libcgroups::systemd::booted() {
        return Some("systemd is not running");
    }
    let has_bus = std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_some()
        || std::env::var_os("XDG_RUNTIME_DIR")
            .is_some_and(|dir| Path::new(&dir).join("bus").exists());
    if !has_bus {
        return Some("no systemd user session bus");
    }
    None
}
