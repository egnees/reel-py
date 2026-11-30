//! Locate a supported interpreter without canonicalizing virtual-environment links.
use crate::{Error, ErrorKind};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Find CPython 3.9–3.14 on PATH. Prefer the active environment's python3/python.
pub fn find_python() -> Result<PathBuf, Error> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    find_in_path(&path)
}

fn find_in_path(path: &std::ffi::OsStr) -> Result<PathBuf, Error> {
    let directories: Vec<_> = std::env::split_paths(path).collect();
    let cwd = std::env::current_dir()?;
    let names = [
        "python3",
        "python",
        "python3.14",
        "python3.13",
        "python3.12",
        "python3.11",
        "python3.10",
        "python3.9",
    ];
    for directory in &directories {
        for name in names {
            #[cfg(not(windows))]
            let candidate = cwd.join(directory).join(name);
            #[cfg(windows)]
            let candidate = cwd.join(directory).join(format!("{name}.exe"));
            if !candidate.is_file() {
                continue;
            }
            let Ok(mut child) = Command::new(&candidate).args(["-I", "-c",
                "import sys; sys.exit(0 if sys.implementation.name == 'cpython' and (3, 9) <= sys.version_info[:2] <= (3, 14) else 1)"])
                .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn() else { continue; };
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                match child.try_wait() {
                    Ok(Some(status)) => {
                        if status.success() {
                            return Ok(candidate);
                        }
                        break;
                    }
                    Ok(None) if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    _ => {
                        let _ = child.kill();
                        let _ = child.wait();
                        break;
                    }
                }
            }
        }
    }
    Err(Error::new(
        ErrorKind::Execution,
        "no supported CPython (3.9–3.14) found on PATH",
    ))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    #[test]
    fn earlier_environment_python_wins_and_its_symlink_is_preserved() {
        // macOS's /usr/bin/python3 launcher depends on its filename. Link to
        // the actual interpreter, as a virtual environment does.
        let output = Command::new(find_python().unwrap())
            .args(["-I", "-c", "import sys; print(sys.executable)"])
            .output()
            .unwrap();
        assert!(output.status.success());
        let python = PathBuf::from(String::from_utf8(output.stdout).unwrap().trim());
        let root =
            std::env::temp_dir().join(format!("reel-python-discovery-{}", std::process::id()));
        let first = root.join("env");
        let second = root.join("system");
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        std::os::unix::fs::symlink(&python, first.join("python")).unwrap();
        std::os::unix::fs::symlink(&python, second.join("python3")).unwrap();
        let path = std::env::join_paths([&first, &second]).unwrap();
        let result = find_in_path(&path).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(result, first.join("python"));
    }
}
