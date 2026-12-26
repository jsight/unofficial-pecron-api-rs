//! Optional Linux system service setup for the standalone monitor.

use std::{
    ffi::OsStr,
    fs::{self, OpenOptions},
    io::{ErrorKind, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

use crate::{PecronError, Result};

const UNIT_NAME: &str = "pecron-monitor.service";
const UNIT_DESTINATION: &str = "/etc/systemd/system/pecron-monitor.service";

pub(super) fn offer(
    config: &Path,
    automatic: bool,
    mut prompt: impl FnMut(&str) -> Result<String>,
) -> Result<()> {
    if automatic {
        return Ok(());
    }
    let systemctl = system_program("systemctl");
    if !offer_generation(systemctl.is_some(), &mut prompt)? {
        return Ok(());
    }
    let systemctl = systemctl.expect("systemctl was available");
    let config = config.canonicalize().map_err(service_io_error)?;
    let default = std::env::current_exe().map_err(service_io_error)?;
    let chosen = prompt(&format!(
        "Installed Pecron executable [{}]: ",
        default.display()
    ))?;
    let executable = if chosen.trim().is_empty() {
        default
    } else {
        PathBuf::from(chosen.trim())
    };
    let executable = executable.canonicalize().map_err(service_io_error)?;
    if !is_executable(&executable) {
        return Err(PecronError::InvalidInput(
            "choose an executable Pecron binary".into(),
        ));
    }
    let username = current_user()?;
    let contents = render_unit(&executable, &config, &username)?;
    let generated = config.with_file_name(format!("{UNIT_NAME}.generated"));
    save_generated_unit(&generated, &contents)?;
    println!("Saved the generated unit to {}.", generated.display());

    let installed = confirm_and_install(&contents, &mut prompt, |program, args, input| {
        let program = if program == "systemctl" {
            systemctl.clone()
        } else {
            system_program(program).ok_or_else(|| {
                PecronError::InvalidInput("the Linux install program is unavailable".into())
            })?
        };
        let mut command = if username == "root" {
            Command::new(program)
        } else {
            let sudo = system_program("sudo").ok_or_else(|| {
                PecronError::InvalidInput(
                    "sudo is unavailable. Use the saved unit for manual installation.".into(),
                )
            })?;
            let mut command = Command::new(sudo);
            command.arg("--").arg(program);
            command
        };
        command.args(args);
        let status = if let Some(input) = input {
            let mut child = command
                .stdin(Stdio::piped())
                .spawn()
                .map_err(service_io_error)?;
            let written = child
                .stdin
                .take()
                .expect("piped install stdin")
                .write_all(input.as_bytes());
            let status = child.wait().map_err(service_io_error)?;
            if status.success() {
                written.map_err(service_io_error)?;
            }
            status
        } else {
            command.status().map_err(service_io_error)?
        };
        if !status.success() {
            return Err(PecronError::Command {
                message: format!("systemd installation command failed ({status})"),
                code: status.code().map(i64::from),
            });
        }
        Ok(())
    })?;
    match installed {
        Some(ServiceActivation {
            enable: true,
            start: true,
        }) => println!("Enabled and started {UNIT_NAME}."),
        Some(ServiceActivation {
            enable: true,
            start: false,
        }) => println!("Enabled {UNIT_NAME} for the next boot."),
        Some(ServiceActivation {
            enable: false,
            start: true,
        }) => println!("Installed and started {UNIT_NAME}."),
        Some(ServiceActivation {
            enable: false,
            start: false,
        }) => println!("Installed {UNIT_NAME}."),
        None => {}
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ServiceActivation {
    enable: bool,
    start: bool,
}

fn confirm_and_install(
    contents: &str,
    mut prompt: impl FnMut(&str) -> Result<String>,
    run: impl FnMut(&str, &[&OsStr], Option<&str>) -> Result<()>,
) -> Result<Option<ServiceActivation>> {
    if !affirmative(&prompt(&format!(
        "Install or replace {UNIT_DESTINATION} as administrator? [y/N]: "
    ))?) {
        return Ok(None);
    }
    let activation = ServiceActivation {
        enable: affirmative(&prompt("Enable the service at boot? [y/N]: ")?),
        start: affirmative(&prompt("Start the service immediately? [y/N]: ")?),
    };
    install_unit(contents, activation, run)?;
    Ok(Some(activation))
}

fn offer_generation(
    systemctl_available: bool,
    mut prompt: impl FnMut(&str) -> Result<String>,
) -> Result<bool> {
    if !systemctl_available {
        return Ok(false);
    }
    prompt("Generate a systemd unit for Pecron monitoring? [y/N]: ")
        .map(|answer| affirmative(&answer))
}

fn affirmative(answer: &str) -> bool {
    matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

fn system_program(name: &str) -> Option<PathBuf> {
    ["/usr/bin", "/bin"]
        .iter()
        .map(|directory| Path::new(directory).join(name))
        .find(|path| is_executable(path))
}

fn is_executable(path: &Path) -> bool {
    path.metadata()
        .is_ok_and(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
}

fn current_user() -> Result<String> {
    let id = system_program("id").ok_or_else(|| {
        PecronError::InvalidInput("could not identify the systemd service user".into())
    })?;
    let output = Command::new(id)
        .arg("-un")
        .output()
        .map_err(service_io_error)?;
    if !output.status.success() {
        return Err(PecronError::InvalidInput(
            "could not identify the systemd service user".into(),
        ));
    }
    String::from_utf8(output.stdout)
        .map(|username| username.trim().to_owned())
        .map_err(|_| PecronError::InvalidInput("the service user name is not UTF-8".into()))
}

fn service_path(path: &Path) -> Result<&str> {
    path.to_str()
        .filter(|text| path.is_absolute() && !text.chars().any(char::is_control))
        .ok_or_else(|| {
            PecronError::InvalidInput(
                "systemd paths must be absolute UTF-8 without control characters".into(),
            )
        })
}

fn quote_command_path(path: &Path) -> Result<String> {
    let escaped = service_path(path)?
        .replace('%', "%%")
        .replace('\\', "\\\\")
        .replace('"', "\\\"");
    Ok(format!("\"{escaped}\""))
}

fn render_unit(executable: &Path, config: &Path, username: &str) -> Result<String> {
    if username.is_empty()
        || username.starts_with(['-', '.'])
        || !username
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(PecronError::InvalidInput(
            "invalid systemd service user name".into(),
        ));
    }
    let workdir = executable.parent().ok_or_else(|| {
        PecronError::InvalidInput("the Pecron executable has no working directory".into())
    })?;
    let mut workdir = service_path(workdir)?.replace('%', "%%");
    // Unlike ExecStart, WorkingDirectory takes the literal whole value.
    // The suffix keeps a literal trailing space or backslash off the line end.
    if workdir.ends_with('\\') || workdir.ends_with(char::is_whitespace) {
        workdir.push_str("/.");
    }
    let executable = quote_command_path(executable)?;
    let config = quote_command_path(config)?;
    Ok(format!(
        "[Unit]\nDescription=Pecron Battery Monitor\nAfter=network-online.target\nWants=network-online.target\n\n\
         [Service]\nType=simple\nUser={username}\nWorkingDirectory={workdir}\n\
         ExecStart=:{executable} --config {config} monitor\nRestart=always\nRestartSec=30\n\
         StandardOutput=journal\nStandardError=journal\n\n[Install]\nWantedBy=multi-user.target\n"
    ))
}

fn save_generated_unit(path: &Path, contents: &str) -> Result<()> {
    let mut file = match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            if fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_file())
                && fs::read(path).is_ok_and(|old| old == contents.as_bytes())
            {
                return Ok(());
            }
            return Err(PecronError::InvalidInput(format!(
                "the existing generated unit at {} was kept. Move it before generating a different unit.",
                path.display()
            )));
        }
        Err(error) => return Err(service_io_error(error)),
    };
    file.write_all(contents.as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(service_io_error)
}

fn install_unit(
    contents: &str,
    activation: ServiceActivation,
    mut run: impl FnMut(&str, &[&OsStr], Option<&str>) -> Result<()>,
) -> Result<()> {
    let destination = OsStr::new(UNIT_DESTINATION);
    run(
        "install",
        &[
            OsStr::new("-m"),
            OsStr::new("0644"),
            OsStr::new("--"),
            OsStr::new("/dev/stdin"),
            destination,
        ],
        Some(contents),
    )?;
    run("systemctl", &[OsStr::new("daemon-reload")], None)?;
    if activation.enable {
        run(
            "systemctl",
            &[OsStr::new("enable"), OsStr::new(UNIT_NAME)],
            None,
        )?;
    }
    if activation.start {
        run(
            "systemctl",
            &[OsStr::new("start"), OsStr::new(UNIT_NAME)],
            None,
        )?;
    }
    Ok(())
}

fn service_io_error(error: std::io::Error) -> PecronError {
    PecronError::Transport(format!(
        "systemd setup could not access a file or program ({:?})",
        error.kind()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn systemd_unit_uses_absolute_paths_and_literal_exec_arguments() {
        let executable = Path::new("/opt/Pecron monitor %/pecron");
        let config = Path::new("/home/demo/Pecron \"config\" $literal.yaml");
        let unit = render_unit(executable, config, "demo").unwrap();
        assert_eq!(
            unit,
            concat!(
                "[Unit]\nDescription=Pecron Battery Monitor\n",
                "After=network-online.target\nWants=network-online.target\n\n",
                "[Service]\nType=simple\nUser=demo\nWorkingDirectory=/opt/Pecron monitor %%\n",
                "ExecStart=:\"/opt/Pecron monitor %%/pecron\" --config \"/home/demo/Pecron \\\"config\\\" $literal.yaml\" monitor\n",
                "Restart=always\nRestartSec=30\nStandardOutput=journal\nStandardError=journal\n\n",
                "[Install]\nWantedBy=multi-user.target\n",
            )
        );
        assert!(render_unit(executable, config, "demo\nExecStart=/bad").is_err());
        assert!(render_unit(executable, Path::new("relative.yaml"), "demo").is_err());
        assert!(render_unit(executable, Path::new("/bad\nconfig"), "demo").is_err());
    }

    #[test]
    fn systemd_generation_skips_auto_unavailable_and_declined() {
        offer(Path::new("/not/read"), true, |_| {
            panic!("auto setup prompted")
        })
        .unwrap();
        assert!(!offer_generation(false, |_| panic!("unavailable systemctl prompted")).unwrap());
        assert!(!offer_generation(true, |_| Ok(String::new())).unwrap());
        assert!(offer_generation(true, |_| Ok(" yes ".into())).unwrap());
    }

    #[test]
    fn systemd_manual_file_and_install_failure_leave_generated_unit_available() {
        let dir = std::env::temp_dir().join(format!("pecron-unit-test-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("pecron-monitor.service.generated");
        let contents = render_unit(
            Path::new("/usr/bin/pecron"),
            Path::new("/config.yaml"),
            "demo",
        )
        .unwrap();
        save_generated_unit(&path, &contents).unwrap();
        save_generated_unit(&path, &contents).unwrap();
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        assert!(save_generated_unit(&path, "different").is_err());
        assert_eq!(
            confirm_and_install(
                &contents,
                |_| Ok("n".into()),
                |_, _, _| panic!("privilege not approved")
            )
            .unwrap(),
            None
        );

        let mut commands = Vec::new();
        let result = confirm_and_install(
            &contents,
            |_| Ok("yes".into()),
            |program, args, input| {
                if program == "install" {
                    assert_eq!(input, Some(contents.as_str()));
                } else {
                    assert!(input.is_none());
                }
                commands.push((
                    program.to_owned(),
                    args.iter()
                        .map(|arg| arg.to_string_lossy().into_owned())
                        .collect::<Vec<_>>(),
                ));
                if program == "systemctl" {
                    return Err(PecronError::Transport(
                        "synthetic daemon reload failure".into(),
                    ));
                }
                Ok(())
            },
        );
        assert!(result.is_err());
        assert_eq!(commands.len(), 2);
        assert_eq!(
            commands[1],
            ("systemctl".into(), vec!["daemon-reload".into()])
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), contents);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn systemd_install_enables_on_boot_and_only_starts_when_explicitly_requested() {
        for (enable, start) in [(false, false), (true, false), (false, true), (true, true)] {
            let mut answers = [
                "yes",
                if enable { "yes" } else { "" },
                if start { "yes" } else { "" },
            ]
            .into_iter();
            let mut commands = Vec::new();
            let result = confirm_and_install(
                "synthetic reviewed unit",
                |_| Ok(answers.next().unwrap().to_owned()),
                |program, args, input| {
                    commands.push((
                        program.to_owned(),
                        args.iter()
                            .map(|arg| arg.to_string_lossy().into_owned())
                            .collect::<Vec<_>>(),
                    ));
                    assert_eq!(
                        input,
                        (program == "install").then_some("synthetic reviewed unit")
                    );
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(result, Some(ServiceActivation { enable, start }));
            assert_eq!(commands.len(), 2 + usize::from(enable) + usize::from(start));
            assert_eq!(commands[0].0, "install");
            assert_eq!(commands[0].1[3], "/dev/stdin");
            assert_eq!(commands[0].1[4], UNIT_DESTINATION);
            assert_eq!(commands[1].1, ["daemon-reload"]);
            if enable {
                assert_eq!(commands[2].1, ["enable", UNIT_NAME]);
            }
            if start {
                assert_eq!(commands.last().unwrap().1, ["start", UNIT_NAME]);
            }
        }
    }
}
