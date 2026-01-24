use tempfile::TempDir;

#[test]
fn test_help_output() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_snap-fetch"))
        .arg("--help")
        .output()
        .expect("Failed to execute snap-fetch");

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("High performance file downloader"));
    assert!(stdout.contains("--output-dir"));
    assert!(stdout.contains("--status-url"));
    assert!(stdout.contains("--base-url"));
}

#[test]
fn test_version_output() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_snap-fetch"))
        .arg("--version")
        .output()
        .expect("Failed to execute snap-fetch");

    // Version might not be successful if not specified in Cargo.toml
    // Just check it runs without panic
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    // Should at least contain the program name in output
    assert!(stdout.contains("snap-fetch") || stderr.contains("snap-fetch"));
}

#[test]
fn test_invalid_url() {
    let temp_dir = TempDir::new().unwrap();
    let output_dir = temp_dir.path().to_str().unwrap();

    // Run with an invalid URL
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_snap-fetch"))
        .args(&[
            "--output-dir",
            output_dir,
            "--status-url",
            "http://invalid-url-that-does-not-exist.local/status",
            "--quiet",
            "--no-progress",
        ])
        .output()
        .expect("Failed to execute snap-fetch");

    // Should fail gracefully
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Failed") || stderr.contains("error"));
}

#[test]
fn test_output_directory_creation() {
    let temp_dir = TempDir::new().unwrap();
    let nested_dir = temp_dir.path().join("nested/directory/path");
    let output_dir = nested_dir.to_str().unwrap();

    // Directory shouldn't exist yet
    assert!(!nested_dir.exists());

    // Run snap-fetch with nested output directory (it will fail on network but create the dir)
    let _output = std::process::Command::new(env!("CARGO_BIN_EXE_snap-fetch"))
        .args(&[
            "--output-dir",
            output_dir,
            "--status-url",
            "http://invalid-url.local/status",
            "--quiet",
            "--no-progress",
        ])
        .output()
        .expect("Failed to execute snap-fetch");

    // Directory should have been created
    assert!(nested_dir.exists());
}

#[test]
fn test_conflicting_args() {
    // Test that conflicting args are handled
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_snap-fetch"))
        .args(&[
            "--quiet",
            "--verbose", // Conflicts with --quiet
        ])
        .output()
        .expect("Failed to execute snap-fetch");

    // Should fail due to conflicting arguments
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("cannot be used") || stderr.contains("conflicts"));
}

#[cfg(unix)]
#[test]
fn test_ctrl_c_exits_130() {
    use std::io::ErrorKind;
    use std::io::Read;
    use std::net::TcpListener;
    use std::os::unix::process::ExitStatusExt;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let listener = TcpListener::bind("127.0.0.1:0").expect("Failed to bind test TCP listener");
    listener
        .set_nonblocking(true)
        .expect("Failed to set listener nonblocking");
    let addr = listener.local_addr().expect("Failed to read listener addr");

    let server_thread = std::thread::spawn(move || {
        let accept_deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    // Keep the connection open so the client blocks in the HTTP request long
                    // enough for the SIGINT assertion below.
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf);
                    std::thread::sleep(Duration::from_secs(10));
                    break;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    if Instant::now() >= accept_deadline {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    let temp_dir = TempDir::new().unwrap();
    let output_dir = temp_dir.path().to_str().unwrap();

    let url = format!("http://{}/snapshot-manifest.json", addr);
    let mut child = Command::new(env!("CARGO_BIN_EXE_snap-fetch"))
        .args(&[
            "--output-dir",
            output_dir,
            "--status-url",
            &url,
            "--quiet",
            "--no-progress",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("Failed to execute snap-fetch");

    std::thread::sleep(Duration::from_millis(200));

    let _ = Command::new("kill")
        .args(&["-INT", &child.id().to_string()])
        .status();

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(status) = child.try_wait().expect("Failed to poll snap-fetch status") {
            let ok = status.code() == Some(130) || status.signal() == Some(2);
            assert!(ok, "unexpected exit status: {:?}", status);
            break;
        }

        if Instant::now() >= deadline {
            let _ = Command::new("kill")
                .args(&["-KILL", &child.id().to_string()])
                .status();
            panic!("snap-fetch did not exit after SIGINT");
        }

        std::thread::sleep(Duration::from_millis(25));
    }

    let _ = server_thread.join();
}

// More comprehensive integration tests would require a real test server
// or more sophisticated mocking. These basic tests ensure the binary
// compiles and handles basic argument parsing correctly.
