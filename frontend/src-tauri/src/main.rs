use std::{
    collections::HashMap,
    error::Error,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Instant,
};

use tauri::{AppHandle, Manager};

type AppResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const RUNTIME_ENV_FILE_NAME: &str = "runtime.env";
const BACKEND_SIDECAR_FILE: &str = "util-backend.exe";
const BACKEND_BUILD_FILE: &str = "util-backend-x86_64-pc-windows-msvc.exe";

const ALLOWED_RUNTIME_KEYS: &[&str] = &[
    "WATTTIME_USERNAME",
    "WATTTIME_PASSWORD",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_REGION",
    "S3_BUCKET_NAME",
    "UTIL_PYTHON_BIN",
];

fn main() {
    tauri::Builder::default()
        .setup(|app| {
            let handle = app.app_handle();
            let log_dir = handle.path().app_local_data_dir().ok().map(|dir| dir.join("logs"));
            if let Err(error) = start_backend(handle, log_dir.as_deref()) {
                log_wrapper(log_dir.as_deref(), &format!("Backend startup failed: {error}"));
            }
            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("failed to build Util desktop app")
        .run(|_, _| {});
}

fn start_backend(app: &AppHandle, log_dir: Option<&Path>) -> AppResult<()> {
    let runtime_env = load_runtime_env(app)?;
    let backend_binary = resolve_backend_binary(app)?;
    let backend_dir = backend_binary
        .parent()
        .ok_or_else(|| format!("Backend binary has no parent directory: {}", backend_binary.display()))?;

    let mut command = Command::new(&backend_binary);
    command.current_dir(backend_dir).envs(runtime_env);
    if let Some(dir) = log_dir {
        if let Ok(stdout) = open_log(dir, "backend.stdout.log") {
            command.stdout(Stdio::from(stdout));
        }
        if let Ok(stderr) = open_log(dir, "backend.stderr.log") {
            command.stderr(Stdio::from(stderr));
        }
    }

    log_wrapper(log_dir, &format!("Starting backend at {}", backend_binary.display()));
    let spawn_started_at = Instant::now();
    let child = command.spawn()?;
    log_wrapper(log_dir, &format!(
        "Started backend pid={} spawn_ms={:.1}",
        child.id(), spawn_started_at.elapsed().as_secs_f64() * 1000.0
    ));

    Ok(())
}

fn resolve_backend_binary(app: &AppHandle) -> AppResult<PathBuf> {
    let mut checked_paths: Vec<PathBuf> = Vec::new();

    if let Ok(current_exe) = std::env::current_exe() {
        if let Some(exe_dir) = current_exe.parent() {
            // NSIS strips the build target suffix and installs the sidecar beside Util.
            add_backend_candidates(&mut checked_paths, exe_dir);
            add_backend_candidates(&mut checked_paths, &exe_dir.join("binaries"));
        }
    }

    if let Ok(resource_dir) = app.path().resource_dir() {
        add_backend_candidates(&mut checked_paths, &resource_dir);
        add_backend_candidates(&mut checked_paths, &resource_dir.join("binaries"));
    }

    if let Ok(app_local_data_dir) = app.path().app_local_data_dir() {
        add_backend_candidates(&mut checked_paths, &app_local_data_dir.join("binaries"));
    }

    if cfg!(debug_assertions) {
        let source_binaries = Path::new(env!("CARGO_MANIFEST_DIR")).join("binaries");
        add_backend_candidates(&mut checked_paths, &source_binaries);
    }

    for candidate in &checked_paths {
        if candidate.is_file() {
            return Ok(candidate.clone());
        }
    }

    let checked = checked_paths
        .iter()
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>()
        .join("\n - ");

    Err(format!(
        "Bundled backend executable was not found. Checked paths:\n - {}",
        checked
    )
    .into())
}

fn add_backend_candidates(checked_paths: &mut Vec<PathBuf>, dir: &Path) {
    for filename in [BACKEND_SIDECAR_FILE, BACKEND_BUILD_FILE] {
        let candidate = dir.join(filename);
        if !checked_paths.contains(&candidate) {
            checked_paths.push(candidate);
        }
    }
}

fn open_log(log_dir: &Path, name: &str) -> std::io::Result<File> {
    fs::create_dir_all(&log_dir)?;
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_dir.join(name))
}

fn log_wrapper(log_dir: Option<&Path>, message: &str) {
    eprintln!("{message}");
    if let Some(dir) = log_dir {
        if let Ok(mut log) = open_log(dir, "desktop-wrapper.log") {
            let _ = writeln!(log, "{message}");
        }
    }
}

fn load_runtime_env(app: &AppHandle) -> AppResult<HashMap<String, String>> {
    let runtime_env_path = resolve_runtime_env_path(app)?;
    if !runtime_env_path.exists() {
        return Ok(HashMap::new());
    }

    let file = File::open(runtime_env_path)?;
    let reader = BufReader::new(file);
    let mut values = HashMap::new();

    for line in reader.lines() {
        let line = line?;
        let trimmed = line.trim();

        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }

        let Some((raw_key, raw_value)) = trimmed.split_once('=') else {
            continue;
        };

        let key = raw_key.trim();
        if !ALLOWED_RUNTIME_KEYS.contains(&key) {
            continue;
        }

        let value = raw_value.trim().trim_matches('"').trim_matches('\'');
        values.insert(key.to_string(), value.to_string());
    }

    Ok(values)
}

fn resolve_runtime_env_path(app: &AppHandle) -> AppResult<PathBuf> {
    if let Ok(override_path) = std::env::var("UTIL_RUNTIME_ENV_FILE") {
        let path = PathBuf::from(override_path);
        if path.is_absolute() {
            return Ok(path);
        }

        return Ok(std::env::current_dir()?.join(path));
    }

    let config_dir = app.path().app_config_dir()?;
    Ok(config_dir.join(RUNTIME_ENV_FILE_NAME))
}
