//! Operator-only local projects. The regular tray and isolated tray share the same controller.
use crate::{tray_loop, tray_model::TraySnapshot};
use mesh_core::{
    project::{ProjectPort, Service, Settings},
    MeshRouter,
};
use mesh_platform::{
    ensure_private_dir, load_verified_config, local_ipc_request_sync, InstanceLock,
};
use mesh_protocol::project::{valid_alias, valid_id, Query, Read, CHANNEL, PAGE, VERSION};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::{mpsc, watch};

fn parse(args: &[String]) -> Option<Settings> {
    let (folder, review_commit) = match args {
        [flag, name] if flag == "--project" => (name.clone(), None),
        [flag, name, option, sha] if flag == "--project" && option == "--review-commit" => {
            (name.clone(), Some(sha.clone()))
        }
        _ => return None,
    };
    let settings = Settings {
        folder,
        review_commit,
    };
    settings.valid().then_some(settings)
}
pub fn start(data: &Path, args: &[String], standalone: bool) -> i32 {
    start_mode(data, args, standalone, false)
}
pub fn handoff(data: &Path, args: &[String]) -> i32 {
    start_mode(data, args, true, true)
}
pub fn station(data: &Path, args: &[String]) -> i32 {
    if let [folder, flag] = args {
        if flag == "--check-codex-worker" && valid_alias(folder) {
            if load_verified_config(&data.join("config.json")).is_err() {
                return 1;
            }
            let Ok(_lock) = InstanceLock::acquire(data) else {
                return 1;
            };
            return match mesh_core::project::check_codex_worker(data, folder) {
                Ok(()) => {
                    println!("{}", json!({"subscription":true,"isolated":true,"turns":0}));
                    0
                }
                Err(reason) => {
                    eprintln!("{reason}");
                    1
                }
            };
        }
    }
    let (folder, preflight) = match args {
        [folder] if valid_alias(folder) => (folder, false),
        [folder, check] if valid_alias(folder) && check == "--check-codex" => (folder, true),
        _ => return 2,
    };
    if load_verified_config(&data.join("config.json")).is_err() {
        return 1;
    }
    let Ok(_lock) = InstanceLock::acquire(data) else {
        return 1;
    };
    match mesh_core::project::station_info(data, folder, preflight) {
        Ok(info) => {
            println!("{}", json!(info));
            0
        }
        Err(reason) => {
            eprintln!("{reason}");
            1
        }
    }
}
fn start_mode(data: &Path, args: &[String], standalone: bool, paired: bool) -> i32 {
    if !standalone
        && !args
            .iter()
            .any(|a| a.starts_with("--project") || a.starts_with("--review-commit"))
    {
        return crate::run_service(data, true, None);
    }
    let Some(settings) = parse(args) else {
        eprintln!("Expected --project FOLDER_ID [--review-commit FULL_LOWERCASE_SHA]");
        return 2;
    };
    if !tray_loop::project_tray_supported() {
        eprintln!("Project coordination requires a native desktop tray.");
        return 2;
    }
    if !standalone {
        return crate::run_service(data, true, Some(settings));
    }

    // Stand-alone trays never attach to ordinary daemon storage or client adapters.
    if ensure_private_dir(data).is_err()
        || data.join("state.sqlite").try_exists().unwrap_or(true)
        || load_verified_config(&data.join("config.json"))
            .ok()
            .is_none_or(|cfg| !cfg.allowed_folders.contains_key(&settings.folder))
    {
        eprintln!("Use a private projects-only profile with an allowed folder, or run --project.");
        return 1;
    }
    let Ok(_instance) = InstanceLock::acquire(data) else {
        eprintln!("Profile is unavailable or already in use.");
        return 1;
    };
    let mut initial = TraySnapshot::empty(String::new(), "本机项目".into(), String::new());
    initial.project_only = true;
    let (tx, rx) = watch::channel(initial.clone());
    let (shutdown, stop) = watch::channel(false);
    let done = tray_loop::new_shutdown_done_signal();
    let (actions, _) = mpsc::unbounded_channel();
    let service = if paired {
        Service::handoff(data.to_owned(), settings)
    } else {
        Service::start(data.to_owned(), settings, None)
    };
    let Some((port, thread)) = panels(service, tx, stop, done.clone()) else {
        eprintln!("Project tray unavailable.");
        return 1;
    };
    let result = port.clone();
    tray_loop::run_main_thread_loop(true, initial, rx, actions, shutdown, done, Some(port));
    if thread.join().is_err() || result.failed() {
        let panel = result.subscribe().borrow().clone();
        let reason = panel
            .rows
            .first()
            .filter(|_| panel.rows.len() == 1)
            .map_or("请检查原生托盘和私有配置", |r| r.text.as_str());
        eprintln!("项目托盘已停止。{reason}");
        return 1;
    }
    0
}

pub fn attach(
    data: &Path,
    settings: Settings,
    router: Option<Arc<MeshRouter>>,
    snapshot: watch::Sender<TraySnapshot>,
    stop: watch::Receiver<bool>,
    done: tray_loop::ShutdownDoneSignal,
) -> Option<(ProjectPort, std::thread::JoinHandle<()>)> {
    let service = Service::start(data.to_owned(), settings, router);
    panels(service, snapshot, stop, done)
}
fn panels(
    service: Service,
    snapshot: watch::Sender<TraySnapshot>,
    mut stop: watch::Receiver<bool>,
    done: tray_loop::ShutdownDoneSignal,
) -> Option<(ProjectPort, std::thread::JoinHandle<()>)> {
    let port = service.port.clone();
    let mut panels = port.subscribe();
    let thread = std::thread::Builder::new()
        .name("mesh-project-panels".into())
        .spawn(move || {
            if let Ok(rt) = tokio::runtime::Builder::new_current_thread().build() {
                rt.block_on(async {
                    loop {
                        let panel = panels.borrow_and_update().clone();
                        snapshot.send_modify(|s| s.project = Some(panel));
                        if *stop.borrow() {
                            break;
                        }
                        tokio::select! {
                            _=stop.changed()=>break,
                            changed=panels.changed()=>if changed.is_err(){break;},
                        }
                    }
                });
            }
            drop(service);
            tray_loop::mark_shutdown_done(&done);
        })
        .ok()?;
    Some((port, thread))
}

fn query(data: &Path, folder: &str, read: Read) -> Option<Value> {
    let request = Query {
        version: VERSION,
        folder: folder.into(),
        read,
    };
    let response =
        local_ipc_request_sync(data, CHANNEL, &json!(request), Duration::from_millis(1900)).ok()?;
    if response["version"] != VERSION || response["ok"] != true {
        return None;
    }
    response.get("result").cloned()
}

/// Build a consistent pending-work handback. Never mix two revisions or emit a partial export.
fn export(mut get: impl FnMut(Read) -> Option<Value>) -> Option<Value> {
    let status = get(Read::Status {})?;
    let project = status["project"]["project"].as_str()?.to_owned();
    let revision = status["project"]["revision"].as_u64()?;
    let count = usize::try_from(status["pending"].as_u64()?).ok()?;
    let mut items = vec![];
    for offset in (0..count).step_by(PAGE) {
        let page = get(Read::Pending {
            project: project.clone(),
            revision,
            offset,
        })?;
        if page["project"] != status["project"] || page["offset"] != offset {
            return None;
        }
        let part = page["items"].as_array()?;
        if part.len() != PAGE.min(count - offset) {
            return None;
        }
        items.extend(part.iter().cloned());
    }
    if get(Read::Status {})? != status {
        return None;
    }
    Some(
        json!({"version":VERSION,"status":status,"pending_review":items,"source":"local_user","accepted":false}),
    )
}

// Print only the two device pins and identifiers needed for offline setup.
// This command never installs the file, starts a listener or grants access.
fn view_template(data: &Path, folder: &str, peer: &str, epoch: u64) -> Option<Value> {
    use mesh_protocol::project_view::{Grant, SCOPE, VERSION};
    let cfg = load_verified_config(&data.join("config.json")).ok()?;
    let me = cfg.self_node_id.as_deref()?;
    let other = cfg.peers.get(peer)?.node_id.as_deref()?;
    if me.trim().is_empty() || other.trim().is_empty() || me == other {
        return None;
    }
    let state = query(data, folder, Read::Status {})?;
    if !state["handoff"].is_null() {
        return None;
    }
    let grant = Grant {
        version: VERSION,
        scope: SCOPE.into(),
        source: cfg.host,
        reader: peer.into(),
        epoch,
        project: state["project"]["project"].as_str()?.into(),
        history: state["history"].as_str()?.into(),
    };
    grant
        .valid()
        .then(|| json!({"grant":grant,"source_node":me,"reader_node":other}))
}

pub fn status(data: &Path, args: &[String]) -> i32 {
    let Some(folder) = args.first().filter(|v| valid_alias(v)) else {
        return 2;
    };
    let value = match &args[1..] {
        [] => query(data, folder, Read::Status {}),
        [flag, peer, epoch] if flag == "--view-template" => {
            let Ok(epoch) = epoch.parse::<u64>() else {
                return 2;
            };
            view_template(data, folder, peer, epoch)
        }
        [flag] if flag == "--export" => export(|read| query(data, folder, read)),
        [flag, p, op] if flag == "--receipt" && valid_id(p) && valid_id(op) => query(
            data,
            folder,
            Read::Receipt {
                project: p.clone(),
                operation: op.clone(),
            },
        ),
        _ => return 2,
    };
    if let Some(result) = value {
        println!(
            "{}",
            serde_json::to_string_pretty(&result).unwrap_or_default()
        );
        0
    } else {
        eprintln!("Project unavailable, changed, or access denied. Do not resubmit an uncertain operation.");
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn opt_in_is_exact_and_identifiers_are_never_commands() {
        assert!(parse(&[]).is_none());
        let args = |s: &str| s.split_whitespace().map(str::to_owned).collect::<Vec<_>>();
        for raw in [
            "--project ../x",
            "--project a --project b",
            "--project a --review-commit HEAD",
            "--project a --session an-existing-thread",
            "--project a --designate",
            "--project --help",
        ] {
            assert!(parse(&args(raw)).is_none());
        }
        assert!(parse(&args("--project alpha")).is_some());
        assert!(parse(&args(&format!(
            "--project alpha --review-commit {}",
            "2".repeat(40)
        )))
        .is_some());
    }
    #[test]
    fn export_is_complete_or_nothing() {
        for changed in [true, false] {
            let mut status_calls = 0;
            let result = export(|r| match r {
                Read::Status {} => {
                    status_calls += 1;
                    Some(
                        json!({"project":{"project":"a","revision":if changed && status_calls>1 {2}else{1}},"pending":18}),
                    )
                }
                Read::Pending {
                    project,
                    revision,
                    offset,
                } => Some(json!({"project":{"project":project,"revision":revision},
                    "offset":offset,"items":(offset..(offset+PAGE).min(18)).collect::<Vec<_>>()})),
                _ => None,
            });
            if changed {
                assert!(result.is_none());
            } else {
                let result = result.unwrap();
                assert_eq!(result["pending_review"].as_array().unwrap().len(), 18);
                assert_eq!(result["accepted"], false);
            }
        }
    }
}
