//! Native read-only tray and bounded one-shot synchronization. Deliberately
//! passes no ProjectPort to the menu and installs no communication adapters.
use crate::{tray_loop, tray_model::TraySnapshot};
use mesh_core::project::{
    mirror::{Connection, Lookup, Mirror, Query, CHANNEL},
    Panel,
};
use mesh_platform::{local_ipc_request_sync, IpcHandler, LocalIpcServer};
use mesh_protocol::project_view::digest;
use mesh_store::project::Error;
use serde_json::{json, Value};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot, watch};

fn unavailable() -> i32 {
    eprintln!("只读副本不可用，请核对两端授权、历史和私有目录。");
    1
}
fn print(value: Value, code: i32) -> i32 {
    if value.is_null() {
        return unavailable();
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&value).unwrap_or_default()
    );
    code
}
fn lookup(mirror: &mut Mirror, query: Query) -> Value {
    match mirror.report(query) {
        Ok(Some(page)) => json!(page),
        _ => Value::Null,
    }
}
pub fn status(data: &Path, args: &[String]) -> i32 {
    let query = match args {
        [] => Query::Status {},
        [flag, token, offset] if flag == "--page" && digest(token) => {
            let Ok(offset) = offset.parse() else {
                return 2;
            };
            Query::Pending {
                token: token.clone(),
                offset,
            }
        }
        _ => return 2,
    };
    match Mirror::open(data, true) {
        Ok(mut mirror) => print(lookup(&mut mirror, query), 0),
        Err(Error::Changed) => {
            let Ok(response) = local_ipc_request_sync(
                data,
                CHANNEL,
                &json!({"version":1,"read":query}),
                Duration::from_secs(3),
            ) else {
                return unavailable();
            };
            if response["version"] != 1 {
                return unavailable();
            }
            print(response["page"].clone(), 0)
        }
        _ => unavailable(),
    }
}
fn endpoint(data: &Path) -> Option<(LocalIpcServer, mpsc::Receiver<Lookup>)> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct LocalQuery {
        version: u16,
        read: Query,
    }
    let (tx, rx) = mpsc::channel::<Lookup>(16);
    let handler: IpcHandler = Arc::new(move |raw| {
        let tx = tx.clone();
        Box::pin(async move {
            let Ok(LocalQuery { version: 1, read }) = serde_json::from_value(raw) else {
                return Value::Null;
            };
            let (send, receive) = oneshot::channel();
            if tx.try_send((read, send)).is_err() {
                return Value::Null;
            }
            match tokio::time::timeout(Duration::from_millis(2500), receive).await {
                Ok(Ok(page)) => json!({"version":1,"page":page}),
                _ => Value::Null,
            }
        })
    });
    Some((LocalIpcServer::start(data, CHANNEL, handler).ok()?, rx))
}

fn runtime() -> Option<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .ok()
}
pub fn run(data: &Path, args: &[String]) -> i32 {
    if let [flag, dir] = args {
        if flag != "--init" {
            return 2;
        }
        return match mesh_platform::project_view::create_profile(Path::new(dir)) {
            Ok(()) => {
                println!("已创建空的私有目录，尚未配对或授权。");
                0
            }
            Err(_) => {
                eprintln!("请使用尚不存在的绝对路径，并核对上级目录。");
                1
            }
        };
    }
    let once = match args {
        [] if tray_loop::project_tray_supported() => false,
        [arg] if arg == "--once" => true,
        _ => return 2,
    };
    let Ok(mut mirror) = Mirror::open(data, false) else {
        return unavailable();
    };
    let Some(rt) = runtime() else {
        return unavailable();
    };
    if once {
        let Ok(state) = rt.block_on(mirror.sync()) else {
            return unavailable();
        };
        let page = lookup(&mut mirror, Query::Status {});
        return print(page, if state == Connection::Confirmed { 0 } else { 1 });
    }
    let mut initial = TraySnapshot::empty(String::new(), "只读副本".into(), String::new());
    initial.project_only = true;
    initial.read_only_mirror = true;
    initial.project = Some(mirror.panel());
    let (tx, rx) = watch::channel(initial.clone());
    let (shutdown, mut stop) = watch::channel(false);
    let done = tray_loop::new_shutdown_done_signal();
    let signal = done.clone();
    let (actions, _) = mpsc::unbounded_channel();
    let path = data.to_owned();
    let Ok(worker) = std::thread::Builder::new()
        .name("mesh-project-reader".into())
        .spawn(move || {
            rt.block_on(async move {
                let redraw = |panel: Panel| {
                    tx.send_if_modified(|s| {
                        if s.project.as_ref() == Some(&panel) {
                            return false;
                        }
                        s.project = Some(panel);
                        true
                    });
                };
                if let Some((mut server, queries)) = endpoint(&path) {
                    tokio::select! {biased;
                        _=stop.changed()=>{},
                        _=mirror.serve(queries,redraw)=>{}
                    }
                    server.stop();
                } else {
                    redraw(Panel::notice("本机查询接口不可用，请退出并核对私有目录"));
                    let _ = stop.changed().await;
                }
            });
            tray_loop::mark_shutdown_done(&signal);
        })
    else {
        return unavailable();
    };
    tray_loop::run_main_thread_loop(true, initial, rx, actions, shutdown, done, None);
    if worker.join().is_err() {
        return unavailable();
    }
    0
}
