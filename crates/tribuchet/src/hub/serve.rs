//! Hub bootstrap: sockets, TLS, auth configuration and server startup.

use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs as unix_fs;
#[cfg(target_os = "macos")]
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use nix::unistd::Group;
use rustix::fs::Mode;
use rustix::process::umask;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};

use super::admin::AdminSvc;
use super::chunkcache::ChunkCache;
use super::known::Known;
use super::lost::Lost;
use super::metrics;
use super::runs::Runs;
use super::state::HubState;
use super::submit::AttachSvc;
use super::{PeerAuth, Pending, WorkerSvc};
use crate::config::{Auth, HubConfig, default_chunk_cache_dir, default_record};
use crate::errors::{Result, chain, err_ctx, err_msg};
use crate::fsutil::io_ctx;
use crate::proto::worker_hub_server::WorkerHubServer;
use crate::proto::{MAX_MSG_SIZE, attach_hub_server, hub_admin_server};
use crate::{chunkio, rt, sd};

/// Bind the attach socket ourselves (no socket activation).
///
/// attach runs as a nix build user: restrict the socket to that group
/// (anyone who can reach it can have store paths packed and shipped).
/// Resolve the group *before* binding and bind with a tight umask so
/// the socket is never connectable by others, not even briefly.
fn bind_attach_socket(socket: &Path) -> Result<tokio::net::UnixListener> {
    if let Some(parent) = socket.parent() {
        fs::create_dir_all(parent).map_err(io_ctx("creating", parent))?;
    }
    // Refuse to replace the socket of a live hub: unlinking it would
    // leave all new attaches with ECONNREFUSED while the old hub runs.
    if UnixStream::connect(socket).is_ok() {
        return Err(err_msg(format!(
            "another hub is already serving {}",
            socket.display()
        )));
    }
    let _ = fs::remove_file(socket);
    let Ok(Some(group)) = Group::from_name("nixbld") else {
        return Err(err_msg(
            "group nixbld not found; refusing to serve a hub socket without a group to restrict it to",
        ));
    };
    let old_umask = umask(Mode::from_bits_truncate(0o117));
    let uds = tokio::net::UnixListener::bind(socket);
    umask(old_umask);
    let uds = uds?;
    {
        unix_fs::chown(socket, None, Some(group.gid.as_raw()))
            .map_err(io_ctx("chowning", socket))?;
        fs::set_permissions(socket, fs::Permissions::from_mode(0o660))
            .map_err(io_ctx("setting permissions on", socket))?;
    }
    Ok(uds)
}

/// Verify that a launchd-bound attach socket sits in a directory only
/// the nixbld group can reach. launchd's `Sockets` dictionary has a
/// mode key but no group key and the rootless hub cannot chown the
/// root-owned socket, so the parent directory carries the restriction
/// bind_attach_socket() puts on the socket itself.
#[cfg(target_os = "macos")]
fn check_attach_socket_dir(socket: &Path) -> Result<()> {
    let Some(group) = Group::from_name("nixbld").map_err(err_ctx("looking up group nixbld"))?
    else {
        return Err(err_msg(
            "group nixbld not found; refusing to serve a hub socket without a group to restrict it to",
        ));
    };
    let dir = socket
        .parent()
        .ok_or_else(|| err_msg("attach socket has no parent"))?;
    let meta = fs::metadata(dir).map_err(io_ctx("inspecting", dir))?;
    if meta.gid() != group.gid.as_raw() || meta.mode() & 0o007 != 0 {
        return Err(err_msg(format!(
            "{} must be group nixbld with no access for others to restrict the attach socket",
            dir.display()
        )));
    }
    Ok(())
}

fn configure_auth(
    cfg: &HubConfig,
    config_dir: &Path,
) -> Result<(Option<ServerTlsConfig>, PeerAuth)> {
    Ok(match cfg.auth {
        Auth::Mtls => {
            let ca_dir = config_dir.join("ca");
            let identity = Identity::from_pem(
                fs::read(ca_dir.join("hub.crt")).map_err(err_ctx("reading hub.crt"))?,
                fs::read(ca_dir.join("hub.key")).map_err(err_ctx("reading hub.key"))?,
            );
            let ca = Certificate::from_pem(
                fs::read(ca_dir.join("ca.crt")).map_err(err_ctx("reading ca.crt"))?,
            );
            (
                Some(ServerTlsConfig::new().identity(identity).client_ca_root(ca)),
                PeerAuth::Mtls,
            )
        }
        Auth::Tailscale => {
            tracing::info!(
                socket = %cfg.tailscale_socket.display(),
                allowed_tags = ?cfg.tailscale_allowed_tags,
                "tailscale auth: TLS disabled, identity via tailscaled whois"
            );
            (
                None,
                PeerAuth::Tailscale {
                    socket: cfg.tailscale_socket.clone(),
                    allowed_tags: cfg.tailscale_allowed_tags.clone(),
                },
            )
        }
    })
}

/// How often the hub, folding its build record, asks systemd for more
/// start time (sd::extending_start).
const EXTEND_EVERY: Duration = Duration::from_secs(10);

pub fn run(cfg: HubConfig) -> Result<()> {
    let rt = rt::runtime("trib-hub").map_err(err_ctx("creating the tokio runtime"))?;
    rt.block_on(run_async(cfg))
}

/// The hub's state as `cfg` sets it, its nix.conf fragment listing the
/// known workers before any connects (/run is emptied by a reboot). The
/// known workers are kept beside the record at `record`, and its runs are
/// numbered past every run a hub before it numbered, the epoch kept there
/// too: all are the hub's state.
fn open_state(cfg: &HubConfig, chunks: Arc<ChunkCache>, record: &Path) -> Arc<HubState> {
    let grace = Duration::from_secs(cfg.worker_grace_secs);
    let mut state = HubState::new(grace, cfg.nix_config.clone(), chunks);
    state.farm = (cfg.nix_config.as_ref())
        .and_then(|n| Some((n.farm_path.clone()?, n.oversubscribe_percent)))
        .map(|(path, percent)| HubState::farm_writer(path, percent));
    state.runs = Runs::open(&record.with_file_name("run-epoch"));
    state.known = Known::open(&record.with_file_name("known-workers"));
    state.lost = Lost::open(&record.with_file_name("lost-keys"));
    let state = Arc::new(state);
    state.regen_nix_config();
    state
}

async fn run_async(cfg: HubConfig) -> Result<()> {
    let socket = cfg.socket.as_path();
    let listen = cfg.listen.as_str();
    let config_dir = cfg.config_dir.as_path();
    let chunks = open_chunk_cache(&cfg)?;

    let record = cfg.placement.record.clone().unwrap_or_else(default_record);
    let state = open_state(&cfg, chunks, &record);
    // What the hub learned is the build record's fold, before it serves:
    // a long one may outlast the start timeout, so extend it while it
    // progresses.
    let opening = state.clone();
    let open = tokio::task::spawn_blocking(move || opening.record.open(&record, &opening.used));
    sd::extending_start(open, &state.record.progress, EXTEND_EVERY)
        .await
        .map_err(err_ctx("opening the build record"))?;

    let (tls, peer_auth) = configure_auth(&cfg, config_dir)?;

    // Listeners come from systemd socket activation when available
    // (they survive hub restarts; clients queue instead of getting
    // ECONNREFUSED), otherwise we bind ourselves.
    let activated = sd::activated_sockets()?;
    let tcp = match activated.tcp {
        Some(l) => tokio::net::TcpListener::from_std(l)
            .map_err(err_ctx("adopting activated TCP socket"))?,
        // Bind TCP eagerly: a second hub instance must fail here on
        // EADDRINUSE *before* it clobbers the live hub's unix socket
        // below.
        None => tokio::net::TcpListener::bind(
            listen
                .parse::<SocketAddr>()
                .map_err(err_ctx("parsing listen address"))?,
        )
        .await
        .map_err(err_ctx("binding worker listen address"))?,
    };
    let mut builder = chunkio::session_server();
    if let Some(tls) = tls {
        builder = builder.tls_config(tls)?;
    }
    let worker_server = builder
        .add_service(
            WorkerHubServer::new(WorkerSvc {
                state: state.clone(),
                auth: Arc::new(peer_auth),
                pending: Pending::default(),
            })
            .max_decoding_message_size(MAX_MSG_SIZE)
            .max_encoding_message_size(MAX_MSG_SIZE),
        )
        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(tcp));

    let uds = match activated.unix {
        // Activated socket: systemd owns the path, mode and group
        // (SocketGroup=/SocketMode= in the .socket unit). launchd has
        // no group key, so on macOS the socket's directory carries the
        // group restriction.
        Some(l) => {
            #[cfg(target_os = "macos")]
            check_attach_socket_dir(socket)?;
            tokio::net::UnixListener::from_std(l)
                .map_err(err_ctx("adopting activated unix socket"))?
        }
        None => bind_attach_socket(socket)?,
    };
    let attach_server = local_services(&state).serve_with_incoming(UnixListenerStream::new(uds));

    if let Some(metrics_addr) = cfg.metrics_listen.clone() {
        let state = state.clone();
        tokio::spawn(async move {
            if let Err(e) = metrics::serve(state, metrics_addr).await {
                let e = chain(&e);
                tracing::error!("metrics endpoint stopped: {e}");
            }
        });
    }

    tracing::info!(listen, socket = %socket.display(), "hub running");
    sd::notify_ready();
    sd::spawn_watchdog();
    let servers = async {
        tokio::try_join!(
            async { worker_server.await.map_err(err_ctx("worker gRPC server")) },
            async { attach_server.await.map_err(err_ctx("attach gRPC server")) },
        )
    };
    // No drain on SIGTERM: hub state is reconstructed by the
    // replacement instance from worker re-registration (resumable
    // build keys), attach resubmission (deterministic dedupe keys)
    // and the build record, so exiting cancels nothing. The exit
    // waits only for the record's last commit, as do the servers'
    // failure's; an activated socket listens on meanwhile.
    let res = tokio::select! {
        res = servers => res.map(|_| ()),
        () = sd::stop_requested() => {
            tracing::info!("SIGTERM: exiting, builds resume against the replacement instance");
            Ok(())
        }
    };
    state.record.stop().await;
    res
}

/// The services on the hub's local socket: attach, and the operator's.
pub(super) fn local_services(state: &Arc<HubState>) -> tonic::transport::server::Router {
    Server::builder()
        .initial_stream_window_size(Some(chunkio::H2_STREAM_WINDOW))
        .initial_connection_window_size(Some(chunkio::H2_CONNECTION_WINDOW))
        .add_service(
            attach_hub_server::AttachHubServer::new(AttachSvc {
                state: state.clone(),
            })
            .max_decoding_message_size(MAX_MSG_SIZE)
            .max_encoding_message_size(MAX_MSG_SIZE),
        )
        .add_service(hub_admin_server::HubAdminServer::new(AdminSvc {
            state: state.clone(),
        }))
}

fn open_chunk_cache(cfg: &HubConfig) -> Result<Arc<ChunkCache>> {
    let dir = cfg
        .chunk_cache_dir
        .clone()
        .unwrap_or_else(default_chunk_cache_dir);
    let cache = ChunkCache::open(dir.clone(), cfg.chunk_cache_bytes)
        .map_err(io_ctx("opening chunk cache", &dir))?;
    Ok(Arc::new(cache))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::time::Instant;

    use super::*;
    use crate::hub::state::WorkerCaps;

    /// The hub opens the known workers as it starts, and lists their
    /// systems in the nix.conf fragment before any of them connects.
    #[tokio::test]
    async fn a_starting_hub_lists_its_known_workers() {
        let dir = tempfile::tempdir().unwrap();
        let (known, path) = (
            dir.path().join("known-workers"),
            dir.path().join("nix.conf"),
        );
        let record = dir.path().join("record.sqlite");
        let caps = WorkerCaps {
            name: "w".into(),
            connected_at: Instant::now(),
            systems: [("x86_64-linux".to_owned(), [].into())].into(),
            max_jobs: 1,
        };
        Known::open(&known).join(&caps, || {});
        let set = format!("[nix-config]\npath = {path:?}\nattach-program = '/a'");
        let cfg: HubConfig = toml::from_str(&set).unwrap();
        let chunks = Arc::new(ChunkCache::open(dir.path().join("chunks"), 1 << 20).unwrap());
        let state = open_state(&cfg, chunks, &record);
        assert!(
            state
                .known
                .with_systems(|s| *s == BTreeSet::from(["x86_64-linux"]))
        );
        let (_, rendered) = state.nix_config.as_ref().unwrap();
        let listed = rendered.borrow().clone();
        assert!(listed.contains(r#""systems":["x86_64-linux"]"#), "{listed}");
    }

    /// With farm-path set, the starting hub writes its known workers as the
    /// farm, each at 0 until it connects, at the fragment's oversubscribe
    /// percent.
    #[tokio::test]
    async fn a_starting_hub_writes_its_known_workers_as_the_farm() {
        let dir = tempfile::tempdir().unwrap();
        let (record, path) = (dir.path().join("record"), dir.path().join("nix.conf"));
        let farm = dir.path().join("farm.json");
        let caps = WorkerCaps {
            name: "w".into(),
            connected_at: Instant::now(),
            systems: [("x86_64-linux".to_owned(), [].into())].into(),
            max_jobs: 1,
        };
        Known::open(&record.with_file_name("known-workers")).join(&caps, || {});
        let set = format!(
            "[nix-config]\npath = {path:?}\nattach-program = '/a'\noversubscribe-percent = 300\nfarm-path = {farm:?}"
        );
        let cfg: HubConfig = toml::from_str(&set).unwrap();
        let chunks = Arc::new(ChunkCache::open(dir.path().join("chunks"), 1 << 20).unwrap());
        let state = open_state(&cfg, chunks, &record);
        let Some((percent, rendered)) = state.farm.as_ref() else {
            panic!("the hub keeps no farm for farm-path");
        };
        assert_eq!(*percent, 300);
        let listed = rendered.borrow().clone();
        assert_eq!(
            listed,
            "{\"machines\":[{\"jobs\":0,\"systems\":{\"x86_64-linux\":[]}}]}\n"
        );
    }

    /// The hub opens the lost keys beside the known workers as it starts.
    #[test]
    fn a_starting_hub_keeps_its_lost_keys() {
        let dir = tempfile::tempdir().unwrap();
        let known = dir.path().join("known-workers");
        Lost::open(&dir.path().join("lost-keys")).mark("k");
        let cfg: HubConfig = toml::from_str("").unwrap();
        let chunks = Arc::new(ChunkCache::open(dir.path().join("chunks"), 1 << 20).unwrap());
        let state = open_state(&cfg, chunks, &known);
        assert!(state.lost.has("k"), "a lost key forgotten by a restart");
    }

    /// A hub started again on the same state numbers its runs after
    /// every run the hub before it numbered.
    #[test]
    fn a_hub_started_again_numbers_runs_past_the_last_start() {
        let dir = tempfile::tempdir().unwrap();
        let record = dir.path().join("record.sqlite");
        let cfg: HubConfig = toml::from_str("").unwrap();
        let mut epochs = Vec::new();
        for n in 0..2 {
            let chunks = ChunkCache::open(dir.path().join(format!("chunks{n}")), 1 << 20);
            let state = open_state(&cfg, Arc::new(chunks.unwrap()), &record);
            epochs.push(state.runs.next().epoch);
        }
        assert!(epochs[1] > epochs[0], "epochs {epochs:?}");
    }
}
