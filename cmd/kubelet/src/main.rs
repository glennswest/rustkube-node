//! kubelet — Kubernetes node agent: registers the node, runs the pod lifecycle
//! against a container runtime, and reports status/heartbeats.
//!
//! The runtime is `--runtime`: `stormpump` (the default, and what stormcos
//! runs: PID 1's engine over its ring, plus stormvm VMIs and snapshots) or
//! `cri` (an external CRI v1 runtime). `native` (libcontainer) and `vm` (the
//! legacy microVM path) are retired (#442, #13). What is implemented and what is not is in the repo's
//! `docs/status.md`; every flag and default is in `docs/configuration.md`.

use clap::Parser;
use kubelet::{
    detect_cri_socket, CriGrpcClient, Kubelet, KubeletConfig,
};
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "kubelet", about = "Kubernetes node agent (Rust)")]
struct Cli {
    /// API server URL to register with. Given (flag or env), it wins over a
    /// kubeconfig's server; otherwise the kubeconfig's, else
    /// http://127.0.0.1:6443 (#113).
    #[arg(long, env = "APISERVER_URL")]
    apiserver: Option<String>,

    /// Node name (defaults to hostname).
    #[arg(long, env = "NODE_NAME")]
    node_name: Option<String>,

    /// Pod CIDR for this node, written to the Node's spec.podCIDR.
    #[arg(long, env = "POD_CIDR")]
    pod_cidr: Option<String>,

    /// Extra labels to register this node with: `key=value,key=value`.
    #[arg(long = "node-labels", env = "NODE_LABELS", default_value = "")]
    node_labels: String,

    /// Annotations to register this node with: `key=value,key=value`.
    ///
    /// Not an upstream kubelet flag. It is here because a node's placement
    /// facts — rack, shelf, failure domain — have to reach the API from
    /// somewhere, and the node is the only thing that knows them at boot.
    #[arg(long = "node-annotations", env = "NODE_ANNOTATIONS", default_value = "")]
    node_annotations: String,

    /// Taints to register this node with: `key=value:Effect` or `key:Effect`.
    ///
    /// Applied only when the Node object is created. This is how a node keeps
    /// workloads off itself until something makes it usable — a node with no
    /// pod network is Ready by every measure the kubelet can take, and pods
    /// scheduled onto it get no address.
    #[arg(long = "register-with-taints", env = "REGISTER_WITH_TAINTS", default_value = "")]
    register_with_taints: String,

    /// Static-pod manifest directory. Pods here run locally (no apiserver) —
    /// how the control plane bootstraps. Empty string disables static pods.
    #[arg(long, env = "POD_MANIFEST_PATH", default_value = "/etc/kubernetes/manifests")]
    pod_manifest_path: String,

    /// Where the registry that mints image clones lives (--runtime=stormpump).
    /// The engine's token goes with every request, as `Bearer`, over TLS or to
    /// this host only (#167, stormblock-registry#55).
    #[arg(long, default_value = "http://127.0.0.1:5100")]
    registry: String,

    /// The map from a node service (PID 1 asset) to the namespace its mirror
    /// pod and system claims live in (#418, stormcos#1020): a flat JSON
    /// object, `{"stormblock": "storm-block", …}`. Read again when it changes;
    /// absent, or an asset it does not name, is kube-system.
    #[arg(long, env = "MIRROR_NAMESPACES", default_value = kubelet::mirror_namespaces::DEFAULT_PATH)]
    mirror_namespaces: String,

    /// The CA file an https:// --registry is verified against, and nothing
    /// else is (#167), read at each new connection as --stormblock-ca is.
    /// Required with https://, unused with http://.
    #[arg(long, env = "REGISTRY_CA_FILE")]
    registry_ca: Option<String>,

    /// This node's stormblock engine API: claims, VM disks and pulled images
    /// are cloned and attached through it. Its token is read from
    /// $STORMBLOCK_API_TOKEN or $STORMBLOCK_TOKEN_FILE (default
    /// /run/stormblock/engine/api_token), as stormblock's CLI does (#66).
    #[arg(long, env = "STORMBLOCK_URL", default_value = "http://127.0.0.1:9090")]
    stormblock: String,

    /// The CA file an https:// --stormblock is verified against, and nothing
    /// else is (#312). Read at each new connection, so it may be written after
    /// the kubelet starts and renewed under it. Required with https://, unused
    /// with http://.
    #[arg(long, env = "STORMBLOCK_CA_FILE")]
    stormblock_ca: Option<String>,

    /// CRI socket path (only used with --runtime=cri).
    #[arg(long, env = "CRI_SOCKET")]
    cri_socket: Option<String>,

    /// Container runtime: stormpump (the engine's ring) or cri (external CRI).
    /// (`vm`, a node-wide microVM runtime, is retired: microVM Pods are
    /// stormvisor's, chosen per Pod by RuntimeClass, #13, #204. `native`, a
    /// libcontainer runtime that never unpacked an image, is retired too, #442.)
    #[arg(long, default_value = "stormpump", value_parser = ["stormpump", "cri"])]
    runtime: String,

    /// CNI network config directory (Cilium writes 05-cilium.conflist here).
    #[arg(long, env = "CNI_CONF_DIR", default_value = "/etc/cni/net.d")]
    cni_conf_dir: String,

    /// CNI plugin binary directory.
    #[arg(long, env = "CNI_BIN_DIR", default_value = "/opt/cni/bin")]
    cni_bin_dir: String,

    /// Run no CNI plugin (dev only). Pods do not get host networking: a
    /// pod that is not hostNetwork still gets its own network namespace, with
    /// loopback only and no address.
    #[arg(long, default_value_t = false)]
    no_cni: bool,

    /// Pod and VMI passes (starts, status checks, teardowns) run at once.
    /// Default: 16 per CPU, at least 32, at most 256.
    #[arg(long, env = "POD_WORKERS")]
    pod_workers: Option<usize>,

    /// Committed bytes allowed per byte of the stormblock data slabs: a claim
    /// is charged its full size class (#62, #108). 1.0 is no overcommit.
    #[arg(long, env = "STORAGE_OVERCOMMIT", default_value_t = 1.0)]
    storage_overcommit: f64,

    /// Percent of the stormblock data slabs kept back from claims (#62).
    #[arg(long, env = "STORAGE_RESERVE_PERCENT", default_value_t = 5.0)]
    storage_reserve_percent: f64,

    /// Percent of the stormblock data slabs written past which the node warns:
    /// a SlabFilling Event on its stormblock PVs (#62).
    #[arg(long, env = "STORAGE_ALERT_PERCENT", default_value_t = 85.0)]
    storage_alert_percent: f64,

    /// Seconds `/vmInstance` answers guest metadata from the VMI cache without
    /// word from the apiserver (a renewed node Lease or a VMI list); past it,
    /// 503 + Retry-After (#156). Default: the Lease duration. 0: unbounded.
    #[arg(long, env = "METADATA_MAX_STALENESS", default_value_t = 40)]
    metadata_max_staleness: u64,

    /// stormstorage's API, which mirrors a migrating VM's disks to the target
    /// node (#40, stormstorage#44) and holds mirrored VM disks filled from a
    /// golden (#404). Unset: VMIs are not migrated from or to this node, a
    /// VMI asking for a mirrored disk does not start here, and each says why.
    #[arg(long, env = "STORMSTORAGE_URL")]
    stormstorage: Option<String>,

    /// stormstorage's API token (its `[api] api_token`), read at each call.
    #[arg(long, env = "STORMSTORAGE_TOKEN_FILE", default_value = "/run/stormstorage/api_token")]
    stormstorage_token_file: String,

    /// The node's certificate for live migration's TLS (#40, stormvm#30):
    /// issued for serverAuth and clientAuth, with its key and the cluster CA.
    #[arg(long, env = "MIGRATION_TLS_CERT", requires_all = ["migration_tls_key", "migration_tls_ca"])]
    migration_tls_cert: Option<String>,
    #[arg(long, env = "MIGRATION_TLS_KEY")]
    migration_tls_key: Option<String>,
    #[arg(long, env = "MIGRATION_TLS_CA")]
    migration_tls_ca: Option<String>,

    /// The first port a VM arriving by live migration listens on; one more
    /// for each arriving at once, up to 64 (#40).
    #[arg(long, env = "MIGRATION_PORT", default_value_t = kubelet::vm_migration::DEFAULT_PORT)]
    migration_port: u16,

    /// A store VM backups go to (#380, stormvm#31): `name=url@node[,token=<file>]`,
    /// the store engine's URL, the node its engine serves attaches on, and
    /// its token file (none: the node's own, only right for this node's
    /// engine). Repeatable; `BACKUP_STORES` is `;`-separated. `forge` is the
    /// store a backup names when it names none.
    #[arg(long = "backup-store", env = "BACKUP_STORES", value_delimiter = ';')]
    backup_store: Vec<String>,

    /// Where a direct-kernel VM's `storm.io/kernel` and `storm.io/initrd` may
    /// be (#421): comma-separated directories. The hypervisor reads them in
    /// the node's view, so a path under none of them fails the start. Empty:
    /// no direct kernel boot.
    #[arg(long, env = "VM_KERNEL_DIRS", default_value = kubelet::vm_kernel_boot::DEFAULT_DIR)]
    vm_kernel_dirs: String,

    /// Pods this node takes: its capacity and allocatable `pods`, which the
    /// scheduler holds it to (#165). Upstream's default; stormcos sets 250.
    #[arg(long, env = "MAX_PODS", default_value_t = kubelet::node_status::DEFAULT_MAX_PODS)]
    max_pods: u32,

    /// A container's log file is rotated once it is larger than this
    /// (upstream's containerLogMaxSize), checked every 10 s (#216).
    #[arg(long, env = "CONTAINER_LOG_MAX_SIZE", default_value = "10Mi")]
    container_log_max_size: String,

    /// Files kept per container run, the live one included (upstream's
    /// containerLogMaxFiles); rotations past it are deleted, oldest first. At least 2.
    #[arg(long, env = "CONTAINER_LOG_MAX_FILES", default_value_t = kubelet::container_logs::DEFAULT_MAX_FILES)]
    container_log_max_files: usize,

    /// The most one node service's logs take on this node (#493), and never
    /// more than 75% of their volume: past it the oldest are deleted.
    #[arg(long, env = "NODE_LOG_MAX_SIZE", default_value = "40Mi")]
    node_log_max_size: String,

    /// Held back from Pods for the OS (#24): `cpu=500m,memory=1Gi,ephemeral-storage=1Gi`.
    /// Allocatable is capacity less this, `--kube-reserved` and the hard
    /// eviction line (memory 100Mi, nodefs 10%).
    #[arg(long = "system-reserved", env = "SYSTEM_RESERVED", default_value = "")]
    system_reserved: String,

    /// Held back from Pods for the node's own components (#24); as `--system-reserved`.
    #[arg(long = "kube-reserved", env = "KUBE_RESERVED", default_value = "")]
    kube_reserved: String,

    /// The runtime's cgroup driver, for a Pod's cgroup parent on `--runtime cri`
    /// (#24). The runtime's own answer (CRI RuntimeConfig) wins, as since 1.36;
    /// this is the fallback, else cgroupfs. Not used by other runtimes.
    #[arg(long = "cgroup-driver", env = "CGROUP_DRIVER", value_parser = ["systemd", "cgroupfs"])]
    cgroup_driver: Option<String>,

    /// Port for the kubelet's inbound HTTP server (/healthz, /metrics, /pods).
    #[arg(long, env = "KUBELET_PORT", default_value_t = 10250)]
    kubelet_port: u16,

    /// Cluster CA cert (PEM) to trust for an HTTPS apiserver.
    #[arg(long, env = "APISERVER_CA")]
    apiserver_ca: Option<String>,

    /// File containing a bearer token to authenticate to the apiserver.
    #[arg(long, env = "KUBELET_TOKEN_FILE")]
    token_file: Option<String>,

    /// Kubeconfig file providing apiserver URL, CA, and client cert/key or token.
    /// Explicit flags below override the matching kubeconfig values.
    #[arg(long, env = "KUBECONFIG")]
    kubeconfig: Option<String>,

    /// Client certificate (PEM) for mutual-TLS node auth (system:node:<name>).
    #[arg(long, env = "KUBELET_CLIENT_CERT")]
    client_certificate: Option<String>,

    /// Private key (PEM) for --client-certificate.
    #[arg(long, env = "KUBELET_CLIENT_KEY")]
    client_key: Option<String>,

    /// Skip apiserver certificate verification (dev only — do not use in prod).
    #[arg(long, default_value_t = false)]
    insecure_skip_tls_verify: bool,

    /// Serving certificate (PEM) for the inbound :10250 server. Self-signed if unset.
    #[arg(long, env = "KUBELET_TLS_CERT_FILE")]
    tls_cert_file: Option<String>,

    /// Serving private key (PEM) for --tls-cert-file.
    #[arg(long, env = "KUBELET_TLS_PRIVATE_KEY_FILE")]
    tls_private_key_file: Option<String>,

    /// File with a static bearer token accepted by the inbound :10250 server
    /// (e.g. for a metrics scraper). Tokens are also validated via TokenReview.
    #[arg(long, env = "KUBELET_SERVER_TOKEN_FILE")]
    server_token_file: Option<String>,

    /// Serve the inbound :10250 endpoints unauthenticated (dev only).
    #[arg(long, default_value_t = false)]
    anonymous_auth: bool,
}

/// How long a credential file named on the command line may take to appear.
const CREDENTIAL_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// How often a credential that is not there yet is looked for again. A read
/// of a missing file is one failed `open`; at 500 ms each wait added up to half
/// a second after stormcert wrote the file, and a boot waits on several in turn
/// (the client pair, then the serving pair: #262, 12.38 on pvetest1).
const CREDENTIAL_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// Read a credential file the boot may not have written yet: the apiserver CA,
/// the client pair, a token, the serving pair (#69).
///
/// Bounded, because a wait that never ends is a node that never says why it is
/// not up; and fatal at the end of it, because a credential that was named on
/// the command line and is not on disk is a misconfiguration this process
/// cannot work around. Answering "none" instead is a downgrade: a missing
/// client pair or token made this kubelet `system:anonymous` (cluster-admin on
/// sno, a stream of 403s that read as RBAC elsewhere), a missing CA a client
/// that can never verify the apiserver, a missing serving pair a self-signed
/// one.
async fn wait_for_file(flag: &str, path: &str, limit: std::time::Duration) -> anyhow::Result<Vec<u8>> {
    let started = std::time::Instant::now();
    let mut said = false;
    loop {
        match std::fs::read(path) {
            // An empty file is a write in progress, not a credential.
            Ok(b) if !b.is_empty() => {
                if said {
                    tracing::info!("{flag} {path} appeared after {:.1}s", started.elapsed().as_secs_f64());
                }
                return Ok(b);
            }
            _ => {}
        }
        if started.elapsed() >= limit {
            anyhow::bail!(
                "{flag} {path} was named but is still not readable after {}s. \
                 A credential that was asked for is never replaced by none",
                limit.as_secs()
            );
        }
        if !said {
            tracing::warn!("{flag} {path} is not there yet — waiting for it");
            said = true;
        }
        tokio::time::sleep(CREDENTIAL_POLL).await;
    }
}

/// [`wait_for_file`] for an optional flag.
/// `--container-log-max-size` / `--container-log-max-files`, refused as
/// upstream refuses them: a size that is not a positive quantity, fewer than 2
/// files (#216).
fn container_log_rotation(size: &str, files: usize) -> anyhow::Result<kubelet::container_logs::Rotation> {
    let max_size = kubelet::storage::parse_quantity(size)
        .filter(|b| *b > 0)
        .ok_or_else(|| anyhow::anyhow!("--container-log-max-size {size:?}: a positive quantity, e.g. 10Mi"))?;
    anyhow::ensure!(files >= 2, "--container-log-max-files {files}: at least 2 (the live file and one rotation)");
    Ok(kubelet::container_logs::Rotation { max_size, max_files: files })
}

/// `--node-log-max-size` (#493): a positive quantity. There is no "no limit".
fn node_log_max_size(size: &str) -> anyhow::Result<u64> {
    kubelet::storage::parse_quantity(size)
        .filter(|b| *b > 0)
        .ok_or_else(|| anyhow::anyhow!("--node-log-max-size {size:?}: a positive quantity, e.g. 40Mi"))
}

/// The engine's CA (#312): an empty value is none, and an `https://` engine
/// with none could never be reached, so that is said at start.
fn engine_ca(url: &str, ca: Option<&str>) -> anyhow::Result<Option<std::path::PathBuf>> {
    service_ca("--stormblock", url, "--stormblock-ca", "engine", ca)
}

/// The registry's CA (#167), checked as the engine's is.
fn registry_ca(url: &str, ca: Option<&str>) -> anyhow::Result<Option<std::path::PathBuf>> {
    service_ca("--registry", url, "--registry-ca", "registry", ca)
}

fn service_ca(flag: &str, url: &str, ca_flag: &str, what: &str, ca: Option<&str>) -> anyhow::Result<Option<std::path::PathBuf>> {
    let ca = ca.map(str::trim).filter(|c| !c.is_empty());
    anyhow::ensure!(
        ca.is_some() || !url.to_ascii_lowercase().starts_with("https://"),
        "{flag} {url} needs {ca_flag}: an https {what} is verified against that CA and nothing else"
    );
    Ok(ca.map(std::path::PathBuf::from))
}

async fn named(flag: &str, path: Option<&str>) -> anyhow::Result<Option<Vec<u8>>> {
    match path {
        Some(p) => Ok(Some(wait_for_file(flag, p, CREDENTIAL_WAIT).await?)),
        None => Ok(None),
    }
}

/// Both halves of a pair readable now, and a key that is the certificate's:
/// read at once, as before #291.
fn pair_ready(cert: &str, key: &str) -> bool {
    match (std::fs::read(cert), std::fs::read(key)) {
        (Ok(c), Ok(k)) => kubelet::client::ReloadingClientCert::new(&c, &k).is_ok(),
        _ => false,
    }
}

/// A pair once both files are there and the key is the certificate's (a
/// writer replaces them one at a time), within [`CREDENTIAL_WAIT`] (#291).
async fn pair_when_written(cert_flag: &str, cert: &str, key_flag: &str, key: &str) -> anyhow::Result<(Vec<u8>, Vec<u8>)> {
    let started = std::time::Instant::now();
    loop {
        let left = CREDENTIAL_WAIT.saturating_sub(started.elapsed());
        let c = wait_for_file(cert_flag, cert, left).await?;
        let k = wait_for_file(key_flag, key, CREDENTIAL_WAIT.saturating_sub(started.elapsed())).await?;
        match kubelet::client::ReloadingClientCert::new(&c, &k) {
            Ok(_) => {
                tracing::info!("{cert_flag} {cert} and {key_flag} {key} written after {} ms", started.elapsed().as_millis());
                return Ok((c, k));
            }
            Err(e) if started.elapsed() >= CREDENTIAL_WAIT => {
                anyhow::bail!("{cert_flag} {cert} / {key_flag} {key} do not load after {}s: {e}", CREDENTIAL_WAIT.as_secs())
            }
            Err(_) => tokio::time::sleep(CREDENTIAL_POLL).await,
        }
    }
}

/// A token file's contents, trimmed.
fn token_text(bytes: Vec<u8>) -> anyhow::Result<String> {
    Ok(String::from_utf8(bytes)?.trim().to_string())
}

const DEFAULT_APISERVER: &str = "http://127.0.0.1:6443";

/// The apiserver URL (#113): a given `--apiserver` / `APISERVER_URL` wins over
/// the kubeconfig's server, which wins over [`DEFAULT_APISERVER`]. Decided by
/// whether the flag was given, not by its value, so an explicit URL equal to
/// the default still overrides the kubeconfig.
fn api_server_url(given: Option<String>, kubeconfig_server: Option<String>) -> String {
    given
        .or(kubeconfig_server)
        .unwrap_or_else(|| DEFAULT_APISERVER.to_string())
}

fn main() -> anyhow::Result<()> {
    // Each startup step timed from here (#262).
    kubelet::startup::begin();
    let cli = Cli::parse();
    // One CA for every engine client (#318). stormvm's own clients (VM
    // snapshot, restore, the golden and backup calls, the console's
    // `snapshot`) read `STORMBLOCK_CA_FILE` and take no CA argument, so the
    // flag's file is put there, before the runtime starts a thread that
    // could read the environment while it changes. The flag and the variable
    // are one setting already: the flag falls back to it.
    if let Some(ca) = cli.stormblock_ca.as_deref().map(str::trim).filter(|c| !c.is_empty()) {
        std::env::set_var(ENGINE_CA_ENV, ca);
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run(cli))
}

/// What `--stormblock-ca` also reads, and what stormvm's clients read.
const ENGINE_CA_ENV: &str = "STORMBLOCK_CA_FILE";

async fn run(cli: Cli) -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    kubelet::startup::mark("logging");

    let node_name = cli
        .node_name
        .clone()
        .unwrap_or_else(kubelet::detect_node_name);
    kubelet::startup::mark("flags");
    // The first line written (#262: a stall here would be the log's).
    tracing::info!(
        "kubelet starting — node={node_name} runtime={} apiserver={}",
        cli.runtime,
        cli.apiserver.as_deref().unwrap_or("(kubeconfig, else the default)")
    );
    kubelet::startup::mark("hello");

    // Standard CNI: Cilium is the expected default plugin; anything
    // spec-compliant in the conf dir works.
    //
    // Both runtimes (`stormpump`, `cri`) do their own networking until a CNI
    // network is configured, and then CNI is used, because someone installed a
    // plugin and means it: Cilium *is* a CNI plugin and something has to
    // invoke it. Without the fallback the kubelet gated sandbox creation on a
    // CNI config it would never use, and an empty /etc/cni/net.d made every
    // pod fail as `No such file or directory`, an ENOENT that points at the
    // image, the volume or the log path, none of which are the cause.
    //
    // **The runtime re-checks per pod; this is not a one-time look.** Cilium
    // writes its conflist when its agent comes up, minutes after this line
    // runs. The answer here used to be permanent for the life of the process,
    // and every pod got an empty namespace while a healthy Cilium sat beside
    // it. `CniInvoker` reloads its config on every call, so the invoker is
    // given to the runtime whether or not a network is configured yet.
    let cni_invoker = if cli.no_cni {
        tracing::warn!("CNI disabled (--no-cni) — pods get an isolated namespace with loopback only and no address");
        None
    } else {
        let invoker = cni::CniInvoker::new(
            cli.cni_conf_dir.clone(),
            vec![std::path::PathBuf::from(&cli.cni_bin_dir)],
        );
        match invoker.network_ready() {
            Ok(name) => tracing::info!("CNI network '{name}' configured ({})", cli.cni_conf_dir),
            Err(_) => tracing::info!(
                "no CNI network in {} yet; the {} runtime will use its own networking until \
                 one appears",
                cli.cni_conf_dir,
                cli.runtime
            ),
        }
        Some(invoker)
    };

    // The ring, when there is one. A VM is a workload in a machine domain and
    // only the engine starts one, so every other runtime leaves this None and
    // the kubelet simply does not reconcile VMs.
    kubelet::startup::mark("cni");
    let mut engine_ring: Option<std::sync::Arc<kubelet::stormpump_ring::RingClient>> = None;
    // The node's stormblock engine, with its token (#66): one client, shared
    // by claims, VM disks and image pulls. The token may not exist yet (the
    // engine mints it at start), and the client keeps looking for it.
    let engine_ca = engine_ca(&cli.stormblock, cli.stormblock_ca.as_deref())?;
    let engine = kubelet::engine::EngineClient::from_env_with_ca(&cli.stormblock, engine_ca.as_deref());
    let registry_ca = registry_ca(&cli.registry, cli.registry_ca.as_deref())?;
    kubelet::mirror_namespaces::set_path(&cli.mirror_namespaces);
    tracing::info!("stormblock engine: {engine:?}");
    kubelet::startup::mark("engine");

    let (runtime, images, migration): (
        Arc<dyn kubelet::cri::RuntimeService>,
        Arc<dyn kubelet::cri::ImageService>,
        Arc<dyn kubelet::cri::MigrationService>,
    ) = match cli.runtime.as_str() {
        "stormpump" => {
            // The engine's ring, not a socket protocol. See
            // kubelet::stormpump_runtime for why there is no shim.
            let socket = cli
                .cri_socket
                .clone()
                .unwrap_or_else(|| kubelet::stormpump_runtime::DEFAULT_SOCKET.to_string());
            match kubelet::stormpump_runtime::StormpumpRuntime::connect(&socket) {
                Ok(rt) => {
                    tracing::info!("kubelet using stormpump runtime (ring at {socket})");
                    // The runtime asks per pod whether a network exists, so it
                    // is given the invoker even when none is configured yet.
                    // The images found and the containers created share each
                    // image's config (#98).
                    let configs = Arc::new(kubelet::image_config::ImageConfigs::default());
                    // Each container's own root is cloned from its image's
                    // golden through the node's engine (#104).
                    let roots = Arc::new(kubelet::container_roots::Roots::new(engine.clone(), node_name.clone()));
                    let rt = Arc::new(
                        rt.with_cni(cni_invoker)
                            // What an earlier kubelet of this boot started is
                            // taken back, not started again (#334).
                            .with_state(kubelet::stormpump_runtime::STATE_FILE)
                            .with_image_configs(configs.clone())
                            .with_roots(roots.clone())
                            // Each workload's identity for cadvisor (#84).
                            .with_identities(kubelet::workload_identity::Publisher::default()),
                    );
                    engine_ring = rt.ring_client();
                    // The records written after every change (#334).
                    tokio::spawn(rt.clone().keep_state());
                    // What ended while no kubelet listened (#334), before
                    // anything is listed.
                    rt.adopt().await;
                    // Roots a kubelet that died mid-create or mid-removal left.
                    {
                        let rt = rt.clone();
                        tokio::spawn(async move { rt.sweep_roots().await });
                    }
                    // The Pod groups' weights (#57): `pods` as the node's
                    // CPUs, `besteffort` the floor.
                    {
                        let rt = rt.clone();
                        let cpus = std::thread::available_parallelism().map(|n| n.get() as u32).unwrap_or(1);
                        tokio::spawn(async move { rt.size_pod_groups(cpus).await });
                    }
                    // A pull only finds the image's golden (#104).
                    let img = Arc::new(
                        kubelet::stormpump_runtime::StormpumpImages::new(
                            cli.registry.clone(),
                        )
                        // TLS from the node CA and the engine's token (#167).
                        .with_tls(registry_ca.as_deref(), kubelet::engine::TokenSource::from_env())
                        .with_image_configs(configs)
                        // Goldens carried and not mounted are found there (#294).
                        .with_roots(roots),
                    );
                    // stormpump pods move by evacuation (#442).
                    let mig = Arc::new(kubelet::cri::EvacuateOnly::new("stormpump"))
                        as Arc<dyn kubelet::cri::MigrationService>;
                    (rt as _, img as _, mig)
                }
                Err(e) => {
                    // Refused rather than fallen back from. A kubelet that
                    // silently runs a different runtime than it was told to
                    // is a node whose pods are not where anyone thinks.
                    tracing::error!("cannot use the stormpump runtime: {e}");
                    std::process::exit(1);
                }
            }
        }
        _ => {
            // `--runtime`'s value_parser admits only stormpump and cri.
            let socket = cli.cri_socket.clone().unwrap_or_else(detect_cri_socket);
            tracing::info!("kubelet using CRI runtime via gRPC ({})", socket);
            let rt = Arc::new(CriGrpcClient::new(&socket));
            // Each sandbox's cgroup parent in the runtime's spelling (#24).
            rt.resolve_cgroup_driver(cli.cgroup_driver.as_deref().and_then(kubelet::cgroups::CgroupDriver::parse))
                .await;
            let mig = rt.clone() as Arc<dyn kubelet::cri::MigrationService>;
            (rt.clone() as _, rt as _, mig)
        }
    };

    kubelet::startup::mark("runtime");
    // A kubeconfig supplies defaults for the apiserver URL, CA, client cert/key,
    // and token; explicit --* flags override the matching kubeconfig field.
    // Written by the same boot as the credentials it names: waited for too.
    named("--kubeconfig", cli.kubeconfig.as_deref()).await?;
    let kubeconfig = match cli.kubeconfig.as_deref() {
        Some(p) => match kubelet::kubeconfig::load(p) {
            Ok(kc) => {
                tracing::info!("loaded kubeconfig {p}");
                Some(kc)
            }
            Err(e) => anyhow::bail!("kubeconfig {p}: {e}"),
        },
        None => None,
    };

    // A trust anchor that was asked for and is not there **yet**.
    //
    // A best-effort read answered `None` for a missing file, and `None` here
    // means "no CA", so an explicitly configured anchor that had not been
    // written yet turned into a client that trusts only the public roots and
    // can therefore never verify this cluster's apiserver. Nothing rebuilds
    // that client, so the node retried registration every thirty seconds for
    // the life of the boot:
    //
    //   WARN kubelet: Node registration failed (error sending request for url
    //        (https://192.168.30.2:6443/api/v1/nodes)); retrying in 30s
    //
    // and nothing ever scheduled, because the apiserver had no node. On the
    // machine this was found on the margin was two seconds — the kubelet
    // started at 20:25:01.81 and `stormcert-init` wrote `ca.crt` at 20:25:03 —
    // and both are started by the same boot, so the order is not something
    // either one controls.
    //
    // The message made it worse: `reqwest` reports a TLS trust failure as
    // "error sending request for url", naming neither TLS nor the
    // certificate, so it reads exactly like the network being down. `curl`
    // with the same CA, the same URL and the same network namespace answered
    // HTTP 200 the whole time.
    //
    // So an anchor that was named is waited for, briefly, and its continued
    // absence is fatal rather than silent. A path that was given and cannot
    // be read is a misconfiguration; only the delay is transient. The same
    // holds for every credential named below (#69): a missing client pair or
    // token was skipped, and the kubelet ran as `system:anonymous`.
    let apiserver_ca = named("--apiserver-ca", cli.apiserver_ca.as_deref())
        .await?
        .or_else(|| kubeconfig.as_ref().and_then(|k| k.ca_pem.clone()));
    // The client pair is not waited for here when the client can be built
    // without it (#291): stormcert writes it seconds into a first boot, and
    // the static pods (etcd, the apiserver) waited behind it. The client then
    // makes no connection until the pair is given (never anonymous, #69), and
    // a pair still missing after the same 60 s is as fatal as before.
    let insecure = cli.insecure_skip_tls_verify || kubeconfig.as_ref().is_some_and(|k| k.insecure_skip_tls_verify);
    let client_later = match (cli.client_certificate.as_deref(), cli.client_key.as_deref()) {
        (Some(c), Some(k)) if apiserver_ca.is_some() && !insecure && !pair_ready(c, k) => Some((c.to_string(), k.to_string())),
        _ => None,
    };
    let (client_cert, client_key) = if client_later.is_some() {
        (None, None)
    } else {
        (
            named("--client-certificate", cli.client_certificate.as_deref())
                .await?
                .or_else(|| kubeconfig.as_ref().and_then(|k| k.client_cert_pem.clone())),
            named("--client-key", cli.client_key.as_deref())
                .await?
                .or_else(|| kubeconfig.as_ref().and_then(|k| k.client_key_pem.clone())),
        )
    };
    let bearer_token = match named("--token-file", cli.token_file.as_deref()).await? {
        Some(b) => Some(token_text(b)?),
        None => kubeconfig.as_ref().and_then(|k| k.token.clone()),
    };

    // Explicit --apiserver wins over kubeconfig's server, which wins over the default.
    let api_server_url = api_server_url(
        cli.apiserver.clone(),
        kubeconfig.as_ref().and_then(|k| k.server.clone()),
    );
    let insecure_skip_tls_verify = cli.insecure_skip_tls_verify
        || kubeconfig
            .as_ref()
            .map(|k| k.insecure_skip_tls_verify)
            .unwrap_or(false);

    // Inbound :10250 server TLS + auth (rustkube-node#9).
    // Named serving files too (#69): a missing pair silently became a
    // self-signed one, a missing token no static token.
    // The serving pair too (#291): `:10250` starts when it is written.
    let serving_later = match (cli.tls_cert_file.as_deref(), cli.tls_private_key_file.as_deref()) {
        (Some(c), Some(k)) if !pair_ready(c, k) => Some((c.to_string(), k.to_string())),
        _ => None,
    };
    let (serving_cert, serving_key, serving_tx, serving_rx) = if serving_later.is_some() {
        let (tx, rx) = tokio::sync::watch::channel(None);
        (None, None, Some(tx), Some(rx))
    } else {
        (
            named("--tls-cert-file", cli.tls_cert_file.as_deref()).await?,
            named("--tls-private-key-file", cli.tls_private_key_file.as_deref()).await?,
            None,
            None,
        )
    };
    let server_auth_token = match named("--server-token-file", cli.server_token_file.as_deref()).await? {
        Some(b) => Some(token_text(b)?),
        None => None,
    };

    // Unparseable reservations stop the kubelet (#24): a node that reports
    // more allocatable than it was told to keep is overcommitted by surprise.
    let reserved = {
        let parse = |flag: &str, v: &str| {
            kubelet::node_status::Reserved::parse(v).map_err(|e| anyhow::anyhow!("{flag}: {e}"))
        };
        parse("--system-reserved", &cli.system_reserved)?.plus(&parse("--kube-reserved", &cli.kube_reserved)?)
    };
    let container_log = container_log_rotation(&cli.container_log_max_size, cli.container_log_max_files)?;
    let node_log_max_size = node_log_max_size(&cli.node_log_max_size)?;
    let backup_stores = cli
        .backup_store
        .iter()
        .filter(|s| !s.trim().is_empty())
        .map(|s| kubelet::vm_backup::parse_store(s).map_err(|e| anyhow::anyhow!("--backup-store {e}")))
        .collect::<anyhow::Result<Vec<_>>>()?;
    if cli.runtime != "cri" {
        if let Some(d) = &cli.cgroup_driver {
            tracing::info!("--cgroup-driver={d} is not used by --runtime {} (only a CRI runtime takes a cgroup parent)", cli.runtime);
        }
    }

    let config = KubeletConfig {
        node_name,
        api_server_url,
        pod_cidr: cli.pod_cidr,
        node_labels: kubelet::node_status::parse_key_values(&cli.node_labels),
        node_annotations: kubelet::node_status::parse_key_values(&cli.node_annotations),
        register_with_taints: kubelet::node_status::parse_taints(&cli.register_with_taints),
        pod_manifest_path: if cli.pod_manifest_path.is_empty() {
            None
        } else {
            Some(std::path::PathBuf::from(&cli.pod_manifest_path))
        },
        kubelet_port: cli.kubelet_port,
        max_pods: cli.max_pods,
        reserved,
        apiserver_ca,
        bearer_token,
        client_cert,
        client_key,
        insecure_skip_tls_verify,
        client_pair_later: client_later.is_some(),
        serving_pair_later: serving_rx,
        serving_cert,
        serving_key,
        serving_cert_path: cli.tls_cert_file.as_ref().map(std::path::PathBuf::from),
        client_cert_path: cli.client_certificate.as_ref().map(std::path::PathBuf::from),
        client_key_path: cli.client_key.as_ref().map(std::path::PathBuf::from),
        serving_key_path: cli.tls_private_key_file.as_ref().map(std::path::PathBuf::from),
        server_auth_token,
        anonymous_auth: cli.anonymous_auth,
        cni_conf_dir: (!cli.no_cni).then(|| std::path::PathBuf::from(&cli.cni_conf_dir)),
        engine: engine.clone(),
        pod_workers: cli.pod_workers.unwrap_or_else(kubelet::workload::default_workers).max(1),
        storage: kubelet::capacity::Policy {
            overcommit: cli.storage_overcommit,
            reserve_percent: cli.storage_reserve_percent,
            alert_percent: cli.storage_alert_percent,
        },
        metadata_max_staleness: std::time::Duration::from_secs(cli.metadata_max_staleness),
        container_log,
        node_log_max_size,
        migration: kubelet::vm_migration::Config {
            stormstorage: cli.stormstorage.as_deref().map(|url| {
                kubelet::engine::EngineClient::new(url, kubelet::engine::TokenSource::files([&cli.stormstorage_token_file]))
            }),
            tls: match (&cli.migration_tls_cert, &cli.migration_tls_key, &cli.migration_tls_ca) {
                (Some(cert), Some(key), Some(ca)) => {
                    Some(kubelet::vm_migration::TlsFiles { ca: ca.clone(), cert: cert.clone(), key: key.clone() })
                }
                _ => None,
            },
            port: cli.migration_port,
            node_ip: String::new(),
        },
        backup_stores,
        vm_kernel_dirs: kubelet::vm_kernel_boot::parse_dirs(&cli.vm_kernel_dirs),
        ..Default::default()
    };
    kubelet::startup::mark("credentials");
    let mut kubelet = Kubelet::new(config, runtime, images, migration)?;
    if let Some(ring) = engine_ring {
        // The same connection the containers are started on, deliberately: a
        // workload belongs to the client that started it, so a second ring
        // would mean a second thing whose death is a VM's death.
        // The VM manager's own invoker on the same directories (#88): a VMI
        // on the pod network gets its sandbox from the same plugins.
        let vm_cni = (!cli.no_cni).then(|| {
            cni::CniInvoker::new(cli.cni_conf_dir.clone(), vec![std::path::PathBuf::from(&cli.cni_bin_dir)])
        });
        kubelet = kubelet.with_engine(ring, vm_cni);
    }
    // The pairs not written yet (#291), given as they are; one still missing
    // after the wait ends the kubelet, naming it, as a missing file always has.
    if let Some((cert, key)) = client_later {
        let resolver = kubelet.client_cert_resolver();
        tokio::spawn(async move {
            match pair_when_written("--client-certificate", &cert, "--client-key", &key).await {
                Ok((c, k)) => match resolver.map(|r| r.replace(&c, &k)) {
                    Some(Ok(_)) => tracing::info!("apiserver client certificate {cert} arrived; connecting"),
                    other => {
                        tracing::error!("the client pair {cert} could not be given to the apiserver client: {other:?}");
                        std::process::exit(1);
                    }
                },
                Err(e) => {
                    tracing::error!("{e}");
                    std::process::exit(1);
                }
            }
        });
    }
    if let (Some((cert, key)), Some(tx)) = (serving_later, serving_tx) {
        tokio::spawn(async move {
            match pair_when_written("--tls-cert-file", &cert, "--tls-private-key-file", &key).await {
                Ok(pair) => {
                    let _ = tx.send(Some(pair));
                }
                Err(e) => {
                    tracing::error!("{e}");
                    std::process::exit(1);
                }
            }
        });
    }
    kubelet::startup::mark("kubelet");
    if let Err(e) = kubelet.run().await {
        anyhow::bail!("kubelet failed: {e}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn an_https_engine_needs_its_ca_and_a_plain_one_does_not() {
        assert!(engine_ca("https://127.0.0.1:9090", None).is_err());
        assert!(engine_ca("HTTPS://127.0.0.1:9090", Some(" ")).is_err());
        assert_eq!(
            engine_ca("https://127.0.0.1:9090", Some("/data/stormcert/ca.crt")).unwrap(),
            Some(std::path::PathBuf::from("/data/stormcert/ca.crt"))
        );
        assert_eq!(engine_ca("http://127.0.0.1:9090", None).unwrap(), None);
        // The registry's the same (#167).
        let e = registry_ca("https://127.0.0.1:5100", None).unwrap_err().to_string();
        assert!(e.contains("--registry https://127.0.0.1:5100 needs --registry-ca"), "{e}");
        assert_eq!(
            registry_ca("https://127.0.0.1:5100", Some("/data/stormcert/ca.crt")).unwrap(),
            Some(std::path::PathBuf::from("/data/stormcert/ca.crt"))
        );
        assert_eq!(registry_ca("http://127.0.0.1:5100", None).unwrap(), None);
    }

    fn scratch(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("kubelet-main-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// #113: whether `--apiserver` was given decides, not its value.
    #[test]
    fn a_given_apiserver_wins_over_the_kubeconfig_even_at_the_default() {
        let kc = || Some("https://10.0.0.5:6443".to_string());
        // Omitted: the kubeconfig's server, else the default.
        assert_eq!(api_server_url(None, kc()), "https://10.0.0.5:6443");
        assert_eq!(api_server_url(None, None), DEFAULT_APISERVER);
        // Given, not the default.
        assert_eq!(api_server_url(Some("https://api:6443".into()), kc()), "https://api:6443");
        // Given, equal to the default: still given.
        assert_eq!(api_server_url(Some(DEFAULT_APISERVER.into()), kc()), DEFAULT_APISERVER);

        // And the CLI keeps "not given" apart from "given the default".
        if std::env::var_os("APISERVER_URL").is_none() {
            assert_eq!(Cli::try_parse_from(["kubelet"]).unwrap().apiserver, None);
        }
        let given = Cli::try_parse_from(["kubelet", "--apiserver", DEFAULT_APISERVER]).unwrap();
        assert_eq!(given.apiserver.as_deref(), Some(DEFAULT_APISERVER));
    }

    #[tokio::test]
    async fn a_named_credential_written_late_is_waited_for() {
        let f = scratch("late").join("kubelet.crt");
        let g = f.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            // An empty file first: a write in progress, not the credential.
            std::fs::write(&g, b"").unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
            std::fs::write(&g, b"PEM").unwrap();
        });
        let got = wait_for_file("--client-certificate", f.to_str().unwrap(), Duration::from_secs(10)).await;
        assert_eq!(got.unwrap(), b"PEM");
    }

    /// #291: a pair is taken once both files are there and the key is the
    /// certificate's: a certificate alone, or a half-written key, is waited past.
    #[tokio::test]
    async fn a_pair_is_taken_once_both_halves_load() {
        let dir = scratch("pair");
        let (cert, key) = (dir.join("kubelet.crt"), dir.join("kubelet.key"));
        let (c, k) = kubelet::server::self_signed_cert("n1", "10.0.0.1").unwrap();
        assert!(!pair_ready(cert.to_str().unwrap(), key.to_str().unwrap()));
        let (wc, wk, want) = (cert.clone(), key.clone(), (c.clone(), k.clone()));
        tokio::spawn(async move {
            std::fs::write(&wc, &c).unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
            std::fs::write(&wk, b"-----BEGIN PRIVATE KEY-----\nhalf").unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
            std::fs::write(&wk, &k).unwrap();
        });
        let got = pair_when_written("--client-certificate", cert.to_str().unwrap(), "--client-key", key.to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(got, want);
        assert!(pair_ready(cert.to_str().unwrap(), key.to_str().unwrap()));
    }

    /// #262: read within a poll of being written, not up to half a second later.
    #[tokio::test]
    async fn a_named_credential_is_read_soon_after_it_is_written() {
        let f = scratch("soon").join("kubelet-serving.crt");
        let g = f.clone();
        let written = std::sync::Arc::new(std::sync::Mutex::new(None));
        let w = written.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            // Taken just before the write, so the reader always finds it.
            *w.lock().unwrap() = Some(std::time::Instant::now());
            std::fs::write(&g, b"PEM").unwrap();
        });
        let got = wait_for_file("--tls-cert-file", f.to_str().unwrap(), Duration::from_secs(10)).await;
        let read = std::time::Instant::now();
        assert_eq!(got.unwrap(), b"PEM");
        let late = read - written.lock().unwrap().expect("written before it was read");
        assert!(late < CREDENTIAL_POLL * 4, "read {late:?} after it was written");
    }

    #[tokio::test]
    async fn a_named_credential_that_never_appears_is_fatal_naming_the_flag() {
        let f = scratch("never").join("token");
        let e = wait_for_file("--token-file", f.to_str().unwrap(), Duration::from_millis(600))
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("--token-file") && e.contains(f.to_str().unwrap()), "{e}");
    }

    #[tokio::test]
    async fn an_unnamed_credential_is_none_at_once() {
        assert!(named("--client-key", None).await.unwrap().is_none());
    }

    #[test]
    fn a_token_file_is_trimmed() {
        assert_eq!(token_text(b"abc.def\n".to_vec()).unwrap(), "abc.def");
    }

    /// #442: the runtime defaults to stormpump, and the retired `native` (like
    /// `vm`, #13) is an unknown value, not a runtime that cannot run an image.
    #[test]
    fn runtime_defaults_to_stormpump_and_native_is_gone() {
        assert_eq!(Cli::try_parse_from(["kubelet"]).unwrap().runtime, "stormpump");
        assert_eq!(Cli::try_parse_from(["kubelet", "--runtime", "cri"]).unwrap().runtime, "cri");
        for retired in ["native", "vm"] {
            let e = Cli::try_parse_from(["kubelet", "--runtime", retired]).err().expect(retired);
            assert_eq!(e.kind(), clap::error::ErrorKind::InvalidValue, "{retired}");
        }
    }

    /// #493: the default is the module's, and a limit is not optional.
    #[test]
    fn node_log_max_size_flag() {
        let cli = Cli::try_parse_from(["kubelet"]).unwrap();
        if std::env::var_os("NODE_LOG_MAX_SIZE").is_none() {
            assert_eq!(node_log_max_size(&cli.node_log_max_size).unwrap(), kubelet::log_cap::DEFAULT_MAX_SIZE);
        }
        assert!(node_log_max_size("0").is_err());
        assert!(node_log_max_size("all").is_err());
    }

    /// #216: upstream's defaults, and what upstream refuses.
    #[test]
    fn container_log_rotation_flags() {
        let cli = Cli::try_parse_from(["kubelet"]).unwrap();
        if std::env::var_os("CONTAINER_LOG_MAX_SIZE").is_none() && std::env::var_os("CONTAINER_LOG_MAX_FILES").is_none() {
            let r = container_log_rotation(&cli.container_log_max_size, cli.container_log_max_files).unwrap();
            assert_eq!(r, kubelet::container_logs::Rotation { max_size: 10 << 20, max_files: 5 });
        }
        assert_eq!(container_log_rotation("50Mi", 3).unwrap().max_size, 50 << 20);
        assert!(container_log_rotation("0", 5).is_err());
        assert!(container_log_rotation("lots", 5).is_err());
        assert!(container_log_rotation("10Mi", 1).is_err());
    }
}
