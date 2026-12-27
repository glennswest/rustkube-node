//! rustkube-node's test container (stormcentral `docs/test-standard.md`).
//!
//! rustkube-node is the kubelet (and kube-proxy). The suites test it from
//! outside, through the Kubernetes API only:
//!
//! - `short` (< 2 min): the node is Ready and the kubelet runs a pod, reports
//!   its exit code, serves its log and stops it on delete (`short.rs`, #61).
//! - `medium` (< 30 min): claims of the built-in `stormblock` class at every
//!   size class and at arbitrary sizes, end to end (`medium.rs`, #64), the
//!   node's own volumes as complete PV + PVC pairs (`node_volumes.rs`, #59),
//!   pod features and failure paths (`pods.rs`, #61), and a multi-container
//!   pod: init, sidecar and two app containers sharing network, IPC and
//!   volumes, with hooks, per-container status, logs, exec and restarts
//!   (`multi.rs`, #374).
//! - `csi` (< 15 min, #52): the kubelet's CSI node side against a real driver
//!   process, this image's own (`csi.rs`, `csi_driver.rs`).
//! - `multus` (< 10 min, #233): a pod's extra networks by the Multus
//!   standard, with the standard CNI plugins (`multus.rs`).
//! - `metadata` (< 5 min, #342): a host-network pod's own instance metadata
//!   from its node's kubelet by its bound ServiceAccount token (`metadata.rs`).
//! - `golden` (< 30 min, #344, on request only): the kubelet makes a sealed,
//!   de-identified golden from a running VM when a `VirtualMachineGolden`
//!   asks; a clone of it has a new machine-id (`golden.rs`). Leaves the
//!   golden on the node's engine (a test may not delete it).
//! - `pvc` (< 15 min, #379, on request only): a claim of the built-in class
//!   grown online under its pod, a `VolumeSnapshot` of it, and that snapshot
//!   restored into a larger claim (`pvc.rs`). Needs stormcos#1032's classes.
//!   And a claim of `stormblock-fast` says its clone writes to tier fast
//!   (#400; a skip without stormcos#1039's class).
//! - `realtime` (< 5 min, #430, on request only): a real-time pod on
//!   stormpump read back from the node (SCHED_FIFO 80, two whole isolated
//!   cores, memory on their NUMA nodes), and `realtime-hard` refused on a
//!   kernel without PREEMPT_RT (`realtime.rs`). Skips without an isolated set
//!   and the RuntimeClasses (stormcos#1477).
//! - `versions` (< 15 min, #86, on request; also in `medium`): an image tag selects a
//!   golden version: a pod of `nextnfs:<sha12>` not in the release runs on
//!   that version's template (fetched from a peer once), the release's tag
//!   runs the pallet again, and the version again needs no fetch
//!   (`versions.rs`).
//! - `long` (the night): waves of pods sized from the node's capacity,
//!   measuring start latency and what each wave leaves behind (`long.rs`).
//!
//! The workload pods run this same image in its workload modes, so a run
//! pulls nothing but its own image. Where the built-in class is not there (no
//! StorageClass `stormblock` of `stormblock.storm.io`), medium's storage cases
//! report one skip and long's waves carry no claims.

pub mod api;
pub mod csi;
pub mod csi_driver;
pub mod env;
pub mod golden;
pub mod k8s;
pub mod long;
pub mod medium;
pub mod metadata;
pub mod multi;
pub mod multus;
pub mod node_volumes;
pub mod pods;
pub mod pvc;
pub mod realtime;
pub mod report;
pub mod short;
pub mod versions;
pub mod workload;

use std::sync::Arc;
use std::time::Duration;

use env::Env;
use report::{Outcome, Report};

/// Run the suite `env.suite` names, recording into `r`.
pub async fn run(env: Arc<Env>, r: &mut Report) {
    let api = match api::Api::new(&env) {
        Ok(a) => a,
        Err(e) => {
            r.record("api-client", Outcome::Infra(e), 0, None);
            return;
        }
    };
    // What the runner gives as an address, and the image it does not name
    // (#97), resolved once for the whole run.
    let mut e = (*env).clone();
    match k8s::node_name(&api, &e.node).await {
        Ok(n) => e.node_name = n,
        Err(err) => {
            r.record("node", Outcome::Infra(format!("which Node is {}: {err}", e.node)), 0, None);
            return;
        }
    }
    if e.image.is_empty() {
        e.image = k8s::own_image(&e, &api).await.unwrap_or_else(|| e.standard_image());
    }
    let env = Arc::new(e);
    match env.suite.as_str() {
        "short" => short::run(env, api, r).await,
        "medium" => {
            // The pod cases need nothing but this image: they run whether or
            // not the storage class is here.
            let pod_cases = tokio::spawn(pods::run(env.clone(), api.clone()));
            match k8s::no_builtin_class(&api).await {
                Err(e) => r.record("builtin-class", Outcome::Infra(e), 0, None),
                Ok(Some(why)) => r.record("builtin-class", Outcome::Skip(why), 0, None),
                Ok(None) => {
                    Box::pin(medium::run(env, api, r, pod_cases)).await;
                    return;
                }
            };
            medium::record_pod_cases(pod_cases, r).await;
            if let Err(e) = k8s::drain(&env, &api, Duration::from_secs(5)).await {
                r.record("cleanup", Outcome::Infra(e), 0, None);
            }
        }
        "long" => Box::pin(long::run(env, api, r)).await,
        "csi" => Box::pin(csi::run(env, api, r)).await,
        "multus" => Box::pin(multus::run(env, api, r)).await,
        "metadata" => Box::pin(metadata::run(env, api, r)).await,
        "golden" => Box::pin(golden::run(env, api, r)).await,
        "mirrored" => Box::pin(golden::run_mirrored(env, api, r)).await,
        "pvc" => Box::pin(pvc::run(env, api, r)).await,
        "realtime" => Box::pin(realtime::run(env, api, r)).await,
        "versions" => Box::pin(versions::run(env, api, r)).await,
        other => {
            r.record("suite", Outcome::Infra(format!("STORM_SUITE {other:?} is not short, medium, long, csi, multus, metadata, golden, mirrored, pvc, realtime or versions")), 0, None);
        }
    }
}
