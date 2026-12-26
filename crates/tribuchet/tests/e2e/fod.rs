//! The fixed-output builds: network isolation, policy, hosts and DNS.

use super::*;

/// The fixed-output subtests share the hub's fodsrv and the worker's dnsmasq,
/// and the DNS variant restarts dnsmasq, so keep them in one test in the
/// original order rather than racing three tasks on shared network state.
#[test]
fn build_fod() {
    // FOD source on the hub, fetched by the isolated sandbox through presto-pasta.
    succeed(
        Node::Hub,
        "mkdir -p /srv/fod && echo hello-fod > /srv/fod/data",
    );
    succeed(
        Node::Hub,
        "systemd-run --unit=fodsrv socat -U TCP-LISTEN:8765,fork,reuseaddr OPEN:/srv/fod/data,rdonly",
    );
    wait_until_succeeds(
        Node::Hub,
        "timeout 1 bash -c 'exec 3<>/dev/tcp/127.0.0.1/8765'",
        30,
    );
    // A loopback service on the worker that must NOT be reachable from the
    // isolated sandbox.
    succeed(
        Node::Worker,
        "systemd-run --unit=loopsrv python3 -m http.server 9999 --bind 127.0.0.1",
    );
    wait_until_succeeds(
        Node::Worker,
        "timeout 1 bash -c 'exec 3<>/dev/tcp/127.0.0.1/9999'",
        30,
    );
    // A service on every address of the worker: the worker reaches it by
    // each of its own addresses, the sandbox must not.
    succeed(
        Node::Worker,
        "systemd-run --unit=ownsrv python3 -m http.server 9998 --bind ::",
    );
    wait_until_succeeds(
        Node::Worker,
        "for a in $(hostname -I); do (exec 3<>/dev/tcp/$a/9998) || exit 1; done",
        30,
    );

    // A second hub listener on a port the worker's fod-network policy
    // denies; reachable from the worker's host netns, not the sandbox.
    succeed(
        Node::Hub,
        "systemd-run --unit=fodsrv2 socat -U TCP-LISTEN:8766,fork,reuseaddr OPEN:/srv/fod/data,rdonly",
    );
    wait_until_succeeds(
        Node::Worker,
        "timeout 1 bash -c 'exec 3<>/dev/tcp/hub/8766'",
        30,
    );

    // 1) fetch via the hub's IP, isolated from the worker's loopback socket
    build_grep("/etc/tt/fod.nix", "hello-fod");
    // 1a) --check runs it at another path; Nix says it is not sandboxed,
    // so it has network there too and its output matches its hash.
    let check = run(Node::Hub, "nix-build /etc/tt/fod.nix --check 2>&1");
    assert_eq!(
        check.code,
        0,
        "a fixed-output build under --check has network
{}",
        check.combined()
    );
    // An input-addressed build that sets what Nix sets for a fixed-output
    // one has none: it cannot reach the hub.
    build_grep("/etc/tt/fod-spoof.nix", "spoof-no-net");

    // 1b) fod-network policy: denied port unreachable, allowed port works
    build_grep("/etc/tt/fod-policy.nix", "hello-fod");

    // 2) resolve fod-hosts.test via the worker's /etc/hosts (files source)
    succeed(Node::Worker, "grep -q fod-hosts.test /etc/hosts");
    build_grep("/etc/tt/fod-hosts.nix", "hello-fod");

    // 3) resolve fod-dns.test only via dnsmasq, through presto-pasta's DNS forwarder
    let hubip = succeed(Node::Worker, "getent hosts hub | awk '{print $1}'")
        .trim()
        .to_string();
    succeed(
        Node::Worker,
        &format!("echo '{hubip} fod-dns.test' > /var/lib/dnsmasq-fod/fod.hosts"),
    );
    succeed(Node::Worker, "systemctl restart dnsmasq");
    wait_until_succeeds(Node::Worker, "getent hosts fod-dns.test", 30);
    fail(Node::Worker, "grep -q fod-dns.test /etc/hosts");
    build_grep("/etc/tt/fod-dns.nix", "hello-fod");
}
