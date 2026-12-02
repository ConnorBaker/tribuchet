//! An agent's OOM score while its build runs.

use super::*;

/// An agent is at OOM score -1000 while its build runs: the score of
/// the agent's process, read on the worker once the builder exists. The
/// build waits for a signal, sent after the reading until it has ended
/// (SIGURG: one that arrives before the trap is set is ignored).
#[test]
fn build_agent_oom_score() {
    let expr = format!(
        r#"derivation {{
  name = "tt-agent-oom-score";
  system = "x86_64-linux";
  builder = builtins.storePath "{bash}" + "/bin/bash";
  args = [ "-c" "trap go=1 URG; while [ -z \"$go\" ] && [ $SECONDS -lt 600 ]; do :; done; echo agent-oom-score-marker > $out" ];
}}
"#,
        bash = bash(),
    );
    write_file(Node::Hub, "/root/agent-oom-score.nix", &expr);
    let build = "nix-build /root/agent-oom-score.nix --no-out-link";
    let build = thread::spawn(move || succeed(Node::Hub, build));
    let read = "b=$(pgrep -f 'agent-oom-score-marke[r]') && \
         u=$(grep -o 'tribuchet-agent@[^/]*\\.service' /proc/$b/cgroup) && \
         cat /proc/$(systemctl show -P MainPID $u)/oom_score_adj > /tmp/agent-oom-score";
    wait_until_succeeds(Node::Worker, read, 600);
    while !build.is_finished() {
        run(Node::Worker, "pkill -URG -f 'agent-oom-score-marke[r]'");
        thread::sleep(Duration::from_millis(200));
    }
    build.join().unwrap();
    let agent = succeed(Node::Worker, "cat /tmp/agent-oom-score");
    assert_eq!(agent.trim(), "-1000", "the score of the agent's process");
}
