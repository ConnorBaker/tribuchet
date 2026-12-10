# The `integration` branch

This branch is upstream `main` (Mic92/tribuchet) with this fork's topic branches merged into it, one `git merge --no-ff` per topic, in the order below, each as "Merge topic '<name>'". It is what the farm builds and runs; it is not meant to go upstream as a whole. Each topic branch is its own unit and goes upstream (or not) on its own.

Each topic branch is a linear stack of commits on upstream `main`, or on the topics it depends on ("Stacked on"). A topic that depends on two or more topics sits on a merge of them, named "Merge topic '<a>' into the base of '<b>'" or "Merge topic '<a>' into <b>", so that merge's commits are part of the topic's history but not of its own change.

Since the landing merge, this branch ends in one merge on `cef31c92` whose tree is its second parent's: a line built from upstream `main`, every open pull request of ours on Mic92/tribuchet but those named under "Not merged", and one pin. "The landing merge", "Drafts" and "Other heads" describe it; "Merged branches" and the text after it describe the history up to `cef31c92`, as written there.

Base `main` commit: `1a1002096f3c1f6d7b32b3ef9822e542b095a948`

## The landing merge

Landing merge first parent: `cef31c92ae0c87406f8136c31e1729642f433408`

Landing merge upstream `main`: `58306321d5f995090fd408934c889f660b36dfd9`

The second parent's first-parent line starts at upstream `main` `1a100209`, the base below, and has 316 merges: 182, one per head taken (a stacked draft after its bases, and a draft on two or more drafts in place of the last of them), then one of upstream `main` `58306321` (#410, #411), then 133 more: 57 merge a draft for the first time and 76 take a later head of a draft merged before. The first 182 took the heads fetched at 2026-12-02T11:42Z, and #395 fetched later. Where inputs overlap, the merge resolves toward the behaviour this branch had at `cef31c92`. The line's other commits adapt the inputs to each other (test call shapes, clippy, rustfmt, tests moved into files of their own), carry this file and the two scripts from `cef31c92`, and carry the pin.

Pin: `65a98396` (`hub: carry a record of user_version 1 over to 4 (farm only)`), a cherry-pick of the farm-only `72f2b861`, which is in no draft.

Not merged: #356 and #403 move Nix to 2.36.0, and so does #415, cut on #403; #418 and #444 test the dynamic-derivation phase on #403's Nix 2.36. This branch stays on its Nix 2.35. The one line of #415 that holds on both versions (the e2e match for nix-daemon's fork failure) is carried on its own (`544da2cf`). Their heads when listed: #356 `bbe0187b`, #403 `dc197cc3`, #415 `bc2c3233`, #418 `debff182`, #444 `8cdf880b`. #418's head carries its dyndrv attach wrapper's fix, naming `cp` and `mktemp` by store path.

Behaviour that differs from `cef31c92` on purpose:

- A build is past its running-time limit only once the time is beyond the deadline plus its frozen time, rounded up to a second (#366), not at the deadline (`>=`).
- The Nix patch `nix/patches/external-builders-timeouts.patch` is the drafts', not `cef31c92`'s: Nix leaves a build's timeouts to an external builder only once the builder says it enforces them (attach's `\2timeouts` line), where `cef31c92`'s trusted every external builder.
- A clientless build's key is held only against sessions that have limits (#382), not against any session; and memory admission applies only on workers that declared a build timeout (#373), so no build waits for ever beside a run with no limit.
- Three holds of `cef31c92` are not carried, as nothing ends their wait while a client stays: a queued build no connected worker serves fails after the worker grace, as on `main`, even when a known worker serves it; a build whose input the hub lacks is requeued up to its attempts and then fails naming the path, as on `main`, not held until another client joins; and the replay does not hold a build until a client joins.
- A fixed-output build that requires recursive-nix is declined to its client like any build no worker serves, not refused.
- The `held` VM phase's worker sets `build-timeout-secs = 600` (#369; `cef31c92`'s sets none): the shared VM worker's value is a default (`lib.mkDefault`), so a phase sets its own.
- `rusqlite` is built against the system SQLite: `cef31c92`'s `bundled` feature is dropped.
- `tribuchet agent-generator` keeps upstream `main`'s `--max` option, which `cef31c92` dropped as unused; nothing under `nix/` passes it.
- The pin (`65a98396`, with `900c9c8e` reading a record read-only before carrying it and `c1c254c8`) carries a hub record of user_version 1 over to 4. It is farm only: it migrates layouts no upstream hub wrote, and goes upstream with nothing.
- The handoff test `the_deadline_closes_an_unfetched_listener` is #393's, which does not race the clock.
- The dynamic-derivation VM phase's step 9 waits for its own producer's line before it stops the worker, and matches the hub's decline as this line words it (`d26134e9`, `20f97099`); `cef31c92`'s step could stop the worker before that producer reached its client.
- `run_job` keeps `cef31c92`'s arms and their order: a Need is refused for a relayed build, then the shadow hears it, then the dispatch is marked staged; a clientless build is given up through the clientless decider, not by polling for attach clients. The drafts' splits of `run_job` are not taken: the `Watch` of #295, #310, #321, #333, #359, #376 and #377, and the `Dispatch::heard` of #268 and #377 (also as merged into the drafts stacked on #377). `heard` marks the dispatch staged before the Need arm runs, ahead of `cef31c92`'s order. `run_job` keeps the `#[allow(clippy::too_many_lines)]` that #257's merge `087cbaf2` gave it. In five merges the part git merged without a conflict rewrote `run_job`'s arms; `relay.rs` was then restored to the union's copy:
  - #390 (`966702a0`): dropped `dispatch.staged = true` from the Need arm and added an unused `observe_usage`.
  - #394 (`2426cbe7`): added an unused `observe_usage` and a second `msg_build_id` (the union keeps its own in `hub.rs`).
  - #396 (`9ff3d76e`): moved the Relayed and handoff-expired checks into `refuse_relayed_need` and `refuse_expired`, and dropped `dispatch.staged = true`.
  - #417 (`3a9fb0b0`): dropped the reached and resumed bookkeeping from the Resumed and Started arms, for #377's `Watch`.
  - #445 (`1b828377`): dropped the Relayed check and `dispatch.staged = true`, and added `observe_usage` and a second `msg_build_id`.
  - The drafts' later `run_job` lint commits are not taken either:
    - #385, #420, #437 and #442 move the abandonment check into a `Watch`;
    - #404 and #417 move a result's usage out;
    - #262 shortens `run_job`.
    In #404 and #417 the clean part of the merge added that unused `observe_usage` again, and `relay.rs` was restored. #262's boxed `Outcome::Retry` and `Box<Usage>` were already in the union (`7329122b`, `9037f9be`).
- The drafts' lint forms are taken on the union's lines: boxed errors, and tests that fail by `expect` (#222 through #445). Where the union moved a test to a file of its own, the draft's form is carried there. `supervise_job` takes #377's (session, admission) pair. `worker_loop` (in `hub/worker_loop.rs` here) takes #373's `caps_of`, and #382's `enrol` with the union's two registrations: #382 also notes the session in a clientless free-slot map, and the union has no such map.
- `finish` in `hub/placement.rs` comes from #376 (`bc728abf`), with its `#[allow(clippy::cast_precision_loss)]` line unchanged. The union's merge of #295 (`1bc03c00`) renamed its `(used, size)` parameter to `(load, size)` and reworded its doc to "a load on a size, of cores or of memory", because the union passes it core loads as well as memory loads.
- The VM test checks the hub's `max_jobs` against the cores only with `agents = "auto"`, as at `cef31c92`. #395 checks it in every phase, and #332's history phase sets three agents and `max-jobs = 3` on two cores, so the check cannot pass there.
- The history phase reads a build's profile from this branch's `profile` table, by the result's `at_ms` and build id, and its `runnable` column. #416's test reads #416's own table, which is keyed by the result row and has a `runnable_milli` column.
- `ResumableBuild`'s `delivering`, `delivered` and `resuming` sit in a `DeliveryState` under `delivery`, with the same names and defaults. After the merges the struct held six bools: #367 brought its own `waiting_for_agent` down to `wait`, and the six came from five drafts and main.

Per-file reading: `git diff cef31c92` over every file but the docs, read hunk by hunk at `adf9604f` (each hunk placed against upstream `main`, every open draft head and this tree, and every hunk with a line in none of them read by hand), then, for each file changed since, every line whose place changed by this tip, read against the commit that made it. Every difference is the form of upstream `main` or of a named draft, a commit carried below, or one of the differences above; the rest of `cef31c92`'s behaviour is here. Not here: `cef31c92`'s per-build IPv6 decision and its presto-pasta pin, owed but waiting on a decision of the user's (below); and the property-test model of the replay, whose laws the drafts test in their own form.

Carried, integration-only (no released Nix writes what they read, so no draft can offer them yet):

- The dynamic-derivation VM phase on the farm's Nix (`d26134e9`, `20f97099`). Its `tt-attach` wrapper names `mktemp` and `cp` by store path, so a build started without a login shell's `PATH` still reaches the hub. #333's wrapper in `nix/test.nix` had the same dependence on `PATH`, fixed in #333 (`33eefbb5`). There #439's kept test starts builds without a login shell.
- A build.json's `drvPath`, logged and recorded, deciding nothing (`9a030634`; test `c6797ff9`; text `25c21d57`).
- Outputs left where build.json version 2 says (`e62abaa9`; test `56371d3c`; text `5b68650c`, `27f3aab9`), and the `tribuchet-root` feature that routes them (`d621084c`).

Follow-ups owed:

- Once #442 and #394 land: the guard that marks no key lost for a producer's expired handoff, with its test, as a small draft (here a union commit, `1365c489`).
- Upstream, once a released Nix writes `drvPath` and build.json version 2: the carried commits above.
- The per-build IPv6 decision and presto-pasta pin: waiting on the user's decision on the fork crate (W-FOD-CRATE).
- Drafts stacked on #230 and #420 take their base's fix when they land after it.
- STACKED-COMPILE: a clean merge with the fixed base that fails to compile; textual conflicts are named in the fix's text.

Coverage: the landing merge is gated before it is made (lint, package with all tests, e2e, darwin-module, worker-image, every VM driver, the VM checks on their own go), with the results in the close records. This file claims no result.

## Drafts

"Drafts" lists every open pull request of ours merged on the line, with its branch and the head merged. "Other heads" lists the heads merged on the line that no draft holds.

| Pull request | Branch | Head sha |
| --- | --- | --- |
| #159 | `fix/worker-unreachable-agents` | `68220a138abd8dbc5a28d3f7e0e72dff9cb2f563` |
| #160 | `fix/hub-requeue-grace` | `acd68d764d45ccbd0d68c6f299426542a1f5742a` |
| #164 | `fix/chunkstore-lock-scope` | `b6f6697bee5db0575d244433ee5d49ee351c232f` |
| #165 | `fix/hub-cache-io-off-runtime` | `3e0551cda3d189d97f2ecab0af011252774c79aa` |
| #166 | `fix/chunkstore-orphan-index` | `7aa456ecf9036a89f27d4c9aa958484d97950f51` |
| #176 | `hub-test-tempdir` | `ede28015598c425f01ded2f073dcdadfc4b82065` |
| #177 | `fix/hub-log-session-end` | `54af4937fe8a60f8896e3272d3a505ac68f35d1f` |
| #178 | `fix/hub-open-file-limit` | `a9527c3ebe4e721808f2bd338e972e3954604f49` |
| #179 | `fix/hub-nix-conf-off-runtime` | `1ce139a484a9b3634886e928f4b69ea7cde1019a` |
| #181 | `flake/vm-test-helper` | `4825cdb5262b794882c867e78ca9055e5bbec4e1` |
| #182 | `hub/usage-out-path` | `7ed6a0992f3892f3b99b972ad076944919ff8451` |
| #183 | `sd/watchdog-blocked-worker` | `043e01f641d372e5848c3bb16307692818b8b6a5` |
| #184 | `hub/concurrent-needs` | `fa12bbfe5a2927011a13c134ae472f99dbb3dbb3` |
| #185 | `sandbox-proto/recv-cloexec` | `d77da0c2360dfaad98e6ef52b10fcf5b47311c10` |
| #186 | `worker/refuse-zero-build-timeout` | `9f863ac5f52944b316d7f9536dcda522f63539e0` |
| #187 | `hub/count-assignments-in-flight` | `a7fdce8df30b59e6dc65ae107619ad2801fe3bf2` |
| #188 | `worker/agents-oom-score` | `904d0676d38975d79ddaf8e900150f9ddff5dfb5` |
| #189 | `worker/sampler-stop-test-period` | `e0577b6665852ebcc0b17dac574c55b3440657fa` |
| #190 | `worker/state-json-first` | `d122ae968ddcfb4e2be579636f7df0a92c610e43` |
| #191 | `hub/decline-exit-code-as-failure` | `805c598e866e424087016a9a3a410a3a5483aff2` |
| #192 | `worker/result-before-cleanup` | `7b441bdb7e2e30f3c110db350f6666fedf76968d` |
| #193 | `worker/seccomp-nix-rules` | `c15c2e32414ad62403973c6f17ad3d0059e533e1` |
| #194 | `worker/negotiate-off-loop` | `518c7baad8e6f88a2f5d5995f6722aca35faf8fc` |
| #195 | `worker/reaper-off-runtime` | `8b8da83f5e504faa53914f5fc1218db966414884` |
| #196 | `hub/replay-publish-no-wait` | `2f7888ffae76c4043cf79c9623b6e5992e06da92` |
| #197 | `worker/abort-off-loop` | `a6567d98bf6fddd96a32eb8a73c19e140e4ab3fe` |
| #198 | `worker/record-off-lock` | `ad43b95a93e29ae2040e49ed38b4347af4f4e9e1` |
| #199 | `hub/needs-served-log` | `dba14402d89155151dd7020a210eb9b22f7889f1` |
| #200 | `worker/takeover-delivery` | `9caa84f893d70c3448f33487b65d462442d35c47` |
| #201 | `worker/result-gone` | `c18f59760fb74665ffeb0e49db9e2d42ea19fd20` |
| #202 | `worker/client-build-limits` | `b6dbebe62ebfe7c63e1f608ad681face297c07b8` |
| #203 | `hub/count-only-delivered-losses` | `6e5513fb160711ff088cb1f176a615ccba5e518a` |
| #204 | `worker/fod-flow-policy` | `7eebb935972024d72a1f39b0747d5e27441a45c4` |
| #205 | `hub-dispatch-line-names-build` | `d3f375181360765a0ff9e9a866050b58017d3d47` |
| #206 | `hub-usage-line-names-worker` | `76b607aed6716ceec55ed4981d9a589f7ceea129` |
| #207 | `e2e-lifecycle-waits-not-by-speed` | `58210e6a5c45924141038ba9e8368266f0c42ff4` |
| #208 | `hub-path-info-retry-closed-connection` | `3819d47450a22726ccd7cc643be56f63e2b61454` |
| #209 | `log-colour-only-on-terminal` | `434adc0607c0d20bd27316d199e743173ee8b321` |
| #210 | `feed-locates-frames-at-dispatch` | `c057e9b13d8d508833aa636cc134b25649d0d750` |
| #211 | `hub-tells-declined-client-why` | `c668bdb89ffa49f8ccc6d48e0a65dc54c60c3ebe` |
| #212 | `agents-as-userdb-users` | `a6b4c6a9b1d95f6714a35c6b8b2ed0db1dd5e0e1` |
| #213 | `worker-lines-carry-build-id` | `91038448d8f52ef49899bcfac226207073f8a798` |
| #214 | `workers-without-slots-gauge` | `3d3289d35e99132140efc9ca922b8d0abb387a4f` |
| #215 | `frozen-time-out-of-timeouts` | `3a669231227b5638bc94f69954a38b9516341fed` |
| #216 | `lost-build-grace-on-tokio-clock` | `cb37f31333cbbe640c894c79e20b48c60e4ba902` |
| #217 | `serving-log-shows-need-waits` | `e0c5bb203b1e1c98c8813c294b2ad993c87361a3` |
| #218 | `hub-unlists-unservable-jobs-at-once` | `8880e79ccad6fae7e2127d95a37ed63959bf9b0d` |
| #219 | `departure-recorded-before-worker-leaves` | `1c12ab33fe36427709df0b53abf935eb15790353` |
| #220 | `hub-keeps-result-for-its-session` | `311129259b21904fd4385f5a0da0c01cd85bc2a1` |
| #221 | `late-client-joins-replay-past-cap` | `532ff5bd4d3eeb5601d61a38aad8d62dab17d6d6` |
| #222 | `worker-tells-client-it-waits-for-agent` | `8dc6656d649e5c143d2b17bcb178f4e5acf6003b` |
| #223 | `hub-ends-assignment-wait-with-session` | `a61fea898b4ff503cd1a8c6d2f1b58cc73ce910a` |
| #224 | `hub-leaves-build-to-free-slot` | `2992bd94e5bf94eed991cb1e08c1b0ef88335568` |
| #225 | `worker-drops-kept-cancel-for-other-job` | `0bb838da74fb93da1b00c1fb38e50501f047ae76` |
| #226 | `worker-registers-memory-and-cores` | `b87ecd4ace4f681351b3b34ad134092f51b37e49` |
| #227 | `hub-counts-worker-register` | `cf360d13fe1dfb402c83dda0aa08bc44912a78ad` |
| #228 | `worker-no-default-build-timeout` | `5efd0868f9daf869b9ef63296fde249fc9ba054e` |
| #229 | `f-known-workers-grace` | `31f6c64584c63286caf105031be5db3378311223` |
| #230 | `placement-cores-per-build` | `b1ec5012053f18d22884a0b901520eeeed4b41da` |
| #231 | `hub-cancel-grace-on-tokio-clock` | `7035423da6ddf465aa38c835ead12eae19a47d01` |
| #232 | `hub-route-send-bounded-by-silence-timeout` | `d6b681f316f55b21bb789e7dad89082eab6e3131` |
| #233 | `hub-cancel-unwanted-run-after-grace` | `3b55a2a68fa29b969a05f5ffdaddf54d836ee802` |
| #234 | `worker-freeze-parallel-builds-behind-leader` | `539430f846447008a47f31498e6b7723568a6ef8` |
| #235 | `hub-test-unknown-submission-message` | `828f41263306a53b8cc77781f0b87e3fb019c7fe` |
| #236 | `worker-build-dir-per-run` | `34ec706cdc08dc56711ae90cde043cfdf2cbb7f8` |
| #237 | `hub-worker-session-bulk-channel` | `53f91a79db7755d3277af95308f6201a28cfd419` |
| #238 | `hub-weigh-builds-by-learned-cores` | `a53eacfc6ed81e7cb2d40c79e035d3cac8937002` |
| #239 | `worker-session-bounded-by-silence` | `b58e24738b42a8e2e9812cf01c2f86481bd410e5` |
| #240 | `worker-set-aside-dead-agent-sockets` | `11cf6c97aebecc097febfa48cf7e35bf0b40118f` |
| #241 | `hub-write-machines-file-from-sessions` | `134eb5d87e00d9c8ce0a9b99c59ff5e1c132f108` |
| #242 | `hub-place-builds-by-learned-memory` | `b480094adeca1d87230072303ab30cdc863c68c7` |
| #243 | `hub-log-dispatch-features` | `2d8e74630de8170ac9ce68f041880744ae403d59` |
| #244 | `hub-usage-line-frozen-time` | `a52fd5ff272f8af8c4e32f5e7fb5bbf0459a533e` |
| #245 | `hub-count-losses-before-start-apart` | `8095b7fec3c7d320d4b08816c6fcddaf71e76b2a` |
| #246 | `worker-remove-acked-files-off-session-thread` | `c35d0a37067ce6ee505a01f4d691d399a720c319` |
| #247 | `worker-orphan-cleanup-holds-a-slot` | `13c48005a18853d2c3e1d0b5e8d5f73922a42bd7` |
| #248 | `hub-take-queued-builds-by-learned-follow-time` | `841ef67773d906fb2756a02eadc842ff820c9e48` |
| #249 | `hub-learn-worker-speed-place-by-finish` | `0869b47a74d61dfe4bdc6858d1153e4b352b4592` |
| #250 | `hub-log-staging-needs-at-build-start` | `e8cd562d264d7d526cf048f242074c50f4d10ced` |
| #251 | `hub-keep-build-while-no-build-wants-slot` | `d8ce6a4e4fd59b7415e6651ede1da0d12e9d9891` |
| #252 | `hub-keep-build-record-and-learn-from-it` | `da5763e98ddcab4b5e5f5e92a5a1bd2797b6ef16` |
| #253 | `hub-report-builds-not-yet-started` | `593b811e3918b3b01db78b87db53998ef0699f6f` |
| #254 | `worker-ack-latest-adoption-only` | `2649abaa7e2d0ac2d1272dd00155c399bd316d4a` |
| #255 | `hub-follow-time-in-typical-worker-seconds` | `4b844b79bff774d0c3a2b477edc3f37e2082f8af` |
| #256 | `hub-report-idle-slots-of-unstarted-build` | `1e7b16d9b9f710c01fc34a4b23aa7741f2e2b663` |
| #257 | `hub-record-worker-speeds` | `965b543b85854b7246a5e3151d3f3d7b37b69af0` |
| #258 | `worker-adopt-reply-bound` | `bcd14cbcbdc367b69fccde347ef1f3e21dd607c6` |
| #259 | `worker-hold-silent-agent-builds` | `44fd6f8b2b7fdd49e975e364af4e1816c52ba9ab` |
| #260 | `hub-give-up-clientless-leader-of-frozen-build` | `126a811b04b0b8cb9a6df8689c0c66ebf1493b51` |
| #261 | `hub-hand-back-build-lost-before-start` | `000998381501f2fc83d1051e21d0838c3f31dcd4` |
| #262 | `hub-record-build-profile` | `9a58b0fe471408d0db1cdbe98d7c0fea52bce8d8` |
| #263 | `hub-learn-running-time-by-content-inputs` | `caeca830274620ef281030249bcf5685eab8d172` |
| #264 | `hub-record-fold-start-timeout` | `a717069c37b9d256f8282ba6aa9b89e1dc75f12b` |
| #265 | `hub-known-workers-persisted` | `0b72376b09eec38c404beccbbf544e0fddebe886` |
| #266 | `hub-losses-in-transport-resume-delivery` | `b835e5770c4f386dcfb84784849d6099f8337884` |
| #267 | `hub-decline-at-loss-caps` | `ade7d8159c826c8b113d606c124c82bd904a0d8e` |
| #268 | `hub-settle-lost-run-by-next-dispatch` | `03e21ec8afefecce87683852e4e1637984d382a0` |
| #269 | `hub-record-dispatch-keep-failed-rows` | `ff694f8ed2e43d6f65fc1fdb8d085ccff11cc562` |
| #271 | `hub-dropped-result-transport-loss` | `06acc092254fa1c5f8b2b600574780166f72ab6e` |
| #272 | `worker-keep-awaited-result-session` | `9a10f521fbce1f67d842edeba3c34a031de81c1d` |
| #273 | `test-nix-e2e-phase` | `28554f8a73501c02d1889e3b0254105ed9746d3f` |
| #274 | `hub-wait-for-nix-daemon` | `cd3ac92b1d492ffb9473eee3decaa78b89817dd5` |
| #275 | `design-document-main-behaviours` | `1420f9371758dcec53b83c4d748141bfe054b3b3` |
| #276 | `worker-registers-memory-and-cores-docs` | `4fb69ce47239d083cdcd26a788a53ffaaf88a444` |
| #277 | `worker-build-dir-per-run-docs` | `2b022753e97fd237c4c7e4fa335918500c75171c` |
| #278 | `workers-without-slots-gauge-docs` | `533c992ad20629536b835b22df1810c3b575b9ec` |
| #279 | `worker-freeze-parallel-builds-behind-leader-docs` | `f0654ba93faceb1ac3bc6c2c69bb7ad4c3b3b4bb` |
| #280 | `worker-set-aside-dead-agent-sockets-docs` | `d50a99c6b861255b8d1f07abdc67ef2a707a7214` |
| #281 | `hub-leaves-build-to-free-slot-docs` | `cb99ffd9f87333761a5f025129424118f952face` |
| #282 | `placement-cores-per-build-docs` | `006d3615b2feb1d3bac5f6e1e60593282f671716` |
| #283 | `hub-weigh-builds-by-learned-cores-docs` | `9d40400a8480a82137547db8f529fd784455213f` |
| #284 | `hub-place-builds-by-learned-memory-docs` | `3a8080fb1c50f617494fd0e051617c0f3e32f43d` |
| #285 | `hub-learn-worker-speed-place-by-finish-docs` | `a8998d6548818dc1ee01b6957eab7b7352e3c672` |
| #286 | `hub-daemon-journal-refusal` | `cf4ec824e513d7258a971f0e49047894c2232fd2` |
| #287 | `e2e-daemon-phase-real-nix` | `90ad0fe783876b96c8afd6de3e65fdd7b060a644` |
| #288 | `hub-unpreparable-build-fails-uncounted` | `e5c890746358c60382c2bf13eac88cc620027404` |
| #289 | `worker-disconnect-counter` | `8a70a78dd217448ec1c0eff6468a8d0e39bb7ea5` |
| #290 | `hub-clientless-giveup-hub-wide` | `d552782dff2156b23465e0ebbffd03c97763b42c` |
| #291 | `replay-publish-never-waits` | `27f159bfa8378c795b161f1672ca063cfff7bb2e` |
| #292 | `replay-warnings-name-build` | `a7a97a1f82ef0963b461faf674567dc1797e7736` |
| #293 | `worker-refuse-cancelled-run` | `187caae320a464fbcd756a344dc21869789850f0` |
| #294 | `hub-prior-by-prefix-class` | `3077942307511a50b62659e2cc32654b2d7e9b36` |
| #295 | `hub-cores-less-frozen-time` | `1c4f644d304508f579ddb060ffe09e970c4d93ca` |
| #296 | `hub-name-drv-in-dispatch-lines` | `05c8e133470390188acf0a75893ef734e9573326` |
| #297 | `hub-staging-served-line` | `164ceaba633f357a5c4fa436346e89c49c6931d3` |
| #298 | `hub-log-declared-capacity` | `c43aed26778d9d9213a81082a8108fc6ced0c5c5` |
| #299 | `worker-control-own-connection` | `778e87f749593aa9d0308e912a1f3a1007439b01` |
| #300 | `hub-learned-use-three-rules` | `63e74769d1619f42fc9bc5792a9a0acc50d8422b` |
| #301 | `worker-bound-kill-answer` | `527504dd768e6ab538ca11b0dc6740560b656a99` |
| #302 | `fod-network-rule-destination` | `90b533ef1ae53e9933e19cba5812944718c90051` |
| #303 | `worker-bound-finish-cleanup-start` | `cd008e38c66170cd775c34f101e6b876f03ef6fc` |
| #304 | `worker-bound-finish-cleanup-packing` | `84f80a9db6e09c580b2ac926a82a40b4d092d68a` |
| #305 | `fod-private-rule-own-networks` | `a262a62d9c7dbdaeeddbd23824cdd00546a12ec4` |
| #306 | `worker-bound-orphan-cleanup` | `d3386e641941ebf2e3da54e3b5c53f30db30b170` |
| #307 | `worker-session-beat-bound` | `eebf9a97a08a95840f4d83f821877304c4b4f317` |
| #308 | `worker-session-bound-cancel` | `b4472f0316c2bb8ab66b47b97d5d5201ac02a062` |
| #309 | `worker-session-bound-send-stalled-peer` | `642db69d52eaa939bb181cf80a972ffa4dc31609` |
| #310 | `hub-dispatch-line-use-and-where` | `93c1d9db40f38d8929663a03ae37cb2c596b7a1b` |
| #311 | `worker-frozen-build-pack-time` | `85a1a935421c7f62b24a21f83ed9642cc19d248f` |
| #312 | `hub-windows-tokio-clock` | `62b2bf243020be5d0e7e1138e9ac6f7f3d690e18` |
| #313 | `worker-agent-socket-whitespace` | `7ebe8617e98438ab83d7165ad8b00213d1dfe9ed` |
| #314 | `worker-profile-short-build` | `206fe01bedf0d7cb42258c7c58286d57a36e2a4f` |
| #315 | `hub-sync-the-nix-conf-fragment-s` | `86eefc9988669ed2424db08a7bf860e673cdf613` |
| #316 | `nix-run-the-package-s-tests-under` | `ed73b766a27ca1b6aac370a646c230bfa982ac2e` |
| #317 | `hub-replay-the-build-record-a-tool` | `0c166e3645ba50c40899ee80e88f64a6eb93f6d3` |
| #318 | `agent-answer-adopt-and-status-while-a` | `74130435b6e6f59d23dead391cac1daa8bda4a08` |
| #319 | `rt-eager-driver-hand-off-so-one` | `0e56f4c465956873e4c754394df52f950e321254` |
| #320 | `hub-write-the-known-workers-as-machines` | `748673e0b4c36d1a61581e418a45a135febb0971` |
| #321 | `hub-requeue-a-resumed-build-its-worker` | `19b15422fd0df528ba3e48f7af0b8678129b02c0` |
| #322 | `worker-keep-an-acked-result-while-a` | `ed27d520f93ca7d9ad8d273cee48f437752f9a31` |
| #323 | `worker-serve-a-same-id-takeover-that` | `583385b9c05014df19bb3c1738b95ea6e9e16625` |
| #324 | `hub-log-a-staging-s-frame-waits` | `780798d33200bae0cc73a65707ee94e9edaa1a55` |
| #325 | `hub-name-the-gauge-tribuchet-workers-without` | `cf8c0b88eca16a85783c95d1febbbeb912ac872a` |
| #326 | `worker-units-refuse-to-start-when-the` | `7ef68028b88d9158770444bc2ad8121549c074d9` |
| #327 | `e2e-run-the-arbiter-s-pairs-phase` | `a33ee9da7089c79357c303757a8c851a80b5737f` |
| #328 | `worker-declare-the-build-timeout-at-registration` | `6bd23004a83f50755787d8ab40514f77e5c70171` |
| #329 | `hub-weigh-a-worker-without-registered-cores` | `ca1840aef375edce1a1132a399ed1729815e61e2` |
| #330 | `worker-bound-the-connect-to-a-build` | `751afed897a2cdd675b4600a171b558f3b4e7438` |
| #331 | `e2e-run-the-spread-phase` | `443a7a78721369a5cbddbb7cb0bba5080b0c2fb3` |
| #332 | `e2e-run-the-history-phase` | `a97e7b034c93cc77a1a487d9376afe40b1c09824` |
| #333 | `hub-decline-a-lost-build-only-to` | `33eefbb5bb036f27a2a4462d3355185fa1c7e137` |
| #334 | `hub-log-a-build-left-to-a` | `7cd26b91fcdb635586137c839e2c248c27d2c363` |
| #335 | `proto-number-buildassignment-limits-15-and-16` | `50afc2efc42931f60a4894379cf9174069c86e6e` |
| #336 | `worker-tell-a-full-or-taking-over` | `c3918dae04ed58290da55a0a4e8df34827206a88` |
| #337 | `worker-remove-an-acked-result-s-state` | `c825bfe4ba059cee44df43d26073837266e29cd6` |
| #338 | `worker-units-write-the-agents-userdb-records` | `8d9d76535cec1604e0d4c9609893fd0609242101` |
| #339 | `hub-serve-no-build-that-requires-recursive` | `202ef31c6a7c0264d90528fddf65ebe75072c03d` |
| #340 | `worker-drop-recursive-nix` | `7c88459e0b424657ab6925d00cdd1f0bd7da0607` |
| #341 | `proto-hub-retire-the-recursive-nix-extras` | `797c272e576cb0bb269e7bd652421f5d15437229` |
| #342 | `attach-give-network-only-to-a-build` | `6f13be8a199bf38fcf3a00432711e1caf658aab3` |
| #343 | `hub-name-the-derivation-in-the-usage` | `93ec78ea3e627bf695fc5f7732451d40548ded6c` |
| #344 | `hub-keep-a-worker-s-reported-memory` | `7a82797a33de14fe88031da0e5e8bb7c04060d9e` |
| #345 | `hub-name-the-worker-and-the-served` | `601dcf317553d6694acb4aae7edbadcb19fd1908` |
| #346 | `hub-size-a-worker-without-registered-cores` | `54bd7750022cababe665708f3d134e879a6dd3a5` |
| #347 | `worker-deliver-to-an-adoption-once-after` | `ae4e927c3994e1abe438e9802698896800d02bd9` |
| #348 | `hub-learn-a-failed-run-s-peak` | `050d4e0e7d9fd65ab5a7c6fd50fdda06314175dc` |
| #349 | `hub-name-the-worker-s-slots-and` | `4e3c35810d96e34f99afc645b5bbae29edf78a13` |
| #350 | `hub-weigh-worker-without-cores-by-max-jobs` | `41623098a4958e6c9bf702a95d1d34e594fba221` |
| #351 | `hub-give-up-a-clientless-leader-that` | `c454488cb1e7004844f6965470e5e1f42286fc4d` |
| #352 | `worker-keep-a-reaped-result-whose-state` | `952791ab02a4d8a78f55432b82dfddd8b3e4b290` |
| #353 | `worker-ask-every-agent-at-once-when` | `9128a4ac35a42757a0878137a425fab22f000cf2` |
| #354 | `worker-never-adopt-a-run-whose-kill` | `e7dfb67633504529b40c98a06fc4704b603f5ec5` |
| #355 | `worker-fail-a-held-build-at-once` | `2f7e1a70c22fd966f209df430ab63bcc96a3d75c` |
| #357 | `worker-test-that-a-killed-build-that` | `7ea11ca9144f6e54192568473abcf0c45b234352` |
| #358 | `worker-a-build-leases-its-slot-and` | `b8c0902360ff58800dabc9d9394d4de8f7ffbaf3` |
| #359 | `worker-say-what-a-build-waits-for` | `52e128ae4b3b7c444f0f6a22f10acfef6303abb6` |
| #360 | `worker-report-a-build-while-it-is` | `f96527d5fbc62cefbb10963c6ac43900867be6af` |
| #361 | `hub-a-staging-sends-a-need-s` | `e6448120c50e2eb93a03d7db9e9e167220d71c08` |
| #362 | `hub-learn-nothing-of-what-follows-from` | `dd2edc529bef35f54c53696ad0acd52dc376f513` |
| #363 | `hub-learn-no-speed-from-an-oom` | `b34c388d9d2fe8ec9fecaf20b022c70f55409a3d` |
| #364 | `worker-bound-start-by-the-build-s` | `cbab3ae7cc06583e0c79fe8451beeb2cc9186d00` |
| #365 | `hub-give-up-a-build-with-no` | `9b6f9a669eadfb61ea6f2510fb8669ee09ca108d` |
| #366 | `hub-decide-a-given-up-build-s` | `5becddcf80ccb2c725d0c7c37cc8840b969c23ae` |
| #367 | `worker-tell-a-held-build-s-client` | `af4cc4aee394ae013613e2bd92c6e9f48a680cce` |
| #368 | `agent-tests-wait-for-the-held-work` | `200793888b38430ec7339537b89ce304d7c9c37f` |
| #369 | `e2e-run-the-held-phase` | `9b4baa9988f04a5a945f326152eccc652cd2b854` |
| #370 | `hub-worker-merge-269-s-placement-with` | `ee6dd3926799c0cdd50221d1e205cf545f984597` |
| #371 | `hub-state-the-farm-s-meaning-as` | `168da376bb0141f6f204810a18a78bc5d954e843` |
| #372 | `hub-number-each-dispatch-as-a-run` | `42b8a22bc3fdd3556ca53627cfb04d059e14c3b9` |
| #373 | `hub-admit-a-build-by-memory-where` | `69d625a24257183662ca561acf8a09acbf2f62ab` |
| #374 | `sandbox-proto-retry-a-signalled-socket-call` | `6fcc1f8dda1320af78974843fcb5700470e45257` |
| #375 | `hub-take-a-build-of-an-unproven` | `32dd61bee90a41d8b4201f16b88eb6184978d16a` |
| #376 | `hub-count-memory-in-where-a-build` | `c0953ec5aa62272d531151449d393e05f55f4f7e` |
| #377 | `worker-report-the-runs-it-holds-and` | `18f955153d8e79b2ceafbab1d66ae23b01522df4` |
| #378 | `hub-export-what-the-queue-s-order` | `75b981a6ada0ae0e850d2da2e9cbea285e9bd122` |
| #379 | `hub-weigh-a-build-no-more-once` | `d090b5db0ccb334281171f4dac0960fa5e36216e` |
| #380 | `attach-hub-decline-a-dynamic-derivation-producer` | `bd164907b0572a65499da834cd2bf1d93069c647` |
| #381 | `attach-tell-the-hub-no-client-builds` | `653340a9b55bbe7ade6d3caf0bf1478194bec04e` |
| #382 | `hub-give-up-a-clientless-build-only` | `dca7bb3c708342db09e6df183ba5b664c0cabeda` |
| #383 | `hub-give-up-a-clientless-build-for` | `902f364741f3ace54ff1a61ac1dc8b70922905e0` |
| #384 | `merge-366-into-377-so-later-work` | `b2053250d5fc9f9e488e4aa4950fef7c76d935a0` |
| #385 | `hub-run-a-lost-key-alone-on` | `56d81812723f9dcd372a0cee6f998109cbcffe2e` |
| #386 | `hub-keep-the-lost-keys-across-restarts` | `91f37f6faeffc9756bf4ab5c49c56024833337b0` |
| #387 | `hub-send-a-fixed-output-build-only` | `b285d7f59d2405d75e0899770b978633743b02fe` |
| #388 | `worker-refuse-a-build-with-network-it` | `d94551ed21c03db1d9824fff56d32cce2d41c65b` |
| #389 | `hub-acknowledge-a-producer-s-relaystarted-only` | `b8ee6b1274cef496f7cd7b8f1fe4119354261bd4` |
| #390 | `hub-run-the-semantic-core-beside-the` | `966702a06076ea9f9ab4a7b52b3c35e62e1f3ef3` |
| #391 | `hub-feed-the-shadow-each-decline-and` | `2b4f4be717ffa9502c7afb1a7f52b8c4727fb3b7` |
| #392 | `hub-never-run-a-producer-afresh-once` | `7c2f91bd8e188a5cb71bfc69d08283001b9d38ff` |
| #393 | `worker-hand-a-producer-s-listener-to` | `c916cc95f3892649a29a10fd4f92de53f43c34cd` |
| #394 | `hub-requeue-a-producer-whose-listener-reached` | `2426cbe75bc65a402ed5a649826c5c95ae239f97` |
| #395 | `worker-want-a-spare-agent-with-agents` | `cb277e6c53baa9edaf484b141508ea0a0c6f4411` |
| #396 | `hub-abort-a-run-in-the-shadow` | `9ff3d76e324b1d9f54ddab47df60ee0b8fd8d005` |
| #397 | `hub-feed-the-shadow-s-core-a` | `e7fe66ce81fd35d5ce4da447b7fc6ec82a7a479d` |
| #398 | `attach-splice-a-producer-s-run-to` | `3f0a452fa15bc1c38788dcfbe5783d65d92c5871` |
| #399 | `nix-let-the-worker-serve-producers-through` | `9de81bd53113e06cf9e9db578f94e63c22ced442` |
| #400 | `hub-leave-unserved-features-out-of-the` | `c2df3d46d1553403abc6e0bef105519e2e699536` |
| #401 | `nix-refuse-a-handoff-socket-in-the` | `01805301b8e800b7b313627e95800662d39203f5` |
| #402 | `hub-the-shadow-counts-no-worker-as` | `3cb29b0d2a75add6b5a31172c7d88e592b18114b` |
| #404 | `hub-take-a-resultgone-before-the-result` | `87fd0eb0c598f234c0bfaaade682dc957259ba0b` |
| #405 | `hub-capture-test-logs-only-in-a` | `6c9d86370b1718fdc6a0737bcc79b88f0d249121` |
| #406 | `hub-log-each-counted-loss-of-a` | `41af2ae7800e83d5da949be6218ea0752225d2bc` |
| #407 | `hub-pass-a-build-over-again-only` | `1c149ac57b9b2204e43fb51c8d67f4e926c078b0` |
| #408 | `worker-cap-build-memory-by-the-agents` | `7a504809e4d0c3bf1c55154fbd46383fce5b4dd5` |
| #409 | `hub-name-a-build-not-started-and` | `82c69880ea96f28b0b6a8e73c53896c1fc7d4970` |
| #414 | `nix-test-check-agent-1-s-state` | `119a8b67119645b0997bc0e063803680b3383699` |
| #416 | `e2e-check-the-build-profile-in-the` | `830c9e466348bb951ce42b66620d39b454b9e38f` |
| #417 | `hub-name-the-run-on-a-build` | `fc6a0b2bc1a0066bbc372ff8e5f93956e76d3850` |
| #419 | `hub-test-that-a-closed-session-releases` | `e737cad3e511afd9dbc3ca938319600fede99197` |
| #420 | `hub-look-a-build-s-sources-up` | `1d0879eb8b175d6aee8503347a2c2472a00e18c3` |
| #421 | `hub-expect-a-build-by-its-sources` | `10e348b376a0da9d2434688c94958122002e4fd4` |
| #422 | `hub-keep-a-build-s-sources-in` | `ee86bf9efa5ab41ba789ff1faf4ac0502bbc0939` |
| #423 | `hub-test-that-short-runs-and-noise` | `f794a05d71c7dc495c3408a4894ea764b58577f9` |
| #424 | `hub-test-that-names-join-chains-no` | `2bb2ca33fbefb75f31f9aac7f0e10694413547d0` |
| #425 | `tribuchet-test-that-help-describes-the-program` | `a39c79a34b117c13e814ebb5250442a781642d48` |
| #426 | `hub-test-that-a-held-key-is` | `38cb4077546864984491412a1bf711dc3955c465` |
| #427 | `hub-keep-a-test-s-state-off` | `dc8c33ee714d659fa7c417daa04baf5439aa3d46` |
| #428 | `hub-test-that-a-register-s-lost` | `e763e21cb8dc6b56c65f5470940541fbdc60c4cf` |
| #429 | `hub-refuse-a-build-record-sqlite-will` | `d13fda066272145c62bc12e1ecb66acd9be746d5` |
| #430 | `worker-refuse-a-sandbox-spec-with-the` | `c891a226f3a95ea9ef9161a50a11754abd54a61e` |
| #431 | `hub-print-the-replay-s-spread-under` | `cb33ab5cc9af917ae17eea9829f2f4e25a780197` |
| #432 | `hub-take-a-client-s-share-by` | `ee82888fbeb0b1b203bb665c09e763212e2ae654` |
| #433 | `hub-test-that-a-relayed-producer-resumed` | `c54077ff6e81a5c767b19e9934547db3aaa0729f` |
| #434 | `worker-test-how-an-agent-reads-an` | `12dfeafcd1d32404dcbb3836188ae9fb36cd9ad0` |
| #435 | `worker-test-that-an-adopted-build-ends` | `ca8e0b3f8be974d181889e2025001d6f1444f741` |
| #436 | `worker-test-a-wait-told-once-across` | `c0d75557425a8a0b2e74baa69cb8448c478ae616` |
| #437 | `e2e-a-build-of-known-sources-expects` | `44447726eaf09e85dd376631f41ff0f1159d1364` |
| #438 | `worker-network-only-in-a-network-of` | `364510cd74ef7266ef4c39ddd842d07234350edc` |
| #439 | `hub-test-held-kept-and-chained-builds` | `c909b433d5ce98f7eee0948f264b9a9cbec4779b` |
| #440 | `hub-fail-every-build-a-dropped-unservable` | `7dd5aa28a9ca9aaff1931f1a4153db52f6ed1b2c` |
| #441 | `e2e-teach-each-pair-build-s-memory` | `a1dd1aa32935cc8139fbdc86e438b9133318f587` |
| #442 | `hub-mark-the-key-of-a-run` | `d3a6c4d6a2df1280d38098d98c9ab8d76a001d9d` |
| #443 | `hub-end-a-key-s-hold-when` | `f102c0e9e833b450032bda6adbab0d6f6be94997` |
| #445 | `hub-switch-a-client-s-answer-when` | `1b828377b2bc92974d766f81797e8692ffb1eaf3` |

The heads are those listed at 2026-12-09T20:49:36Z (269 open pull requests; the five under "Not merged" left out).

## Other heads

| Head sha | Subject |
| --- | --- |

None at this tip: every merge on the line takes a draft's head or part of one.

## Merged branches

| Merge order | Topic | Head sha merged | Merge date | Stacked on | Description | Upstream PR |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `hub-tests-layout` | `05b94073369b4c97753ac14516d701c791a59246` | 2026-11-19 |  | hub: move the hub and state tests into their own files |  |
| 2 | `chunkstore-io` | `2ab48639e2e13702879507606e9abd3552dc4dbe` | 2026-11-19 | `hub-tests-layout` | chunkstore: drop an index whose pack is gone, at load; hub, worker: no runtime thread waits on chunk-store file I/O (cached output chunks and the nix.conf fragment on the blocking pool); systemd watchdog pings come only from the runtime's own timer, with tokio's eager driver hand-off replacing a watchdog thread, so the package builds with --cfg tokio_unstable | PR 166 (open): the same fix as this topic's head commit `2ab48639`, with its subject, written on upstream `main` as a different patch |
| 3 | `hub-keeps-builds` | `2c768e6faee0423c8463733151517bc35fc9def0` | 2026-11-19 | `chunkstore-io` | hub: a build fails only for its own reasons: admission by capacity declaration less unseen assignments; a build waits for its worker through the reconnect grace; loss caps (4th genuine loss, 13th on a resume); a hub nix-daemon failure fails a build only once repeated to its class's threshold, else it waits; clientless builds given up only for waiting work; late clients get every output whole, kept pinned; Needs served shortest first; worker names must be unique |  |
| 4 | `cpu-arbiter` | `9770ad56ae90af452d22ef032cb28ddf6b6aed8c` | 2026-11-19 | `hub-keeps-builds` | worker: always-on CPU arbiter freezes younger parallel builds while the oldest keeps every CPU busy, within memory headroom, with no bound on frozen time (the 10 s in 30 s bound was removed); needs Linux 6.18; timeouts count running time only, a client's limits reaching the worker via a new Nix patch; build-timeout-secs 0 refused; worker ExecStopPost thaws builds; frozen_ms on the usage line; pin cgroup hand-over |  |
| 5 | `config-strict` | `b39d9501007def8301cfed5541fd68363ece8735` | 2026-11-19 | `cpu-arbiter` | config: removed keys are unknown keys; a config that does not load exits 1 |  |
| 6 | `fod-network` | `1098127f2d01949021c5c99848e6c0880863113d` | 2026-11-19 | `cpu-arbiter` | worker: a build has network iff it is fixed-output, and only behind the flow policy |  |
| 7 | `vmtest-helper` | `d7235bdb3b57a092e797428b18b4d2d057785454` | 2026-11-19 | `cpu-arbiter` | flake: every VM test through one vmTest helper |  |
| 8 | `worker-agents` | `c7fe8b082921bffad43639de6d8037e4aac7f88c` | 2026-11-19 | `config-strict`, `fod-network`, `vmtest-helper` | worker: builds run confined on the build agents that answer (min(max-jobs, reachable agents)), a build whose agent does not answer is held and its clients told; each run its own build dir; agent-sockets-dir rescanned every 10 s; recursive-nix removed (worker key now refused, NixOS externalBuilders.recursiveNix option, its Nix patch, extras pipeline and proto fields gone); agents answer Adopt and Status during a Kill or Finish; e2e held phase |  |
| 9 | `network-routing` | `47ffa1818310171d33943fa384ec05b800009b96` | 2026-11-19 | `worker-agents` | hub: a build with network goes only to a worker that gives it one |  |
| 10 | `usage-out-path` | `ab7725723f85de2970eb38144343a4281dca5e05` | 2026-11-19 | `hub-keeps-builds` | hub: name a build's output path in its usage line |  |
| 11 | `placement` | `cf3ff83dc98f993d9df86b553671ebc208617b92` | 2026-11-19 | `network-routing`, `usage-out-path` | hub: append-only SQLite build record ([placement] record, default under XDG_STATE_HOME; module StateDirectory) whose fold is the placement history; place each build on the least full worker by learned memory and cores; workers report cores and build memory; placement-history.json retired: a hub.toml setting [placement] history fails to load; seed-history and import-journal added then removed; hub unit requires its socket; e2e spread and history phases |  |
| 12 | `presto-pasta-pin` | `3130acb189229a828da2ce857aad983c2235a4d0` | 2026-11-19 | `worker-agents` | presto-pasta: pin the refused-flow answers on upstream main |  |
| 13 | `replay-pacing` | `a1f5384e362f884cbdbd0a31902fbec809a9f0ad` | 2026-11-19 | `worker-agents` | hub: each client reads the replay at its own pace; publish waits on none |  |
| 14 | `worker-run-lifecycle` | `28da9a4baa53acbe977df46102237e97f70c2876` | 2026-11-19 | `placement`, `replay-pacing` | worker: one pool leases a build's slot and agent together (a running build always holds a slot); every run ends one way, state.json before key, off the runtime; a held build's agent and slot go back before its replay drains; a takeover during a delivery gets the result; an older worker's unconfined build is no longer killed at adoption; upstream's agent and resume tests back inline; e2e drops the pairs cache row and the held busy-Cleanup case |  |
| 15 | `testlog-interest` | `a7c3ef97d0886edbca6c6550df0d7c638141ba4c` | 2026-11-19 | `hub-keeps-builds` | hub: tests rebuild tracing's interest after the capture goes global |  |
| 16 | `staging-need-log` | `4596d89adae1dabef30ca30e69c2025453ac0a96` | 2026-11-19 | `replay-pacing` | hub: log a staging's served Needs once, as it ends, not once per Need |  |
| 17 | `agent-oom-protection` | `a13d2e5992092d44111f0227b429f8e00e95a433` | 2026-11-19 | `placement` | worker: agents outlive their builds' OOM kills, which run at score 0 |  |
| 18 | `nix-conf-writer` | `a5f16260bd326131708386dba4c0352fc2de8d28` | 2026-11-19 | `placement`, `replay-pacing` | hub: one writer for nix.conf, fed by a watch; state tests back inline |  |
| 19 | `session-end-log` | `54af4937fe8a60f8896e3272d3a505ac68f35d1f` | 2026-11-19 |  | hub: log why a worker's session stream ended |  |
| 20 | `loss-evidence` | `91754bcd15a523a5ca937c3863149eba23c3ce3b` | 2026-11-19 | `worker-run-lifecycle`, `nix-conf-writer` | hub: charge a build a run only on evidence that the run ended |  |
| 21 | `session-transport` | `2c884b58ba36ec0f55ba74b2a67176577cf8249d` | 2026-11-19 | `loss-evidence` | worker session: each end sends something every 15 s (half the h2 keepalive; the hub an empty message) and the worker's own messages wait in an outbox, so a live peer is not PINGed out behind bulk on a slow link; keep reading the hub while a build negotiates its inputs with the local daemon; a staging build's dir is removed off the runtime (the heartbeat and outbox changes are undone by session-control-connection) |  |
| 22 | `result-retention` | `bfea147e4304535846f9cd72cc04da092ec34c4e` | 2026-11-19 | `session-transport` | worker: keep a finished result while it is wanted; say when it is gone |  |
| 23 | `clientless-load` | `e1b72d5dd22fd1bd84f027a2da7a593b223bc53c` | 2026-11-19 | `session-transport` | hub: give up a build with no client for the load it holds in placement or for leading the CPU arbiter while a build with a client stays frozen (heartbeat now names the arbiter's frozen builds and leader); cancel a run whose build the hub ended (loss caps, no client, dead session) once its worker lists the key |  |
| 24 | `worker-no-timeout` | `9acd35ee33422a77f585a4e38014c1e4623e46f6` | 2026-11-19 | `worker-agents` | worker: set no running-time limit by default |  |
| 25 | `semantic-core` | `72de3aa1cd4afa9a7987b11060858e3fd0df686d` | 2026-11-19 | `session-transport` | hub: state the farm's meaning as a pure core, with its laws as a property |  |
| 26 | `session-control-connection` | `7116eb0762f3e5e9f44b18f71d9316502ea9881d` | 2026-11-19 | `staging-need-log`, `session-end-log`, `result-retention`, `clientless-load` | worker session: control on a connection of its own (new Control RPC; Session carries only bulk, authenticated by a session id from Register); HTTP/2 keepalive dropped at both ends, TCP keepalive on Session, heartbeat back to 30 s, the outbox and the hub's empty beat removed; a build's tmp dir goes after its first Need; workers predating Control are refused (FAILED_PRECONDITION), so hub and workers deploy together; the refusal names the worker |  |
| 27 | `run-ids` | `60e9e664dc0d3eb44077975851b47cd861174f6c` | 2026-11-19 | `semantic-core`, `session-control-connection` | Number each run, and report the runs a worker holds and lost |  |
| 28 | `canlocal` | `9eca8e13b361a4fd86d21c4bdb1ad916ffbf314c` | 2026-11-19 | `run-ids` | Record each client's canLocal from its Nix's build.json canBuildLocally (false for a build with network), kept out of the dedupe key; the module's patched Nix gains external-builders-can-build-locally.patch (patchNix false now needs all four patches); a build lost in transport too often is no longer declined while a client's Nix would not build it; VM tests read Nix's own build.json |  |
| 29 | `semantic-core-shadow` | `3f3a6199134cec89e72e8906eb250862cb0b63ef` | 2026-11-19 | `canlocal` | hub: run the semantic core beside the hub as a shadow, logging divergences at warn (a panic turns it off); feed it lost runs, final outcomes and required features; a worker now forgets the lost runs its Register reported once the hub takes it; per-call cost independent of waiting builds; core: a finished outcome is final, a suspected worker's runs are freed, a build is kept while its run goes on, a lost mark stays until an outcome |  |
| 30 | `session-failure-bounds` | `88bafc53bbf8bf357edab04149e72771f97ca03a` | 2026-11-19 | `semantic-core-shadow` | worker session: a failed Session counts as a lost session (requeued, a transport loss) and ends the session; both ends beat on both streams every heartbeat and end a session whose peer is silent on either for the silence timeout, a send blocked that long likewise a lost session; bound two tests' waits |  |
| 31 | `client-join-log` | `9c26e96cbd4edecfd39a575105d32454ee9d367a` | 2026-11-19 | `semantic-core-shadow` | Log each client joining and leaving a build, with its number |  |
| 32 | `semantic-core-refusal` | `ccdc355d3485989ae0b06d9cc134b62b97020251` | 2026-11-19 | `client-join-log` | Refuse in the semantic core only when no client could build the key itself; the property test now reaches a lost key's unread outcome; shadow entry points in their own module |  |
| 33 | `loss-policy` | `ee5a6d8bdf3ee86beaf1872ae4bc8cee9e19afeb` | 2026-11-19 | `semantic-core-refusal` | hub: never fail a build for a lost run: at either loss cap each client whose Nix can build it is declined (222), the rest keep waiting; when the hub cannot carry a build (its daemon) such clients are declined too; a declined client gets the log up to its decline point; count each lost session once in transport |  |
| 34 | `refuse-unservable` | `d4178610a93d97fd0c58f5909b65cff05506fc3a` | 2026-11-19 | `loss-policy` | hub: refuse a client whose Nix cannot build what no known worker serves (a fixed-output build counts as such, never declined), else it waits; known workers persisted in a known-workers file beside run-epoch (deleting an entry with the hub stopped decommissions a worker); a queued build no known worker serves is answered and ended |  |
| 35 | `decommission` | `da9cb14d45dfe7d50b277846981c95d1b5a5717e` | 2026-11-19 | `refuse-unservable` | Add tribuchet decommission: retire a worker that is gone for good |  |
| 36 | `refusal-instant` | `1819447ac96d8110f587599916c4c5e496f8eaf9` | 2026-11-19 | `decommission` | Decide each refusal at one instant every refused client waits through |  |
| 37 | `clientless-outcome` | `ba0ec276aed8b5db4def04268eef4c7b1f08a7f0` | 2026-11-19 | `semantic-core-shadow` | hub: never give up a clientless build whose run has its outcome |  |
| 38 | `semantic-core-verdict` | `227c06918782118b4f8e116baf7d2c518dc97c04` | 2026-11-19 | `loss-policy` | hub: give the semantic core a Cannot event for the hub's own verdict; the shadow's per-build maps are reachable only by key (Keyed type), replacing a timed test |  |
| 39 | `hub-verdict` | `cb17c392539e244c228e401e056002eef6778a3d` | 2026-11-19 | `session-failure-bounds`, `refusal-instant`, `semantic-core-verdict` | hub: decide a verdict at one instant under the clients' lock and turn later clients away (they start a build of their own); hold a build whose input the hub's store lacks instead of failing it, until a client of it joins; an unknown daemon message twice or a request that crashed its worker three times now declines clients whose Nix can build it and keeps the rest waiting instead of failing them |  |
| 40 | `lost-key-isolation` | `d166f278752a66e0bb336bb9b8419c157ffb7e56` | 2026-11-19 | `hub-verdict` | hub: run a key whose run was lost alone, and keep that across restarts |  |
| 41 | `refusal-e2e` | `0ce95f2ffb2169a27771da762edcc88cd387dab0` | 2026-11-19 | `hub-verdict` | e2e and container test: expect the refusals of a client whose Nix cannot build a build (daemon cases now use a big-parallel derivation), and of a networked build no known worker serves; DESIGN.md's daemon-threshold and network-wait text updated to match |  |
| 42 | `known-workers` | `79e638de04d16eda16d34a211ad1b52d9c1c6c7c` | 2026-11-19 | `lost-key-isolation` | hub: list the known workers' systems in the nix.conf fragment |  |
| 43 | `fod-attach` | `4706810f9221e16eaf6cd518c484bff9bc9359c3` | 2026-11-19 | `canlocal` | attach: hand no build declaring a content hash back to the client's Nix (can_local false), and print why when a fixed-output build at another path (--check, --rebuild, --repair, git hashing) fails; pass worker exit code 222 on as a failure; empty outputHash as the zero hash, so such builds get network; DESIGN.md records passAsFile outputHash and diverted stores as gaps |  |
| 44 | `staging-report` | `b6c60262954202501bbe50a86d4a45c1871504b3` | 2026-11-19 | `testlog-interest`, `hub-verdict` | Report a build while it is not started, on hub and worker |  |
| 45 | `wallclock-tests` | `173e46f91e06319861a64c992fffe7f6fb161fa7` | 2026-11-19 | `loss-evidence` | tests: three tests no longer race the wall clock under load, the hub's grace deadlines now reading the runtime's clock (the wall clock in production); held-build teardowns wait on their log replay |  |
| 46 | `caps-race` | `1b8b6267353017254ab5c8b0f2fcc93b152024f6` | 2026-11-19 | `decommission` | hub: record a departing worker before it leaves the connected set |  |
| 47 | `build-profile` | `2fdf37e34928ea166568ccb51d67b37eafc90716` | 2026-11-19 | `placement` | Record how each build's parallelism and memory change over its run |  |
| 48 | `unit-parity` | `0bbb1fd546dac6659ab8c6c66ea11a518953693f` | 2026-11-19 | `placement` | worker: builds get Nix's seccomp filter via libseccomp (new dependency), compat ABIs included; each build agent runs as a userdb user (generator now runs for fixed counts too and replaces the declared socket instances; StateDirectory tribuchet/a<i>), not a DynamicUser; the worker refuses to start without systemd 249+ and nss-systemd; VM test of system-call parity with a stock Nix build |  |
| 49 | `auto-spare-agent` | `8c0f1e55ff3950333136b03b050dbf59f9876eff` | 2026-11-19 | `unit-parity` | worker: want a spare agent with agents = "auto" |  |
| 50 | `critical-path` | `5f91a7e6d210f07726a7286bf6a9bcf72f7925bd` | 2026-11-21 | this branch at `fa2ad901b5` | hub: take queued builds by wait plus learned downstream path instead of FIFO (path not persisted; metrics tribuchet_hub_dependants_matched_total, _unmatched_total and tribuchet_hub_below_seconds); requests carry a client (build.json's, else the daemon connection), logged as owner; keep each client's dominant share, logged at dispatch, not yet used to decide |  |
| 51 | `hub-nofile` | `ff23125c1177a22901346faa76672a1aba726785` | 2026-11-21 | this branch at `fa2ad901b5`, `critical-path` | hub: raise the open-file limit to the agents' |  |
| 52 | `dyndrv-producer` | `b71727bc71fb120a641454786c3d7d6a5162db61` | 2026-11-21 | this branch at `fa2ad901b5`, `hub-nofile` | Run a dynamic-derivation producer at most once behind one attach: the worker hands the run's listener over a handoff socket (NixOS handoffSocket, worker.toml handoff-socket and handoff-gid, attach --handoff-socket) and advertises builder-rpc-v0 only with it; attach splices it to the client, declines producers without it, refuses those its Nix cannot build; record gains drv_path; package tests under nextest (300 s cap); dyndrv VM phase on a pinned Nix |  |
| 53 | `memory-admission` | `691f58f46a41a27b43f809a2b08219696a5218ec` | 2026-11-21 | this branch at `fa2ad901b5`, `dyndrv-producer` | hub: admit by learned memory, one build at a time for an unseen key |  |
| 54 | `pairs-freeze-hold` | `43dcfc70471f11e93a6528b9e1f5f91e01768573` | 2026-11-22 | this branch at `8798ce9df0` | e2e: hold the pairs deadline row's leader until the follower is frozen |  |
| 55 | `history-run-profile` | `a5f19548e71ff05058d79dfffde7b1cd94083e4a` | 2026-11-22 | this branch at `fa2ad901b5`, `hub-nofile` | tests: judge a history build's threads over its run, not at one sample |  |
| 56 | `runnable-sleeping-test` | `4622b26553a8a37be6dbc719b09ce5644993063f` | 2026-11-22 | this branch at `8798ce9df0` | arbiter: test that a sleeping thread is not counted runnable |  |
| 57 | `freeze-onset-doc` | `95dcb196d9b086239425bec9fbb66f4bcb4952b4` | 2026-11-22 | this branch at `8798ce9df0` | DESIGN: say when the CPU arbiter freezes a follower |  |
| 58 | `memory-admission-notes` | `c300d6eca25013c64b771714c75059080719869b` | 2026-11-22 | this branch at `8798ce9df0` | DESIGN and e2e notes on memory admission: a kept worker still takes the builds ahead of the kept one; the spread round 0 premise |  |
| 59 | `dyndrv-load-order` | `837e7b265b18a13181a9ed224530ca3f67f96ce3` | 2026-11-22 | this branch at `8798ce9df0` | e2e: judge the dyndrv load by its journal's order, not by the clock |  |
| 60 | `cost-key` | `85e09d7782ae74a16492b5ce1732613088786126` | 2026-11-22 | this branch at `8798ce9df0` | hub: key history by stem and by the content-addressed inputs a build consumes |  |
| 61 | `worker-speed` | `ef11d241360c3a312dc5c645b73dfd3d4ec11582` | 2026-11-22 | `placement` | hub: learn each worker's speed factor and a build's running time on each worker (logged, not yet placed by); record gains a taught table, migrated on the first take, and triggers refusing delete or update of result rows; the hub extends systemd's start timeout (EXTEND_TIMEOUT_USEC) while it opens and migrates its record; record replay tool as an ignored test; start-timeout tests bounded by the hub's CPU |  |
| 62 | `worker-speed-history` | `c85af3261671cfd9019d2d732f08ffcf32f4bd2b` | 2026-11-22 | this branch at `8798ce9df0`, `cost-key`, `worker-speed` | hub: learn a build's critical path in a typical (factor-1) worker's seconds; speed compares runs under history's key (system and stem); a build's seconds on a worker are computed from the current factors when asked, not kept with the queued job; a censored run teaches no speed |  |
| 63 | `e2e-grep-pipefail` | `80012f19449fa051cd6d3063754cc74515e69461` | 2026-11-22 | `refusal-e2e`, `auto-spare-agent` | e2e: read whole journals instead of grep -q under pipefail |  |
| 64 | `farm-writer` | `84fa6780b02915257ae9c6371427f8625190405a` | 2026-11-22 | this branch at `0822dd6cd3` | hub: write the known workers as a farm a nix-grpc-daemon admits by |  |
| 65 | `agent-wait` | `03fd20c8813de756332276a7d3dd8108bd42875e` | 2026-11-22 | this branch at `fd0880fb00` | worker, hub: say what a build waits for in its build agents (unreachable or busy) on the wait and build-not-started lines, and export tribuchet_workers_without_agents; every 10 s the worker sets aside free agents whose socket nothing listens on in /proc/net/unix, so it declares no slot; the worker must share its agents' network namespace (README) |  |
| 66 | `worker-speed-shortest` | `4f61f126d5314d8efec8530e5cc9503456015bc1` | 2026-11-27 | this branch at `8798ce9df0`, `worker-speed-history` | hub: compare two runs' speed only if their mean reaches a second |  |
| 67 | `worker-speed-finish` | `254f4b18c93fdda7a63de6dcf4e3b59ea88bbcab` | 2026-11-27 | this branch at `8798ce9df0`, `worker-speed-shortest` | hub: leave a build where it would finish first, a short one to the slowest |  |
| 68 | `hub-test-tempdir` | `0d41a5b89b5309ba99bc187e7a0cfe59c9915603` | 2026-11-28 |  | hub: a test's state removes its chunk directory when dropped |  |

Every merge's topic exists in this fork as the branch `fork/<topic>`, at the head merged, unless a line below names another branch for it. Such a line reads exactly ``Fork branch of `<topic>`: `<branch>` ``, one per topic, and `integration-status.sh` compares that branch's tips instead.

Fork branch of `session-end-log`: `fix/hub-log-session-end`

The fork's other `fix/*` branches are the heads of open upstream PRs, written on upstream `main`. None is merged here (`git cherry` finds no commit of theirs on this branch), and `git range-diff` pairs none of their commits with one here, but each change is on this branch in another form:

- `fix/chunkstore-orphan-index` (PR 166): `chunkstore-io`'s head commit `2ab48639` has its subject and its rule (at load, drop an index whose pack is gone, for canonical names only), written on that topic's restructured chunk store.
- `fix/chunkstore-lock-scope` (PR 164) and `fix/hub-cache-io-off-runtime` (PR 165, which also carries PR 164's two commits): `chunkstore-io`'s `37da6e88` reworks the same locking more widely (27 files). Here `read_verified` takes no store lock, retire copies survivors after it drops the pins lock, and chunk-store I/O runs off the runtime threads; PR 165's test helper `rt::drives_tasks` is not on this branch.
- `fix/hub-requeue-grace` (PR 160): `hub-keeps-builds`'s `c0d9ec27` keeps a build for its worker through the reconnect grace and hands it back through `take_job_by_key`, which upstream `main` already has and PR 160 also calls, as part of a larger change (43 files to PR 160's 10).
- `fix/worker-unreachable-agents` (PR 159): `worker-agents`'s `6aa80848` adds the optional `Heartbeat.max_jobs` and the 10 s rescan of down agents and of `agent-sockets-dir`, as part of a larger change (40 files to PR 159's 11).

"Stacked on" names the earlier topics whose merged heads the topic's head contains, leaving out any that another of them contains; "this branch at `<sha>`" means the topic sits on that commit of this branch, and the topics after it are the ones that commit does not contain.

The `integration: describe the merged branches` commits only add or update this file and the two scripts in `maintainers/`.

## Regenerating and checking

`maintainers/integration-table.sh [<commit> [<file> | -]]` rewrites the table from the merges: order, topic, head, merge date and "Stacked on" come from history; Description and Upstream PR are kept from each topic's row, and a new topic is named on stderr to be described. It writes nothing and exits 1 when the base is not on the first-parent history; the table header is missing, renamed or repeated; a row does not have seven cells (a `|` in a description) or a row-shaped line stands outside the table; there is no merge; or a merge is an octopus or, but for the landing merge (the merge whose first parent is the "Landing merge first parent"), not "Merge topic '<name>'".

`maintainers/integration-status.sh [<commit>]` (no network; fetch first) reads the INTEGRATION.md committed in `<commit>` (default `HEAD`), not the work tree's, and runs on it the `integration-table.sh` committed in that same commit. A commit that also changes `integration-table.sh` is therefore checked by its own regenerator, and one that breaks it (one that just echoes its input, say) passes whatever its table says: a change to `integration-table.sh` must be reviewed itself. Any difference between the committed file and the regenerated one is printed as a diff and fails the check, as does a refusal of `integration-table.sh`; the regenerator is the one place that decides the derived columns. It then prints for each topic the local and `fork/` tips of its branch (the topic's name, or the one a "Fork branch of" line names) and whether each is UP-TO-DATE, BEHIND (n commits), REWRITTEN or MISSING. It exits 1 if anything is not up to date or the table differs.

The landing merge is the merge on the first-parent history whose first parent is the "Landing merge first parent". `integration-status.sh` checks that its second parent holds the "Landing merge upstream `main`" (which must be in `origin/main`) and every head under "Drafts" and "Other heads", that each merge on its first-parent line above that upstream `main` takes only commits one of them holds, and that each draft's branch is at its head, as for a topic; a topic whose branch is a draft is checked as the draft. The script checks only that what this file names is held; it does not check that the "Drafts" table is complete or that the landing's upstream `main` is current. Both are checked at each landing, outside the script: the table against the open pull requests listed by `gh pr list --repo Mic92/tribuchet --author ConnorBaker --state open`, less those under "Not merged", and the "Landing merge upstream `main`" commit (`58306321` at this landing) against `origin/main` after `git fetch origin main`. Its limit: a head that another listed head holds can be left out of the tables without a refusal, since its commits are still held; only that check of the table at landing finds it.
