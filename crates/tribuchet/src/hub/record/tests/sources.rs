use super::*;

/// A run's sources are a `source` row beside its result, and the hub
/// that opens the record next expects a build of the same sources by
/// their runs, as the first did.
#[test]
fn sources_survive_a_restart_in_the_record() {
    let (_dir, path) = nowhere();
    let (record, used) = opened(&path);
    let build = named("program-observation.json");
    let of = Of {
        build: "b",
        key: "k",
        sources: Some("big"),
        ..Of::default()
    };
    record.result(&used, &build, 0, &ran(4000), &of, ("a", true));
    closed(&record);
    let live = used.expected_of(&build, Some("big"));
    let (next, folded) = opened(&path);
    closed(&next);
    let read = folded.expected_of(&build, Some("big"));
    assert_eq!((live.level.name(), read.level.name()), ("source", "source"));
    assert_eq!(read, live);
}
