use super::*;

/// R1: a build's drvPath is a `drv_path` row by its id and key, in a new
/// record and in one written before the table; a build without one has
/// none.
#[test]
fn a_drv_path_row_is_recorded_in_a_record_of_either_age() {
    for old in [false, true] {
        let (_dir, path) = nowhere();
        if old {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            run(&path, &format!("{TABLE}; PRAGMA user_version = 2;"));
        }
        let (record, _used) = opened(&path);
        let of = Of {
            build: "b",
            key: "k",
            ..Of::default()
        };
        let drv = "/nix/store/00000000000000000000000000000000-p.drv";
        record.drv_path(&of, Some(drv));
        record.drv_path(&of, None);
        closed(&record);
        let conn = Connection::open(&path).unwrap();
        let sql = "SELECT count(*), max(id || ' ' || key || ' ' || drv_path) FROM drv_path";
        let got: (i64, Option<String>) = conn
            .query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        let want = (1, Some(format!("b k {drv}")));
        assert_eq!(
            got, want,
            "old {old}: the drv_path rows (none: no row recorded)"
        );
    }
}
