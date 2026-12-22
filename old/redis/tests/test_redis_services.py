"""`lux initialize`'s and `lux testinstall`'s tests with Redis, from
tests/test_cli_initialize.py, whose helpers (`init`, `fake_checkout`,
`local_override`, `run_testinstall`) and imports they need."""


def test_no_redis_moves_the_maps_to_postgres_and_stays_moved(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(_services, "probe_redis", lambda h, p, timeout=5: (_ for _ in ()).throw(ConnectionError("refused")))
    root = tmp_path / "inst"
    init([str(root), "--no-redis"])
    out = capsys.readouterr().out
    cc = root / "config_cache"
    assert json.load(open(cc / "map_networkmap.json")) == {
        "name": "networkmap", "type": "map", "storeClass": "storage.idmap.postgres.NetworkOperationMap"}
    assert not (cc / "map_redirects.json").exists()
    assert "networkmap: map_networkmap.json -> storage.idmap.postgres.NetworkOperationMap" in out
    assert "redirects: removed map_redirects.json" in out
    assert "start or configure" not in out
    cfgs = Config(basepath=str(root))
    assert initialize.redis_maps(cfgs) == [] and "redirects" not in cfgs.map_stores
    # a rerun neither asks nor puts the Redis sample back
    init([str(root)])
    out = capsys.readouterr().out
    assert "redis: not used by this configuration" in out
    assert not (cc / "map_redirects.json").exists() and "added the missing samples" not in out


def test_redis_question_at_a_tty(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    asked = []
    answers = iter(["y"])
    monkeypatch.setattr("builtins.input", lambda q: asked.append(q) or next(answers))
    init([str(tmp_path / "a"), "--no-create-db", "--no-home-dotenv"])
    assert asked == ["The maps networkmap, redirects are kept in Redis, which is running. "
                     "Keep using Redis for them? (no: Postgres instead) [y/N] "]
    assert json.load(open(tmp_path / "a" / "config_cache" / "map_networkmap.json"))["storeClass"].endswith("redis.NetworkOperationMap")
    assert "start or configure" not in capsys.readouterr().out
    # no: moved; and --redis keeps them without asking
    asked.clear()
    answers = iter(["n"])
    init([str(tmp_path / "b"), "--no-create-db", "--no-home-dotenv"])
    assert len(asked) == 1
    assert json.load(open(tmp_path / "b" / "config_cache" / "map_networkmap.json"))["storeClass"].endswith("postgres.NetworkOperationMap")
    asked.clear()
    init([str(tmp_path / "c"), "--redis", "--no-create-db", "--no-home-dotenv"])
    assert asked == []
    assert (tmp_path / "c" / "config_cache" / "map_redirects.json").exists()


def test_moving_maps_in_a_checkout(tmp_path, capsys):
    """The build machine's maps: a Redis idmap and reference map move to
    their Postgres stores, record_refs (a MultiMap) is removed, and the
    edits are local overrides: neither the installed checkout nor the
    source is written."""
    src = fake_checkout(tmp_path / "checkout")
    cc = src / "system" / "config_cache"
    json.dump({"name": "maps", "type": "config", "base_dir": "pipeline-configs/subs",
               "datacacheClass": "storage.cache.filesystem.FsCache", "tabletype": "cache"}, open(cc / "maps.json", "w"))
    mc = src / "subs" / "maps_cache"
    mc.mkdir()
    records = {"map_networkmap.json": {"name": "networkmap", "storeClass": "storage.idmap.redis.NetworkOperationMap", "db": 2},
               "map_recrefs.json": {"name": "record_refs", "storeClass": "storage.idmap.redis.MultiMap", "db": 8},
               "map_allrefs.json": {"name": "all_refs", "storeClass": "storage.idmap.redis.ReferenceMap", "host": "r", "port": 1},
               "map_odd.json": {"name": "odd", "storeClass": "storage.idmap.redis.RedisDictValue"}}
    for fn, rec in records.items():
        json.dump({"type": "map", **rec}, open(mc / fn, "w"))
    root = tmp_path / "inst"
    init([str(root), "--configs", str(src), "--no-redis"])
    out = capsys.readouterr().out
    installed = root / "pipeline-configs" / "subs" / "maps_cache"
    assert sorted(p.name for p in installed.iterdir()) == sorted(records)      # the checkout unwritten
    assert all(json.load(open(installed / fn)) == {"type": "map", **rec} for fn, rec in records.items())
    assert local_override(root, "map_networkmap") == {
        "storeClass": "storage.idmap.postgres.NetworkOperationMap", "db": None}
    assert local_override(root, "map_allrefs") == {
        "storeClass": "storage.idmap.postgres.ReferenceMap", "host": None, "port": None}
    assert (root / "local" / "map_recrefs.json").read_text() == "null\n"
    # as lux reads them here
    cfgs = Config(basepath=str(root / "pipeline-configs" / "system"))
    assert cfgs.map_stores["all_refs"] == {"type": "map", "name": "all_refs",
                                           "storeClass": "storage.idmap.postgres.ReferenceMap"}
    assert cfgs.map_stores["networkmap"]["storeClass"] == "storage.idmap.postgres.NetworkOperationMap"
    assert "record_refs" not in cfgs.map_stores
    assert "odd: left in Redis (RedisDictValue has no Postgres store)" in out
    # a rerun moves nothing twice: only the map with no Postgres store is left
    capsys.readouterr()
    init([str(root), "--no-redis"])
    out = capsys.readouterr().out
    assert "networkmap:" not in out and "all_refs:" not in out and "record_refs:" not in out
    assert "odd: left in Redis" in out
    assert sorted(p.name for p in mc.iterdir()) == sorted(records)            # the source untouched
    assert json.load(open(mc / "map_networkmap.json"))["storeClass"].endswith("redis.NetworkOperationMap")


def test_testinstall_redis_down_is_a_warning_not_a_failure(tmp_path, monkeypatch, capsys):
    root = tmp_path / "inst"
    init([str(root)])
    capsys.readouterr()
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    monkeypatch.setattr(_services, "probe_redis", lambda h, p, timeout=5: (_ for _ in ()).throw(ConnectionError("no redis")))
    monkeypatch.setattr(Config, "get_idmap", lambda self: (_ for _ in ()).throw(ConnectionError("no idmap")))
    with pytest.raises(SystemExit):
        run_testinstall(cwd=root, monkeypatch=monkeypatch)
    lines = capsys.readouterr().out.splitlines()
    assert lines[5] == "WARN  redis reachable: ConnectionError: no redis (not required)"
    assert lines[6].startswith("FAIL  idmap reachable")           # it carried on past redis
