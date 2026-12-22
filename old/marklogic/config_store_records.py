"""What the live code did with MarkLogic store records, cut from
`lux_pipeline/config.py` and `lux_pipeline/config_schema.py` when the store
moved here: pieces to put back, not a module that runs. ../README.md says
where each goes."""

# --- lux_pipeline/config_schema.py ------------------------------------------------
# With "marklogic" in RECORD_TYPES, KEYS, TEMPLATES and the `disabled` loop, and
# "marklogic" and "ml" in DEFAULT_KINDS.

MARKLOGIC = {
    "name": _NAME,
    "type": _TYPE,
    "storeClass": _k("class", "The store.", default="storage.marklogic.rest.MarkLogicStore"),
    "rest": _k("url", "The REST endpoint.", required=True),
    "search": _k("url", "The search endpoint.", required=True),
    "sparql": _k("url", "The SPARQL endpoint.", required=True),
    "xquery": _k("url", "Not read: the eval endpoint of MarkLogicStore.do_eval, which was removed.",
                 unused=True),
    "auth": _k("dict", "How to authenticate: type and credentials.", required=True),
    "database": _k("str", "The content database (default lux-content)."),
    "verify_ssl": _k("bool", "Whether to verify TLS certificates (default true)."),
    "apps": _k("str", "Read by the MarkLogic store."),
}


# --- lux_pipeline/config.py, class Config -------------------------------------------
# With `self.marklogic_stores = {}`, "marklogic" in `self.defaults` and
# DISABLEABLE, `handle_config_record` filing a "marklogic" record there by its
# name (and taking "ml" as the default record's name for "marklogic"), `forget`
# dropping one, and `instantiate_all` calling this for each.


class Config:
    def instantiate_ml(self, key):
        if not key or not key in self.marklogic_stores:
            raise ValueError("No such marklogic store config")
        else:
            cfg = self.marklogic_stores[key]
        if "store" in cfg and cfg["store"] is not None:
            return cfg

        cfg["all_configs"] = self
        tmp_cfg = self.merge_configs(cfg, self.defaults["marklogic"])
        clss = tmp_cfg.get("storeClass", "storage.marklogic.rest.MarkLogicStore")
        clso = importObject(clss)
        cfg["store"] = clso(tmp_cfg)
        return cfg
