"""`Component`, the root under the configured components' base classes
(`Mapper`, `Fetcher`, `Loader`, `Reconciler`, and Wikidata's
`WdConfigManager`).

Each of those bases takes the source record's `config` and calls
``super().__init__(config)`` first, so a class with several of them as
bases (`WdMapper`, `WdLoader`, `WdReconciler`) runs every base's
``__init__`` with one ``super().__init__(config)``, in the reverse of its
MRO. `Component` ends the chain: ``object.__init__`` takes no arguments."""


class Component:
    def __init__(self, config):
        pass
