"""Not configured; not runnable (``requests`` is not imported, and what it
finds is never stored).

It reads no dump: it walks the Wikidata records in use and asks NDL for
each P349 (NDL authority) identifier they name."""

import logging

logger = logging.getLogger("lux_pipeline")


class JapanDereferencer(object):

    def __init__(self, config):
        self.config = config
        self.configs = config['all_configs']

    def load(self, slice, max_slice):
        wd_rc = self.configs['wikidata']['recordcache']
        wd_dc = self.configs['wikidata']['datacache']
        jsh_dc = self.configs['japansh']['datacache']
        jna_dc = self.configs['japan']['datacache']

        jna_f = self.configs['japan']['fetcher']
        jsh_f = self.configs['japansh']['fetcher']

        for key in wd_rc.iter_keys():
            dk = self.configs.split_qua(key)[0]
            rec = wd_dc[dk]
            if 'P349' in rec['data']:
                logger.debug(dk)
                # Try and fetch from na first
                for ident in rec['data']['P349']:
                    uri = f"http://id.ndl.go.jp/auth/ndlna/{ident}.json"
                    resp = requests.get(uri, allow_redirects=False)
                    if resp.status_code == 200:
                        # we have it
                        pass
                    else:
                        # XXX Try sh -- never written. Left unimplemented
                        # rather than left as a SyntaxError that stops the
                        # whole package from being imported.
                        pass
