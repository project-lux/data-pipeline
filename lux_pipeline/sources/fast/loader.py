"""FAST: MARCXML records from a ZIP archive.

Dormant and unfinished: no live configuration names a fast source, and
FastMapper.transform returns nothing. Not configured; not runnable as is.
"""

import logging
from lux_pipeline.process.base.loader import Loader
import zipfile
from lxml import etree
from lux_pipeline.process.utils import safe_xml

logger = logging.getLogger("lux_pipeline")

class FastLoader(Loader):
    """Loads the MARC21 records of the ``.marcxml`` files in a ZIP archive,
    leaving out deleted ones, into the datacache.

    Attributes:
        in_path (str): the ZIP archive (``dumpFilePath``, used as given).
        out_cache: the source's datacache.

    It does not call ``Loader.__init__``, so nothing else a Loader has is set.
    """

    def __init__(self, config):

        """
        Initializes the FastLoader with the provided configuration.

        Args:
            config (dict): A dictionary containing required paths and cache settings.
                - "dumpFilePath" (str): Local path to the ZIP archive.
                - "datacache" (dict-like): Storage for parsed records.
        """

        self.in_path = config["dumpFilePath"]
        self.out_cache = config["datacache"]

    def load(self):

        """
        Loads MARCXML records from the ZIP archive, processes them, and stores them in the cache.

        The method iterates through XML files in the ZIP, extracts relevant MARC21 records,
        and filters out records marked as "deleted" in field 682. It then stores the processed
        records in `out_cache`, keyed by control field 001 less its ``fst`` and leading zeros.

        Processing steps:
        - Open and read ZIP file.
        - Extract MARCXML files.
        - Parse XML, locate records.
        - Skip records marked as deleted.
        - Store valid records in the cache.
        - Commit the cache changes.

        A missing or corrupt ZIP file, or a file that is not XML, is logged
        as an error, not raised.
        """

        nss = {"mx": "http://www.loc.gov/MARC21/slim"}
        records_processed = 0

        try:
            with zipfile.ZipFile(self.in_path, "r") as fh:
                for fn in fh.namelist():
                    if not fn.endswith(".marcxml"):
                        continue

                    logger.info(f"Processing file: {fn}")
                    with fh.open(fn) as f:
                        try:
                            tree = safe_xml.parse(f)
                            root = tree.getroot()

                            for record in root.findall(".//mx:record", namespaces=nss):
                                control_001 = record.find('.//mx:controlfield[@tag="001"]', namespaces=nss)
                                df682 = record.findall(".//mx:datafield[@tag='682']", namespaces=nss)

                                # Skip deleted records (a 682 $i saying so)
                                deleted = False
                                for df in df682:
                                    subfield_i = df.find(".//mx:subfield[@code='i']", namespaces=nss)
                                    delete_text = (subfield_i.text or "") if subfield_i is not None else ""
                                    if "deleted" in delete_text.lower():
                                        deleted = True
                                        break
                                if deleted:
                                    continue

                                if control_001 is not None and control_001.text:
                                    ident = control_001.text
                                    if "fst" in ident:
                                        ident = ident.split("fst")[-1]
                                    ident = ident.lstrip("0")

                                    self.out_cache[ident] = {"xml": etree.tostring(record, encoding="unicode")}
                                    records_processed += 1
                                else:
                                    logger.warning(f"FAST record in {fn} is missing an identifier.")

                        except etree.XMLSyntaxError as e:
                            logger.error(f"Error parsing XML in {fn}: {e}")

            if records_processed > 0:
                self.out_cache.commit()
                logger.info(f"Successfully loaded {records_processed} records into cache.")
            else:
                logger.warning("No valid records were processed.")

        except (zipfile.BadZipFile, FileNotFoundError) as e:
            logger.error(f"Failed to open ZIP file {self.in_path}: {e}")
