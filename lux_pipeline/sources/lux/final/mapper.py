import logging
import os
import re
from urllib.parse import quote, unquote, urlparse, urlunparse

import ujson as json

from lux_pipeline.log import about_record, event
from lux_pipeline.process.base.mapper import Mapper
from lux_pipeline.process.reidentifier import Reidentifier
from lux_pipeline.process.utils.mapper_utils import test_birth_death
from lux_pipeline.storage.lmdb.base import JsonLmdb

logger = logging.getLogger("lux_pipeline")


class Cleaner(Mapper):
    def __init__(self, config):
        Mapper.__init__(self, config)

        self.configs = config["all_configs"]
        self.globals = self.configs.globals
        self.wikimedia = self.configs.external["wikimedia"]

        self.trash_non_yale_images = config.get("trash_non_yale_images", True)

        idmap = self.configs.get_idmap()

        self.reidentifier = Reidentifier(self.configs, idmap)
        self.idmap = idmap
        self.metatypes = {}
        self.metatype_yuid_cache = {}

        fn = os.path.join(self.configs.data_dir, "metatypes.json")
        if os.path.exists(fn):
            with open(fn) as fh:
                data = fh.read()
            self.metatypes = json.loads(data)

        # Look for LLM Parsed Person names: optional, and most installations
        # have none, so its absence is not logged
        fn = os.path.join(self.configs.indexes_dir, "yuid_personname.lmdb")
        if os.path.exists(fn):
            self.llm_person_names = JsonLmdb.open(
                fn, "r", readahead=False, writemap=True
            )
        else:
            self.llm_person_names = None


    def use_idmap(self, idmap):
        """Read `idmap` from now on, the reidentifier too: merge hands over
        the map's snapshot (`storage/idmap/snapshot`) and gives the live
        map back when it is done."""
        self.idmap = idmap
        self.reidentifier.idmap = idmap
        # a batch prefetched from the other map is not this one's answer
        self.reidentifier.batch = {}

    def get_commons_license(self, img):
        # Can't store reidentified version as it would need a YUID
        # And YUIDs must be UUIDs - no way to look up fn->yuid
        # without stuffing them in the idmap, and that would be a waste

        if not img in self.wikimedia["recordcache"]:
            if not img in self.wikimedia["datacache"]:
                data = self.wikimedia["fetcher"].fetch(img)
                if data and type(data) is dict:
                    self.wikimedia["datacache"][img] = data
                else:
                    return None
            else:
                data = self.wikimedia["datacache"][img]
            la = self.wikimedia["mapper"].transform(data, "")
            if not la:
                self.wikimedia["recordcache"][img] = {"data": {}, "identifier": img}
                return None
            else:
                self.wikimedia["recordcache"][img] = la
        else:
            la = self.wikimedia["recordcache"][img]
            if not la["data"]:
                return None
        # thankfully reidentify is fast, so just do it every time
        la2 = self.reidentifier._reidentify(la, "DigitalObject", True)
        return la2

    # what says in a Commons file's name that it is a crop of another:
    # Name_(cropped).jpg, Name_(cropped_1).jpg, Name_[cropped].jpg, Name_cropped.jpg
    CROPPED = re.compile(r"_*(?:[(\[][^()\[\]]*cropped[^()\[\]]*[)\]]|cropped)")

    @staticmethod
    def commons_name(fn):
        """The file name in a Commons URL as names are compared."""
        return unquote(fn).strip().replace(" ", "_").lower()

    def process_images(self, data):
        if "representation" in data:
            # Try and manage wikimedia images all at once

            all_reps = data["representation"][:]
            commons = {}    # a Commons file's name -> the access points kept for it
            ap_reps = {}
            for rep in all_reps:
                try:
                    apid = rep["digitally_shown_by"][0]["access_point"][0]["id"]
                except:
                    # trash it
                    continue

                # Munge stupid wikimedia image URLs
                if "commons.wikimedia.org/wiki/special:filepath" in apid.lower():
                    if apid.startswith("http:"):
                        apid = apid.replace("http://", "https://")
                    url, fn = apid.rsplit("/", 1)
                    # Special:FilePath isn't case sensitive so normalize to all lower
                    url = url.lower()

                    if "?" in fn:
                        # strip ?width=n (etc)
                        fn = fn.rsplit("?", 1)[0]
                    elif "%3fwidth=" in fn:
                        fn = fn.rsplit("%3fwidth=", 1)[0]
                    fn = fn.replace("%20", "_")
                    if not "%" in fn:
                        fn = quote(fn.strip())

                    if fn:
                        # Now look up license etc
                        try:
                            do = self.get_commons_license(fn)
                        except:
                            event(
                                "maps", f"Failed to get WM license for {data.get('id', '????')}",
                                failure="image_license", uri=data.get("id"), image=fn)
                            do = None
                        del rep["digitally_shown_by"]
                        if do:
                            rep["digitally_shown_by"] = [do["data"]]
                        else:
                            continue
                        commons.setdefault(self.commons_name(fn), []).append(apid)
                elif self.trash_non_yale_images and not "yale.edu" in apid.lower():
                    # Trash them as we can't validate licenses
                    continue

                if not apid in ap_reps:
                    ap_reps[apid] = rep

            # Prefer a cropped image: drop its uncropped original
            for name in commons:
                original = self.CROPPED.sub("", name)
                if original != name:
                    for apid in commons.get(original, ()):
                        ap_reps.pop(apid, None)

            data["representation"] = []
            for v in ap_reps.values():
                data["representation"].append(v)

    def process_names(self, data):
        primary = self.globals["primaryName"]  # 300404670
        sortName = self.globals["sortName"]  # 300451544
        displayName = self.globals["displayName"]  # 300404669
        primaryType = {
            "id": primary,
            "type": "Type",
            "_label": "Primary Name",
            "equivalent": [
                {
                    "id": "http://vocab.getty.edu/aat/300404670",  # FIXME: use global
                    "type": "Type",
                    "_label": "Final: Primary Name",
                }
            ],
        }
        sortType = {
            "id": sortName,
            "type": "Type",
            "_label": "Sort Name",
            "equivalent": [
                {
                    "id": "http://vocab.getty.edu/aat/300451544",  # FIXME: use global
                    "type": "Type",
                    "_label": "Final: Sort Title",
                }
            ],
        }

        displayType = {
            "id": displayName,
            "type": "Type",
            "_label": "Display Name",
            "equivalent": [
                {
                    "id": "http://vocab.getty.edu/aat/300404669",  # FIXME: use global
                    "type": "Type",
                    "_label": "Final: Display Name",
                }
            ],
        }

        alternateName = self.globals["alternateName"]  # 300264273
        alternateTitle = self.globals["alternateTitle"]  # 300417227
        translatedTitle = self.globals["translatedTitle"]  # 300417194
        officialName = self.globals["officialName"]  # 300404686

        english = self.globals["lang_en"]
        spanish = self.globals["lang_es"]
        french = self.globals["lang_fr"]
        german = self.globals["lang_de"]
        dutch = self.globals["lang_nl"]
        chinese = self.globals["lang_zh"]

        lang_en_js = {
            "id": english,
            "type": "Language",
            "_label": "English",
            "equivalent": [
                {
                    "id": "http://vocab.getty.edu/aat/300388277",
                    "type": "Language",
                    "_label": "English",
                }
            ],
        }

        # displayName = self.globals['displayName'] # 300404669
        # original title # 300417204
        # HTML # 300266021
        # published title # 300417206
        # common name # 300404687

        # Trash temporary names, ensure primary name
        # ensure one sortName, prefer unit given sort name, then english primary name,
        #     then primary name with no language, otherwise first primary name, whatever that is
        # ensure no primary+alternate name

        # If the record is a Person, then check the LLM parsed name LMDB
        # Structure from the LLM:
        # {
        #  "first_name": "Roger",
        #  "last_name": "King",
        #  "middle_names": ["A."],
        #  "middle_initials": [],
        #  "birth_year": 1945,
        #  "death_year": null,
        #  "titles": [],
        #  "extra_info": []
        # }

        llm_sortname = None
        llm_primaryname = None
        if data["type"] == "Person":
            pname = {}
            my_uuid = data["id"].rsplit("/", 1)[-1]
            try:
                pname = self.llm_person_names[my_uuid]
            except:
                # check primary name value
                for n in data.get("identified_by", []):
                    if (
                        n["type"] == "Name"
                        and "classified_as" in n
                        and "content" in n
                        and primary in [x.get("id", "") for x in n["classified_as"]]
                    ):
                        nm = n["content"].strip()
                        try:
                            pname = self.llm_label_person_names[nm]
                        except:
                            pname = {}
                        break

            if pname:
                # test birth and death as well
                first = pname.get("first_name", "")
                last = pname.get("last_name", "")
                birth = str(pname.get("birth_year", ""))
                death = str(pname.get("death_year", ""))

                if not last or not first:
                    logger.debug(f"Missing either last or first name for {my_uuid}")
                else:
                    try:
                        middle = " ".join(pname.get("middle_names", [])).strip()
                    except:
                        middle = ""
                    if not middle:
                        try:
                            middle = " ".join(pname.get("middle_initials", [])).strip()
                        except:
                            middle = ""
                    if middle:
                        middle += " "

                    if birth and death:
                        birthdeath = f"({birth}-{death})"
                    elif birth:
                        birthdeath = f"({birth}-)"
                    elif death:
                        birthdeath = f"(-{death})"
                    else:
                        birthdeath = ""
                    llm_sortname_val = f"{last}, {first} {middle}{birthdeath}".strip()
                    llm_primaryname_val = f"{first} {middle}{last}".strip()

                    llm_primaryname = {
                        "type": "Name",
                        "content": llm_primaryname_val,
                        "classified_as": [primaryType],
                        "language": [lang_en_js],
                    }
                    llm_sortname = {
                        "type": "Name",
                        "content": llm_sortname_val,
                        "classified_as": [sortType],
                        "language": [lang_en_js],
                    }

                    data["identified_by"] = [
                        llm_primaryname,
                        llm_sortname,
                        *data.get("identified_by", []),
                    ]

                if birth and "born" not in data:
                    # add birth year
                    dn = {
                        "type": "Name",
                        "content": birth,
                        "classified_as": [displayType],
                    }
                    if len(birth) != 4:
                        # 0 pad it
                        birth = birth.zfill(4)
                    ts = {
                        "type": "TimeSpan",
                        "begin_of_the_begin": f"{birth}-01-01T00:00:00",
                        "end_of_the_end": f"{birth}-12-31T23:59:59",
                    }
                    ts["identified_by"] = [dn]
                    b = {"type": "Birth", "timespan": ts}
                    data["born"] = b

                if death and "died" not in data:
                    # add death year
                    dn = {
                        "type": "Name",
                        "content": death,
                        "classified_as": [displayType],
                    }
                    if len(death) != 4:
                        # 0 pad it
                        death = death.zfill(4)
                    ts = {
                        "type": "TimeSpan",
                        "begin_of_the_begin": f"{death}-01-01T00:00:00",
                        "end_of_the_end": f"{death}-12-31T23:59:59",
                    }
                    ts["identified_by"] = [dn]
                    d = {"type": "Death", "timespan": ts}
                    data["died"] = d

        if "identified_by" in data:
            lang_names = {}
            remove = []
            # invert the names into languages then primary / not primary
            for nm in data["identified_by"]:
                if nm["type"] == "Name":
                    # FIXME: Test for 'language': [{'type': 'Language', '_label': 'und'}]
                    langs = [
                        x.get("id", None) for x in nm.get("language", [{"id": None}])
                    ]
                    val = nm.get("content", "")
                    val = val.strip()
                    if not val:
                        remove.append(nm)
                    else:
                        for l in langs:
                            try:
                                lang_names[l].append(nm)
                            except:
                                lang_names[l] = [nm]
            if remove:
                for r in remove:
                    data["identified_by"].remove(r)

            # Now set a primary name for each language (including no language)
            # Ensure no alternate and primary

            sort_name_langs = {}
            primary_name_langs = {}

            # lang_names = {None: [{pn}, {sn}]}

            for lang, nms in lang_names.items():
                has_sort = False
                primaryNameVals = []
                for nm in nms:
                    cxns = [x.get("id", None) for x in nm.get("classified_as", [])]
                    if None in cxns:
                        logger.debug(f" ---> {data['id']} has {nm['classified_as']} name cxns")
                    if primary in cxns and alternateName in cxns:
                        if primaryNameVals:
                            # make it alternate
                            rem = None
                            for c in nm["classified_as"]:
                                if c["id"] == primary:
                                    rem = c
                                    break
                            nm["classified_as"].remove(rem)
                        else:
                            # make it primary
                            rem = None
                            for c in nm["classified_as"]:
                                if c["id"] == alternateName:
                                    rem = c
                                    break
                            nm["classified_as"].remove(rem)
                            primaryNameVals.append(nm)
                    elif primary in cxns:
                        primaryNameVals.append(nm)
                    if sortName in cxns:
                        try:
                            sort_name_langs[lang].append(nm)
                        except:
                            sort_name_langs[lang] = [nm]

                # primaryNameVals = [{pn}]
                # sort_name_langs[None] = [{sn}]

                if not primaryNameVals:
                    if len(nms) == 1:
                        candidates = nms
                    else:
                        # FIXME: Any other heuristics here to make a better guess?
                        candidates = []
                        for nm in nms:
                            cxns = [
                                x.get("id", None) for x in nm.get("classified_as", [])
                            ]
                            if not cxns:
                                candidates.insert(0, nm)
                            else:
                                if officialName in cxns:
                                    candidates = [nm]
                                    break
                                alt = False
                                for a in [
                                    alternateName,
                                    alternateTitle,
                                    translatedTitle,
                                ]:
                                    if a in cxns:
                                        # Don't add explicit alternates
                                        alt = True
                                        break
                                if not alt:
                                    candidates.append(nm)
                        # Shorter makes for a better web page title?

                        candidates.sort(key=lambda x: len(x["content"]))
                        # Places have "names" of the two letter code that are worse than longer ones
                        if len(candidates) > 1 and data["type"] == "Place":
                            if len(candidates[0]["content"]) < 3:
                                candidates = candidates[1:] + [candidates[0]]

                    if not candidates:
                        # Everything was bad :(
                        target = nms[0]
                        done = False
                        cxns = [
                            x.get("id", None) for x in target.get("classified_as", [])
                        ]
                        for a in [alternateName, alternateTitle, translatedTitle]:
                            if a in cxns:
                                # Gah. Overwrite. We need a primary name
                                target["classified_as"] = [primaryType]
                                done = True
                        if not done:
                            if not "classified_as" in target:
                                target["classified_as"] = []
                        target["classified_as"].append(primaryType)
                    else:
                        target = candidates[0]
                        if not "classified_as" in target:
                            target["classified_as"] = []
                        else:
                            # remove alternate if present
                            remove = []
                            for cx in target["classified_as"]:
                                if "id" in cx and cx["id"] in [
                                    alternateName,
                                    alternateTitle,
                                ]:
                                    remove.append(cx)
                            for r in remove:
                                target["classified_as"].remove(r)

                        target["classified_as"].append(primaryType)
                    primaryNameVals = [target]
                    primary_name_langs[lang] = target
                elif len(primaryNameVals) > 1:
                    # pick shortest, and de-primary the others
                    # if llm, then just pick it by leaving it first
                    if not llm_primaryname:
                        primaryNameVals.sort(key=lambda x: len(x["content"]))
                        if len(primaryNameVals) > 1 and data["type"] == "Place":
                            if len(primaryNameVals[0]["content"]) < 3:
                                primaryNameVals = primaryNameVals[1:] + [
                                    primaryNameVals[0]
                                ]

                        # test for acronyms... prefer Great Britain to GB,
                        #   International Businesss Machines to IBM
                        if primaryNameVals[0]["content"].isupper():
                            acrs = []
                            other = []
                            for p in primaryNameVals:
                                if p["content"].isupper():
                                    acrs.append(p)
                                else:
                                    other.append(p)
                            primaryNameVals = other
                            primaryNameVals.extend(acrs)

                    for nm in primaryNameVals[1:]:
                        if len(nm["classified_as"]) == 1:
                            del nm["classified_as"]
                        else:
                            remove = []
                            for cx in nm["classified_as"]:
                                if "id" in cx and cx["id"] == primary:
                                    remove.append(cx)
                            for r in remove:
                                nm["classified_as"].remove(r)
                    primary_name_langs[lang] = primaryNameVals[0]
                else:
                    primary_name_langs[lang] = primaryNameVals[0]

            # This will pick LLM sort by default as it's first in the list
            if sort_name_langs:
                if len(sort_name_langs) == 1:
                    sort_name = list(sort_name_langs.values())[0][0]
                elif english in sort_name_langs:
                    sort_name = sort_name_langs[english][0]
                elif None in sort_name_langs:
                    sort_name = sort_name_langs[None][0]
                else:
                    sort_name = list(sort_name_langs.values())[0][0]
                # remove sort name from any extra sort names
                for v in sort_name_langs.values():
                    for n in v:
                        if n is not sort_name:
                            remove = []
                            for cx in n["classified_as"]:
                                if "id" in cx and cx["id"] == sortName:
                                    remove.append(cx)
                            for r in remove:
                                n["classified_as"].remove(r)
            else:
                # get english primary name
                if english in primary_name_langs:
                    target = primary_name_langs[english]
                elif None in primary_name_langs:
                    target = primary_name_langs[None]
                elif primary_name_langs:
                    target = list(primary_name_langs.values())[0]
                else:
                    # no primary names, just skip
                    target = {}
                if "classified_as" in target:
                    target["classified_as"].append(sortType)

        if (
            (not "identified_by" in data or not data["identified_by"])
            and "_label" in data
            and data["_label"]
        ):
            # copy label to name
            data["identified_by"] = [
                {
                    "type": "Name",
                    "content": data["_label"],
                    "classified_as": [primaryType],
                }
            ]
        elif (
            not "identified_by" in data
            and data["type"] == "DigitalObject"
            and len(data.keys()) == 4
        ):
            # bad record ... just a pointer to some other URI (id, type, _label, equivalent)
            return None
        elif (
            not "identified_by" in data
            or not data["identified_by"]
            or (
                len(data["identified_by"]) == 1
                and not data["identified_by"][0].get("content", "")
            )
        ):
            # Uh oh :(
            logger.debug(f"record with no names: {data}")
            data["identified_by"] = [
                {
                    "type": "Name",
                    "classified_as": [primaryType],
                    "content": f"Unnamed {data['type']}",
                }
            ]

        # Now sort names

        def score_name(nm):
            # english, spanish, french, others
            # primary first
            if nm["type"] == "Identifier":
                return 0
            cxns = [x["id"] for x in nm.get("classified_as", []) if "id" in x]
            langs = [x["id"] for x in nm.get("language", []) if "id" in x]
            if english in langs:
                t = 100
            elif spanish in langs:
                t = 90
            elif french in langs:
                t = 80
            elif german in langs:
                t = 70
            elif dutch in langs:
                t = 60
            elif chinese in langs:
                t = 50
            elif langs:
                t = 10
            else:
                t = 0
            if primary in cxns:
                t += 5
            elif alternateName in cxns:
                t += 1
            return t

        data["identified_by"].sort(key=score_name, reverse=True)
        return True

    def dedupe_properties(self, data, prop):
        counter = {}
        replacement = []
        for c in data.get(prop, []):
            if type(c) != dict:
                logger.debug(f"Bad data shape {c} in {prop}")
                continue
            c_id = c.get("id", "")
            if c_id:
                if c_id not in counter:
                    counter[c_id] = 1
                    replacement.append(c)
            else:
                # allow for empty ids
                replacement.append(c)

        if replacement:
            data[prop] = replacement

    def set_timespan_defaults(self, timespan, event=False):
        # timespan is json block
        if "begin_of_the_begin" in timespan and "end_of_the_end" not in timespan:
            timespan["end_of_the_end"] = "9999-12-31T23:59:59"
        elif "end_of_the_end" in timespan and not "begin_of_the_begin" in timespan:
            timespan["begin_of_the_begin"] = "-9999-01-01T00:00:00"

        if event == True:
            if "begin_of_the_begin" in timespan and "end_of_the_begin" not in timespan:
                timespan["end_of_the_begin"] = timespan["begin_of_the_begin"]
            if "end_of_the_end" in timespan and "begin_of_the_end" not in timespan:
                timespan["begin_of_the_end"] = timespan["end_of_the_end"]

    def check_for_metatypes(self, data):
        if "equivalent" in data:
            for eq in data["equivalent"]:
                if eq["id"] in self.metatypes:
                    # add the metatypes to classified_as
                    if not "classified_as" in data:
                        data["classified_as"] = []
                    curr = [x["id"] for x in data["classified_as"] if "id" in x]
                    for md in self.metatypes[eq["id"]]:
                        # this is after reidentifier, so need to add the mapped YUID
                        # (cached by the ##qua key: metatypes.json holds plain URIs)
                        if not self.configs.is_qua(md):
                            md = self.configs.make_qua(md, "Type")
                        if md in self.metatype_yuid_cache:
                            mdy = self.metatype_yuid_cache[md]
                        else:
                            mdy = self.idmap[md]
                            self.metatype_yuid_cache[md] = mdy
                            if not mdy:
                                # never a referenced record in this build: it
                                # belongs in the baseline (#246)
                                event("maps", f"Metatype {md} has no YUID; its URI is used",
                                      failure="metatype_unidentified", value=md)
                        # Find the AAT equivalent
                        aat = self.configs.split_qua(md)[0]
                        if not mdy:
                            if aat not in curr:
                                data["classified_as"].append(
                                    {"id": aat, "type": "Type", "_label": "Metatype"})
                        elif not mdy in curr:
                            data["classified_as"].append(
                                {
                                    "id": mdy,
                                    "type": "Type",
                                    "_label": "Metatype",
                                    "equivalent": [
                                        {
                                            "id": aat,
                                            "type": "Type",
                                            "_label": "Metatype",
                                        }
                                    ],
                                }
                            )

    def trusts_place_hierarchy(self, rec):
        """Whether the merged record `rec` has a member from a source whose
        record sets ``trust_place_hierarchy``: by the sources the merge
        recorded, or by the source of an `equivalent` URI."""
        trusting = getattr(self, "_trusting_sources", None)
        if trusting is None:
            trusting = self._trusting_sources = {
                name for name, cfg in self.configs.internal.items()
                if cfg.get("trust_place_hierarchy")}
        if not trusting:
            return False
        if trusting.intersection(rec.get("sources", [])):
            return True
        for eq in rec["data"].get("equivalent", []):
            hit = self.configs.split_uri(eq.get("id", ""))
            if hit and hit[0]["name"] in trusting:
                return True
        return False

    def normalize_url(self, url):
        parsed_url = urlparse(url)
        scheme = parsed_url.scheme or "http"
        netloc = parsed_url.netloc.replace("www.", "")
        path = parsed_url.path.rstrip("/")
        return urlunparse((scheme, netloc, path, "", "", ""))

    def dedupe_webpages(self, data):
        webs = data["subject_of"]
        if len(webs) < 2:
            # Nothing to do
            return
        aps = []
        ws = {}
        okay = []
        # get all the aps and the web blocks, stuff in appropriate arrays
        for web in webs:
            if "digitally_carried_by" in web:
                for points in web["digitally_carried_by"]:
                    if "access_point" in points and "id" in points["access_point"][0]:
                        ap = points["access_point"][0]["id"]
                        aps.append(ap)
                        ws[ap] = web

        del data["subject_of"]

        for a in aps:
            found = False
            normalized_a = self.normalize_url(a)
            variations = [normalized_a]

            # Create variations for comparison
            if a.startswith("http://"):
                variations.append(a.replace("http://", "https://", 1))
            elif a.startswith("https://"):
                variations.append(a.replace("https://", "http://", 1))

            for o in variations[:]:
                variations.append(o.replace("//www.", "//", 1))
                if o.endswith("/"):
                    variations.append(o.rstrip("/"))
                else:
                    variations.append(o + "/")

            # Check if any variation is already in the okay list
            for o in variations:
                if o in okay:
                    found = True
                    break

            if not found:
                okay.append(normalized_a)

        subj = []
        for k in okay:
            try:
                block = ws[k]
                subj.append(block)
            except:
                pass

        if subj:
            data["subject_of"] = subj

    def record_fixes_identifier(self, record):
        """The merged record's fixes are filed under its YUID's UUID."""
        return record.get("yuid")

    def resolve_yuid(self, uri, rectype):
        """The YUID the merged record's references use for `uri` as a
        `rectype` (an ``UNLINK`` target), or None."""
        try:
            return self.idmap[self.configs.make_qua(uri, rectype)]
        except Exception:
            return None

    def drop_empty(self, node):
        """Delete, at every depth of `node`, a key whose value is ``[]`` or
        ``{}`` (once its own empty values are gone), and such an entry of a
        list; ``""``, ``0`` and ``False`` stay (#247, #170). The rules above
        remove entries and leave their lists behind; an empty list or dict a
        source wrote goes too."""
        if isinstance(node, dict):
            for k in list(node):
                v = node[k]
                if isinstance(v, (dict, list)):
                    self.drop_empty(v)
                    if not v:
                        del node[k]
        elif isinstance(node, list):
            for v in node:
                if isinstance(v, (dict, list)):
                    self.drop_empty(v)
            if any(isinstance(v, (dict, list)) and not v for v in node):
                node[:] = [v for v in node if not (isinstance(v, (dict, list)) and not v)]

    @about_record(lambda self, rec, *a, **kw: (
        "merged", rec.get("yuid") or rec["data"]["id"].rsplit("/", 1)[-1]))
    def transform(self, rec, rectype=None, reference=False):
        data = rec["data"]

        ### Deduplicate properties
        propList = ["classified_as", "represents", "part_of", "made_of", "member_of"]
        for p in propList:
            if p in data:
                if type(data[p]) != list:
                    data[p] = [data[p]]
                self.dedupe_properties(data, p)

        if data["type"] in ["Person", "Group", "Place"]:
            if "subject_of" in data:
                if type(data["subject_of"]) != list:
                    data["subject_of"] = [data["subject_of"]]
                self.dedupe_webpages(data)

        eventTypes = [
            "produced_by",
            "used_for",
            "created_by",
            "born",
            "died",
            "formed_by",
            "dissolved_by",
            "timespan",
        ]
        for et in eventTypes:
            if et in data:
                if "timespan" in data[et]:
                    self.set_timespan_defaults(data[et]["timespan"])
                elif "part" in data[et]:
                    for part in data[et]["part"]:
                        if "timespan" in part:
                            self.set_timespan_defaults(part["timespan"])
                elif et == "timespan":
                    # it's an Event, Period or Activity
                    self.set_timespan_defaults(data[et], event=True)

        ### Check names are sane
        okay = self.process_names(data)
        if not okay:
            event("maps", f"Final mapper failed to find sane names in {data['id']}, dropping",
                  failure="no_names", uri=data["id"], type=data.get("type"),
                  outcome="record dropped")
            return None
        self.process_images(data)
        self.check_for_metatypes(data)

        if data["type"] == "Person":
            okay = test_birth_death(data)
            if not okay:
                try:
                    del data["born"]
                    del data["died"]
                except:
                    # This shouldn't ever happen, but not going to die on the hill
                    pass

        # prevent self-referential partitioning
        for p in ["broader", "part_of", "member_of"]:
            if p in data:
                if type(data[p]) != list:
                    data[p] = [data[p]]
                kill = []
                for what in data[p]:
                    if "id" in what and what["id"] == data["id"]:
                        kill.append(what)
                for k in kill:
                    data[p].remove(k)

        # A Place's only parent is dropped unless that parent has an external
        # authority equivalent (WOF, GeoNames, Wikidata, Getty, LoC, VIAF), or
        # the place has a member from a source with trust_place_hierarchy
        # (YPM, #394); no cycle check here
        if data["type"] == "Place" and "part_of" in data:
            my_equivs = data["equivalent"] if "equivalent" in data else []
            trusted = self.trusts_place_hierarchy(rec)

            for parent in data["part_of"].copy():
                try:
                    # Note that equivs have ##qua suffix
                    equivs = self.idmap[parent["id"]]
                except Exception:
                    # Parent not found in idmap, could be off the edge of the graph
                    continue
                okay = True

                if okay and not trusted and len(data["part_of"]) == 1:
                    okay = False
                    for eq in equivs:
                        if (
                            "whosonfirst" in eq
                            or "geonames" in eq
                            or "wikidata" in eq
                            or "getty" in eq
                            or "loc.gov" in eq
                            or "viaf" in eq
                        ):
                            okay = True
                            break
                if not okay:
                    data["part_of"].remove(parent)
        elif data['type'] in ['Type', 'Language', 'Currency', 'MeasurementUnit', 'Material'] and "broader" in data:
            pass

        # no key left with an empty list or dict, before the fixes see it
        self.drop_empty(data)

        # the record fixes for merged (and *), by the YUID or an equivalent
        rec = self.apply_record_fixes(rec)
        if rec is None:
            return None

        data["@context"] = "https://linked.art/ns/v1/linked-art.json"
        return rec
