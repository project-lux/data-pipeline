import logging
from lux_pipeline.process.base.mapper import Mapper
from cromulent import model, vocab
from shapely.geometry import MultiPolygon, Polygon
import json
import numpy as np

logger = logging.getLogger("lux_pipeline")


def ramerdouglas(line, dist):
    """Ramer-Douglas-Peucker simplification.

    Same algorithm and same output points as the original scalar version --
    the per-point squared perpendicular distance is just computed for a whole
    span at once. The coordinates are converted to an array once at the top
    and the recursion carries index ranges, because re-slicing the point list
    (and rebuilding an array) at every level cost more than the vectorisation
    saved. Worth 3-8x depending on how many points each level examines.
    """
    if len(line) < 3:
        return line

    pts = np.asarray(line, dtype=float)
    xs = pts[:, 0]
    ys = pts[:, 1]
    distsq = dist ** 2

    def recurse(lo, hi):
        # inclusive span [lo, hi]; returns indices of the points to keep
        if hi - lo + 1 < 3:
            return list(range(lo, hi + 1))
        bi, ei = (lo, hi) if line[lo] != line[hi] else (lo, hi - 1)
        bx = xs[bi]
        by = ys[bi]
        dx = xs[ei] - bx
        dy = ys[ei] - by
        denom = dx * dx + dy * dy
        if denom == 0:
            raise ValueError("EDIVZERO?")
        px = xs[lo + 1:hi] - bx
        py = ys[lo + 1:hi] - by
        # |curr-begin|^2 - ((end-begin).(curr-begin))^2 / |end-begin|^2
        d2 = (px * px + py * py) - (dx * px + dy * py) ** 2 / denom
        k = int(d2.argmax())
        if d2[k] < distsq:
            return [bi, ei]
        pos = lo + 1 + k
        return recurse(lo, pos) + recurse(pos, hi)[1:]

    return [tuple(pts[i]) for i in recurse(0, len(line) - 1)]


def is_ring(coords):
    """Whether `coords` is a list of [x, y] points (integers or floats)."""
    return len(coords[0]) == 2 and isinstance(coords[0][0], (int, float))


class WofMapper(Mapper):
    def __init__(self, config):
        Mapper.__init__(self, config)
        self.hierarchy_order = ["continent", "country", "macroregion", "region", "county", "locality", "localadmin"]

    def fix_identifier(self, identifier):
        if "/" in identifier or "geojson" in identifier:
            identifier = identifier.split("/")[-1]
            identifier = identifier.replace(".geojson", "")
            return identifier
        return identifier

    def guess_type(self, data):
        return model.Place

    def simplify_ring(self, ring):
        """`ring`, a list of [x, y] points, simplified to at most about 600
        points when it has more than 350, its coordinates rounded to five
        places and a point equal to the one before it dropped; None when it
        is so small as to be a point, or too few points are left for a
        polygon."""
        if len(ring) > 350:
            factor = 500 / (len(ring) * 10)
            while True:
                try:
                    nring = ramerdouglas(ring, factor)
                except:
                    return None
                if len(nring) < 100:
                    factor /= 2
                elif len(nring) > 600:
                    factor *= 2
                else:
                    ring = nring
                    break
        elif len(ring) == 1:
            # a point: this will fall out at the area stage anyway
            logger.debug(f"point? {ring}")
            return None
        try:
            rounded = [[round(x[0], 5), round(x[1], 5)] for x in ring]
        except:
            logger.warning(f"FAILED: {ring}")
            raise
        # repeated points (in the source, or made so by the rounding) add
        # nothing to the shape
        rounded = [pt for i, pt in enumerate(rounded) if i == 0 or pt != rounded[i - 1]]
        if len(rounded) < 4:
            # three distinct points and the closing one make the smallest ring
            return None
        p = Polygon(rounded)
        if p.area * 1000 < 5:
            # Polygon is so small as to be a point
            return None
        return rounded

    def transform(self, record, rectype, reference=False):
        rec = record["data"]
        props = rec.get("properties", {})

        if not props:
            # Need at least a name!
            return None

        ident = f"{self.namespace}{rec['id']}"

        if rectype != "Place":
            # WoF has great place data, but everything is a place
            # so just return None if asked for a non-Place
            return None

        top = model.Place(ident=ident)
        for k, v in props.items():
            if v and k.startswith("name:"):
                # name:LLL_x_preferred: [name]
                val = v[0]
                lll = k[5:8]
                ll = self.lang_three_to_two.get(lll, "")
                if ll in self.must_have:
                    nm = vocab.PrimaryName(content=val)
                    nm.language = self.process_langs[ll]
                    top.identified_by = nm
                    if ll == "en":
                        top._label = val
        if not hasattr(top, "_label") and "wof:name" in props:
            top._label = props["wof:name"]
            if not hasattr(top, "identified_by"):
                # Last resort in case all names are filtered by must_have list
                top.identified_by = model.Name(content=props["wof:name"])

        if not hasattr(top, "identified_by"):
            top.identified_by = model.Name(content="Unnamed Place")

        # Equivalent
        if "wof:concordances" in props:
            cc = props["wof:concordances"]
            sames = []
            if "wd:id" in cc:
                sames.append(f"http://www.wikidata.org/entity/{cc['wd:id']}")
            if "gn:id" in cc:
                sames.append(f"https://sws.geonames.org/{cc['gn:id']}")
            if "loc:id" in cc:
                sames.append(f"http://id.loc.gov/authorities/names/{cc['loc:id']}")
            if "tgn:id" in cc:
                sames.append(f"http://vocab.getty.edu/tgn/{cc['tgn:id']}")
            for s in sames:
                top.equivalent = model.Place(ident=s, label=top._label)

        # Parent Place
        # wof:parent_id, and if -1 then look in wof:hierarchy
        parid = props.get("wof:parent_id", -1)
        if parid > 0:
            top.part_of = model.Place(ident=f"{self.namespace}{parid}")
        else:
            pt = props.get("wof:placetype", "")
            if pt in self.hierarchy_order:
                idx = self.hierarchy_order.index(pt)
                if idx:  # strip 0 = continent
                    ppt = self.hierarchy_order[idx - 1]
                    hiers = props.get("wof:hierarchy", [])
                    for h in hiers:
                        ppk = f"{ppt}_id"
                        if ppk in h:
                            top.part_of = model.Place(ident=f"{self.namespace}{h[ppk]}")
                            break

        # Geometry!
        bbox = []
        if "bbox" in rec:
            bbox = rec["bbox"]
        elif "geom:bbox" in props:
            bbox = props["geom:bbox"]
            # String
            if type(bbox) == str:
                bbox = json.loads(f"[{bbox}]")

        if bbox and bbox[0] == bbox[2] and bbox[1] == bbox[3]:
            # it's a point, which we'll get below
            bbox = []

        point = []
        if "lbl:latitude" in props:
            point = [props["lbl:longitude"], props["lbl:latitude"]]
        if "geom:latitude" in props and not point:
            point = [props["geom:longitude"], props["geom:latitude"]]
        if "mps:latitude" in props and not point:
            point = [props["mps:longitude"], props["mps:latitude"]]

        geom = rec["geometry"]
        t = geom["type"]
        coords = geom["coordinates"]
        parts = []
        if t == "MultiPolygon" and len(coords) > 1:
            # A real multipolygon: each part's outer ring (its holes left
            # out), those too small to be more than a point, and any with
            # fewer than three points (no ring at all), dropped. A polygon
            # with holes is still its bounding box, as before.
            for poly in coords:
                if poly and poly[0] and is_ring(poly[0]) and len(poly[0]) >= 3:
                    ring = self.simplify_ring(poly[0])
                    if ring:
                        parts.append(ring)
            coords = parts[:1] if len(parts) == 1 else []
        elif t == "MultiPolygon":
            # Many of these are actually just Polygons
            # No need for geojson/shapely
            while len(coords) == 1:
                coords = coords[0]
            if not is_ring(coords):
                coords = []
            else:
                t = "Polygon"
        elif t == "Polygon":
            while len(coords) == 1:
                coords = coords[0]
            if not is_ring(coords):
                coords = []
        else:
            coords = []

        if coords and not parts:
            ring = self.simplify_ring(coords)
            coords = [ring] if ring else []

        if not coords and len(parts) < 2 and bbox:
            # Make a polygon from the bounding box; a degenerate (zero-width)
            # box is dropped
            coords = [
                [bbox[0], bbox[1]],
                [bbox[2], bbox[1]],
                [bbox[2], bbox[3]],
                [bbox[0], bbox[3]],
                [bbox[0], bbox[1]],
            ]
            rounded = [[round(x[0], 5), round(x[1], 5)] for x in coords]
            broken = False
            for x in range(len(coords) - 1):
                if coords[x] == coords[x + 1]:
                    broken = True
                    break
            if broken:
                coords = []
            else:
                coords = [rounded]

        if len(parts) > 1:
            top.defined_by = MultiPolygon([Polygon(p) for p in parts]).wkt
        elif coords:
            p = Polygon(coords[0])
            top.defined_by = p.wkt
        elif point:
            top.defined_by = f"POINT ({point[0]} {point[1]} )"

        data = model.factory.toJSON(top)
        return {"identifier": record["identifier"], "data": data, "source": "wof"}
