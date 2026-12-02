# given JSON, generate XML with the same structure
# don't need to deal with arbitrary JSON, only linked-art JSON-LD
# Should result in the obvious xpaths being valid, rather than injecting elements
# and then use the XML to find the XPath given, and find it in the JSON
# and then manipulate the JSON (yes, the XML is entirely throwaway)

import copy
import re

from lux_pipeline.process.utils import safe_xml

from lux_pipeline.log import logger


def escape_xml(s):
    s = s.replace("&", "&amp;").replace('"', "&quot;").replace("'", "&apos;")
    s = s.replace("<", "&lt;").replace(">", "&gt;")
    return s


def fix(key):
    return key.replace("@", "__")


# Doesn't need to preserve data type as we never reverse the operation
def convert(what, output):
    if type(what) == dict:
        for k, v in what.items():
            tag = fix(k)
            if type(v) != list:
                v = [v]
            for item in v:
                output.append(f"<{tag}>")
                convert(item, output)
                output.append(f"</{tag}>")
    elif isinstance(what, str):
        output.append(escape_xml(what))
    elif type(what) in [int, float]:
        output.append(str(what))
    else:
        logger.warning(f"Unknown (to model) type: {type(what)} from {what}")


def dicttoxml(what):
    output = ["<record>"]
    convert(what, output)
    output.append("</record>")
    xml = "".join(output)
    return xml


def xpath_on_record(what, xpath):
    xml = dicttoxml(what)
    try:
        dom = safe_xml.XML(xml)
    except:
        logger.warning(f"failed to parse XML:\n{xml}")
        return []
    tree = dom.getroottree()
    try:
        matches = dom.xpath("/record" + xpath)
    except:
        logger.warning(f"Failed to compile xpath: {xpath}")
        return []
    paths = []
    for m in matches:
        paths.append(tree.getpath(m).replace("/record", ""))
    return paths


# APPEND's last step: a plain property name
PROPERTY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def split_last_step(xpath):
    """``(parent path, property)`` for an APPEND path such as
    ``/identified_by[classified_as/id='x']/part``: the last step at the top
    level (a ``/`` inside a predicate or a quoted string does not count).
    The parent is ``""`` for the record itself (``/equivalent``). None when
    the last step is not a plain property name, or the path is not one
    absolute path (``//x``)."""
    depth = 0
    quote = None
    cut = -1
    for i, ch in enumerate(xpath):
        if quote:
            if ch == quote:
                quote = None
        elif ch in "'\"":
            quote = ch
        elif ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
        elif ch == "/" and depth == 0:
            cut = i
    if cut < 0 or not xpath.startswith("/"):
        return None
    parent, prop = xpath[:cut], xpath[cut + 1:]
    if parent.endswith("/") or not PROPERTY.match(prop):
        return None
    return parent, prop


def node_at(what, path):
    """The node of `what` at an absolute, index based path from
    `xpath_on_record` (``/identified_by[2]/classified_as``; XPath indexes
    count from 1, a step without one is the first or only value)."""
    node = what
    for bit in path[1:].split("/"):
        if bit.endswith("]"):
            key, idx = bit[:-1].split("[", 1)
            idx = int(idx) - 1
        else:
            key, idx = bit, 0
        node = node[key]
        if isinstance(node, list):
            node = node[idx]
    return node


def append(what, xpath, argument):
    """APPEND: add `argument` to the list property the path ends in, on
    every node the rest of the path selects (the record itself when the
    property is the only step). A property the node does not have is
    created as a list; one already holding a single value (a dict or a
    string) is left alone, since it is not a list to add to: UPDATE it
    instead. An equal value already in the list is not added again. Each
    node gets its own copy of `argument`."""
    if argument is None:
        logger.warning(f"APPEND to {xpath} has no argument")
        return what
    split = split_last_step(xpath)
    if split is None:
        logger.warning(f"APPEND path must end in a property name: {xpath}")
        return what
    parent, prop = split
    if parent:
        nodes = []
        for p in xpath_on_record(what, parent):
            try:
                nodes.append(node_at(what, p))
            except (KeyError, IndexError, TypeError, ValueError):
                logger.warning(f"APPEND could not follow {p} (from {xpath})")
    else:
        nodes = [what]
    for node in nodes:
        if not isinstance(node, dict):
            logger.warning(f"APPEND to {xpath}: {parent} selects a value, not a node")
            continue
        current = node.get(prop)
        if current is None:
            node[prop] = [copy.deepcopy(argument)]
        elif isinstance(current, list):
            if argument not in current:
                current.append(copy.deepcopy(argument))
        else:
            logger.warning(f"APPEND to {xpath}: {prop} holds a single value; use UPDATE")
    return what


def process_operation(what, xpath, operation, argument=None):
    if operation == "APPEND":
        return append(what, xpath, argument)
    paths = xpath_on_record(what, xpath)
    # filters and relative paths are now resolved to absolute, index based paths
    paths.reverse()  # process from end to beginning to avoid data changing relative to indexes
    for p in paths:
        bits = p[1:].split("/")
        path = []
        for bit in bits:
            if bit[-1] == "]":
                sqidx = bit.find("[")
                # indexes are 1 based, not 0 based
                idx = int(bit[sqidx + 1 : -1]) - 1
                key = bit[:sqidx]
            else:
                key = bit
                idx = 0
            path.append((key, idx))

        tgt = what
        for tag, idx in path[:-1]:
            if tag in tgt:
                tgt = tgt[tag]
            if type(tgt) == list:
                tgt = tgt[idx]

        tag, idx = path[-1]
        if operation == "DELETE":
            val = tgt[tag]
            if type(val) == list:
                del tgt[tag][idx]
                # And if now empty, delete null value key
                if tgt[tag] == []:
                    del tgt[tag]
            else:
                del tgt[tag]
        elif operation == "UPDATE":
            tgt[tag] = argument
        else:
            logger.warning(f"Unknown operation: {operation}")

    return what


if __name__ == "__main__":
    import requests

    resp = requests.get("https://lux.collections.yale.edu/data/object/436afada-ac05-455e-922a-2a99dfb040b2")
    js = resp.json()
    del js["_links"]
