"""The merged record's images (lux/final/mapper.py `process_images`): of a
Commons image and its crop, the crop is kept."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.sources.lux.final.mapper import Cleaner

FILE = "https://commons.wikimedia.org/wiki/Special:FilePath/"


def kept(*urls, unlicensed=()):
    """The images left of `urls`, in order."""
    m = object.__new__(Cleaner)
    m.trash_non_yale_images = True
    m.get_commons_license = lambda fn: None if fn in unlicensed else {"data": {"id": fn}}
    rec = {"id": "x", "representation": [
        {"id": u, "digitally_shown_by": [{"access_point": [{"id": u}]}]} for u in urls]}
    m.process_images(rec)
    return [r["id"] for r in rec["representation"]]


@pytest.mark.parametrize("original,crop", [
    ("Xu_Bing_1-28-2011.jpg", "Xu_Bing_1-28-2011_(cropped).jpg"),
    ("CatherineAsaro2009.jpg", "CatherineAsaro2009_(cropped_1).jpg"),
    ("A_B.jpg", "A_B_cropped.jpg"),
    ("A_B.JPG", "A_B_(Cropped).jpg"),
    ("A%20B.jpg", "A%20B%20%28cropped%29.jpg"),
    ("A_B.jpg?width=300", "A_B_%5Bcropped%5D.jpg"),
])
def test_the_crop_replaces_its_original(original, crop):
    assert kept(FILE + original, FILE + crop) == [FILE + crop]
    assert kept(FILE + crop, FILE + original) == [FILE + crop]
    assert kept(FILE.replace("https", "http") + original, FILE + crop) == [FILE + crop]


def test_other_images_stay():
    urls = [FILE + "Kate_Bush_1981.jpg", FILE + "Kate_Bush_1986_(cropped).png",
            "https://images.yale.edu/a.jpg"]
    assert kept(*urls) == urls


def test_the_original_stays_when_the_crop_cannot_be_used():
    urls = [FILE + "A.jpg", FILE + "A_(cropped).jpg"]
    assert kept(*urls, unlicensed=("A_%28cropped%29.jpg",)) == urls[:1]
