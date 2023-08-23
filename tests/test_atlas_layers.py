import numpy as np
import json
from pathlib import Path
import voxcell
from circuits.atlas import is_isocortical_layer, layerless_regions


def test_is_isocortical_layer():
    assert not is_isocortical_layer('VISp')
    assert is_isocortical_layer('VISp1')
    assert is_isocortical_layer('SSp-ll6a')
    assert not is_isocortical_layer("SSp-bfd-C2")
    assert is_isocortical_layer("SSp-bfd-C2-5")


def test_layerless_regions(tmp_path):
    bfd = 0
    bfd1 = 1
    bfd2 = 2
    bfd3 = 3
    bfd23 = 4
    c2 = 10
    c2_1 = 11
    c2_2 = 12
    c2_3 = 13
    c2_23 = 14
    regions = voxcell.VoxelData(
        np.array([[
            [bfd1, bfd2, bfd3, bfd, bfd, 1234],
            [c2_1, c2_2, c2_3, c2, 1321, 1321]]]),
            (25, 25, 25)
    )

    hierarchy = {
        "id": 30000,
        "acronym": "Isocortex",
        "parent_structure_id": None,
        "children": [
            {"acronym": "SSp-bfd",
             'id': bfd,
             "parent_structure_id": 30000,
            "children": [
                {"acronym": "SSp-bfd1",
                 "id": bfd1,
                 "parent_structure_id": bfd},
                {"acronym": "SSp-bfd2/3",
                 "id": bfd23,
                 "parent_structure_id": bfd,
                 "children": [
                    {"acronym": "SSp-bfd2",
                     "id": bfd2,
                     "parent_structure_id": bfd23},
                    {"acronym": "SSp-bfd3",
                     "id": bfd3,
                     "parent_structure_id": bfd23}
                 ]},
                {"acronym": "SSp-bfd-C2",
                 "id": c2,
                 "children": [
                     {"acronym": "SSp-bfd-C2-1",
                      "id": c2_1,
                      "parent_structure_id": c2},
                     {"acronym": "SSp-bfd-C2-2/3",
                      "id": c2_23,
                      "parent_structure_id": c2,
                      "children": [
                        {"acronym": "SSp-bfd-C2-2",
                         "id": c2_2,
                         "parent_structure_id": c2_23},
                        {"acronym": "SSp-bfd-C2-3",
                         "id": c2_3,
                         "parent_structure_id": c2_23}
                     ]}
                ]}
            ]}
    ]}
    regions.save_nrrd(str(Path(tmp_path) / "brain_regions.nrrd"))
    (Path(tmp_path) / "hierarchy.json").write_text(
        json.dumps(hierarchy)
    )
    layerless = layerless_regions(tmp_path)
    assert np.all(
        layerless == 
        [[[bfd, bfd, bfd, bfd, bfd, 1234],
          [c2, c2, c2, c2, 1321, 1321]]]
    )