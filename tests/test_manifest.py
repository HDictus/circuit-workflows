from pathlib import Path
from circuits.config_writing import create_manifest


def test_create_manifest_for_region():
    bioname_path = Path("bioname")
    atlas_path = Path(".atlas")
    out = create_manifest(bioname_path, atlas_path, "SSp-ll", hemisphere="right")

    assert out['common']['region'] == "SSp-ll"
    assert out['common']['mask'] == 'right-hemisphere'

    assert out['common']['node_population_name'] == 'SSp-ll_neurons'
    assert out['common']['edge_population_name'] ==\
        'SSp-ll_neurons__SSp-ll_neurons__chemical_synapse'

    out = create_manifest(bioname_path, atlas_path, "VISp")

    assert out['common']['region'] == "VISp"
    assert 'mask' not in out['common']
    assert out['common']['node_population_name'] == 'VISp_neurons'
    assert out['common']['edge_population_name'] ==\
        'VISp_neurons__VISp_neurons__chemical_synapse'
