from pathlib import Path
import yaml
from circuits.build import write_manifest



def test_write_manifest_for_region(tmp_path):
    bioname_path = tmp_path / "bioname"
    bioname_path.mkdir()
    atlas_path = tmp_path / ".atlas"
    write_manifest(bioname_path, atlas_path, "SSp-ll", hemisphere="right")
    out = yaml.load((bioname_path / "MANIFEST.yaml").read_text(),
                    Loader=yaml.SafeLoader)
    assert out['common']['region'] == "SSp-ll"
    assert out['common']['mask'] == 'right-hemisphere'
    
    assert out['common']['node_population_name'] == 'SSp-ll_neurons'
    assert out['common']['edge_population_name'] == 'SSp-ll_neurons__SSp-ll_neurons__chemical_synapse'
    
    write_manifest(bioname_path, atlas_path, "VISp")
    out = yaml.load((bioname_path / "MANIFEST.yaml").read_text(),
                    Loader=yaml.SafeLoader)
    assert out['common']['region'] == "VISp"
    assert 'mask' not in out['common']
    assert out['common']['node_population_name'] == 'VISp_neurons'
    assert out['common']['edge_population_name'] == 'VISp_neurons__VISp_neurons__chemical_synapse'