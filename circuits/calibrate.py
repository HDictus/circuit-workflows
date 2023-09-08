"""Perform circuit calibration steps."""
import subprocess
from pathlib import Path

import luigi
from luigi.util import requires

from pathlib import Path
from copy import deepcopy
import yaml
from circuits import build


S2F_SCRIPT = Path(__file__).parent / "bash_scripts" / 's2f.bash'

S2F_BASE = [
    {
        "estimate_syns_con": {
            "formula": "6 * ((n - 1) ** 0.5) - 1",
            "formula_ee": "1.5 * n",
            "max_value": 25.0,
            "sample": {
                "post": "TARGET",
                "pre": "TARGET",
                "size": 1000
            }
        }
    },
    {
        "experimental_syns_con": {
            "bio_data": "DATA_PATH/nsyn_per_connection_20160509_full.tsv"
        }
    },
    {
        "estimate_bouton_reduction": {
            "bio_data": "DATA_PATH/bouton_density_20161102.tsv",
            "sample": {
                "assume_syns_bouton": 1.0,
                "mask": "TARGET",
                "size": 10000,
                "target": "TARGET"
            }
        }
    },
    {
        "estimate_individual_bouton_reduction": {
            "bio_data": "DATA_PATH/bouton_density_20161102.tsv",
            "sample": {
                "assume_syns_bouton": 1.0,
                "mask": "TARGET",
                "size": 1000,
                "target": "TARGET"
            }
        }
    },
    {
        "generalized_cv": {
            "cv": 0.32
        }
    },
    {
        "override_mtype": {
            "bouton_reduction_factor": 1.0,
            "mtype_pattern": "CHC",
            "pMu_A": 0.0,
            "p_A": 1.0
        }
    }
]


def _recurse_replace(dictionary, replace, with_):
    for k, v in dictionary.items():
        if isinstance(v, str):
            dictionary[k] = v.replace(replace, with_)
        if isinstance(v, dict):
            _recurse_replace(v, replace, with_)


def create_s2f_calibration_dicts(bioname_path, region, hemisphere):
    """Create the list of dict that goes in s2f.yaml for given region, hemisphere"""   
    base = deepcopy(S2F_BASE)
    for item in base:
        _recurse_replace(item, "TARGET", f"{region}@{hemisphere}-central_column-300.0um")
        _recurse_replace(item, "DATA_PATH", str(Path(bioname_path) / "s2f_data"))
    return base


class WriteS2FCalibrationYaml(luigi.Task):
    """Write the yaml file for s2f calibration."""
    bioname_path = luigi.Parameter()
    region = luigi.Parameter()
    hemisphere = luigi.Parameter()
    
    def requires(self):
        return self.clone(build.CopyRecipe)
    
    def run(self):
        value = create_s2f_calibration_dicts(self.bioname_path, self.region, self.hemisphere)
        self.output().write_text(yaml.dump(value))
    
    def output(self):
        return Path(self.bioname_path) / "s2f.yaml"
    
    def complete(self):
        return self.output().exists()


class S2fRecipe(luigi.Task):
    """Calibrate the functionalizer recipe

    s2f-recipe writes a recipe which is expected to match experimental bouton density
    and synapse per connection data.
    """

    circuit_dir = luigi.Parameter()
    bioname_path = luigi.Parameter()
    # TODO: this needs to be specified in a central location
    #    also should be written to cluster.yaml
    account = luigi.Parameter(default="proj82")
    region = luigi.Parameter()
    hemisphere = luigi.Parameter()
    
    def requires(self):
        return self.clone(build.BuildStructural), self.clone(WriteS2FCalibrationYaml)

    def input(self):
        return (req.output() for req in self.requires())

    def output(self):
        return Path(self.bioname_path) / "builderConnectivityRecipeAllPathways.xml"

    def run(self):
        struct_config_path, s2f_yaml_path = self.input()
        subprocess.run(
            ["srun", f"--account={self.account}",
             "--job-name=s2f", "--time=8:00:00", "--nodes=1", "--exclusive", "--mem=0",
             "--constraint=cpu", "--partition=prod",
             "bash",
             f"{S2F_SCRIPT.resolve()}",
             f"{struct_config_path.resolve()}",
             f"{self.output().resolve()}",
             f"{s2f_yaml_path.resolve()}"],
            check=True)

    def complete(self):
        return self.output().exists()
