"""Perform circuit calibration steps."""
import subprocess
from pathlib import Path

import luigi
<<<<<<< HEAD

import yaml
from circuits import build
from circuits.config_writing import create_s2f_calibration_dicts


S2F_SCRIPT = Path(__file__).parent / "bash_scripts" / 's2f.bash'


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
=======
import subprocess
from circuits import build
from pathlib import Path
import bluepysnap as bp
import json


s2f_script = Path(__file__).parent / "bash_scripts" / 's2f.bash'
>>>>>>> complete build pipeline


class S2fRecipe(luigi.Task):
    """Calibrate the functionalizer recipe

    s2f-recipe writes a recipe which is expected to match experimental bouton density
    and synapse per connection data.
    """

    circuit_dir = luigi.Parameter()
    bioname_path = luigi.Parameter()
    account = luigi.Parameter()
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
