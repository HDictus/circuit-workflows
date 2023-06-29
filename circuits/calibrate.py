"""Perform circuit calibration steps."""
import subprocess
from pathlib import Path

import luigi

from circuits import build

s2f_script = Path(__file__).parent / "bash_scripts" / 's2f.bash'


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

    def requires(self):
        return self.clone(build.BuildStructural)

    def input(self):
        return self.requires().output()

    def output(self):
        return Path(self.bioname_path) / "builderConnectivityRecipeAllPathways.xml"

    def run(self):
        s2f_yaml_path = Path(self.bioname_path) / 's2f.yaml'
        subprocess.run(
            ["srun", f"--account={self.account}",
             "--job-name=s2f", "--time=8:00:00", "--nodes=1", "--exclusive", "--mem=0",
             "--constraint=cpu", "--partition=prod",
             "bash",
             f"{s2f_script.resolve()}",
             f"{self.input().resolve()}",
             f"{self.output().resolve()}",
             f"{s2f_yaml_path.resolve()}"],
            check=True)

    def complete(self):
        return self.output().exists()
