"""Perform circuit calibration steps."""
import subprocess
from pathlib import Path
import shutil

import luigi

import yaml
from circuits import build
from circuits.config_writing import create_s2f_calibration_dicts, edge_pop_name, write_psp_simconfig


S2F_SCRIPT = Path(__file__).parent / "bash_scripts" / 's2f.bash'
PSP_SCRIPT = Path(__file__).parent / "bash_scripts" / 'launch_psp.bash'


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


# TODO: ideally we'd have a separate set for each region:
#   psp validation is then run on a region-by-region basis
#   however, since we're currently running sscx psps on visp
#   that doesn't make sense for the moment.
#   actually, ideally each psp validation should be very specific
#   about which region its in.
# TODO: rather than copying all psp yamls, copy those relevant to the region.
# that's something for the copyrecipe task...
class PSPCalibration(luigi.Task):
    
    circuit_dir = luigi.Parameter()
    account = luigi.Parameter()
    region = luigi.Parameter()
    hemisphere = luigi.Parameter()

    def requires(self):
        return self.clone(build.BuildRegion)
    
    # TODO: this bioname location default should be in only one location in the code
    @property
    def bioname_path(self):
        return Path(self.circuit_dir) / 'bioname'

    # TODO: should be a parameter that defaults to this.
    #  we should distinguish between calibration and validation
    @property
    def recipe_path(self):
        return Path(self.bioname_path) / 'psp-calibration'
    
    def output(self):
        return Path(self.circuit_dir) / 'psp-calibration'

    def run(self):
        self.output().mkdir(exist_ok=True)
        data_path = self.output() / 'recipe'
        if data_path.exists():
            shutil.rmtree(data_path)
        shutil.copytree(self.recipe_path, data_path)
        write_psp_simconfig(
            Path(self.circuit_dir) / 'sonata' / 'circuit_config.json',
            self.output() / 'simulation_config.json')
        subprocess.run(
            ["bash",
             str(PSP_SCRIPT.resolve()),
             str(Path(self.output()).resolve()),
             str(data_path.resolve()),
             edge_pop_name(self.region)],
            check=True
        )
        (self.output() / '_SUCCESS').write_text(' ')

    def complete(self):
        return (self.output() / '_SUCCESS').exists()


class PSPValidation(PSPCalibration):

    def output(self):
        return Path(self.circuit_dir) / 'psp-validation'


# these armplitudes for background noise are taken from SSCX simulations
# specifically /gpfs/bbp.cscs.ch/project/proj83/scratch/simulations/visual_contrast/SSCx-Bio_M-20200805-hex0-DriftGratStim_Baseline_CondCa1p05FrProp0p3DepolRatio0p4_TCFix/sparsity=0.5/rate_bk=0.1/rate_max=10.0/seed=628462/BlueConfig
# we scale them for our own calibration, to save time
# maybe we can rerun things later with james' calibration
RELATIVE_NOISE_MEAN_SD = {
    "L1_INH": (2.3, 0.9),
    "L23_EXC": (17.918, 7.167),
    "L23_INH": (0.4, 0.16),
    "L4_EXC": (8.609, 3443),
    "L4_INH": (2.402, 0.961),
    "L5_EXC": (15.916, 6.366),
    "L5_INH": (3.804, 1.522),
    "L6_EXC": (2.302, 0.921),
    "L6_INH": (2.302, 0.921)
}


