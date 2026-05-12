from pathlib import Path
import subprocess
import luigi
from circuits import build
from circuits.config_writing import node_pop_name


EMODEL_GEN_SCRIPT = Path(__file__).parent.parent / 'bash_scripts' / 'emodel-validation.bash'


class ValidateEmodelGeneralization(luigi.Task):

    circuit_dir = luigi.Parameter()
    region = luigi.Parameter(default='VISp')
    account = luigi.Parameter()
    
    def requires(self):
        return self.clone(build.BuildStructural)

    def run(self):
        subprocess.run(
            ['sbatch',
             '--wait',
             f'--account={self.account}',
             str(EMODEL_GEN_SCRIPT),
             str(self.circuit_dir),
             node_pop_name(self.region)],
            check=True,
            shell=True)
