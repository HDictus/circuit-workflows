import luigi
from pathlib import Path

from circuits import build


@luigi.inherits(build.BuildStructural)
class SpatialIndex(luigi.Task):
    
    def requires(self):
        return self.clone(build.BuildStructural)
    
    def run(self):
        circuit_config = Path(self.circuit_dir) / "sonata" / "circuit_config.json"
        subprocess.run(
            "module purge;"
            "module load unstable spatial-index;"
            "srun --account=proj148 -n 129 --mem-per-cpu 4G  --partition=prod"
            " spatial-index-circuit segments {circuit_config}"
            " --multi-index -o {self.output()}",
            check=True
            shell=True
        )

    def output(self):
        return Path(self.circuit_dir) / "multi-index"

    def complete(self):
        return self.output().exists()
