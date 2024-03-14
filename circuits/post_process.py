import luigi
from pathlib import Path
import yaml
import json
from luigi.util import inherits
from circuits import build
from circuits.config_writing import node_pop_name
import subprocess


# class FixSonataCircuitConfig(luigi.Task):
#     """Add missing values to the circuit config

#     The sonata config created by circuit-build does not have all the required info.
#     This task adds the missing information.
#     """

#     circuit_dir = luigi.Parameter()
#     bioname_dir = luigi.Parameter()

#     def requires(self):
#         return self.clone(build.BuildCircuit)

#     def output(self):
#         return Path(self.circuit_dir) / "sonata" / "circuit_config.json"

#     @staticmethod
#     def backup_path(config_path):
#         return config_path.parent / 'circuit_config_unadjusted.json'
    
#     def run(self):
#         config_path = self.output()
#         manifest_path = Path(self.bioname_dir) / "MANIFEST.yaml"
#         config = json.loads(config_path.read_text())

#         backup_path = self.backup_path(config_path)
#         backup_path.write_text(json.dumps(config, indent=4))
#         manifest = yaml.load(manifest_path.read_text(), Loader=yaml.SafeLoader)

#         for nodes in config['networks']['nodes']:
#             for name, population in nodes['populations'].items():
#                 emodels = manifest['common']['synthesize_emodel_release'] + '/hoc_files'
#                 population['biophysical_neuron_models_dir'] = emodels
#                 population['morphologies_dir'] = f'$BASE_DIR/../morphologies/{name}'
#         config['atlas'] = manifest['common']['atlas']
        
#         config_path.write_text(json.dumps(config, indent=4))

#     def complete(self):
#         config_path = self.output()
#         backup_path = self.backup_path(config_path)
#         return backup_path.exists() and (
#             config_path.stat().st_mtime >
#             backup_path.stat().st_mtime
#             )


# TODO: the 'standardizing' of the bioname location should be done in one place
# not multiple. Not sure yet how best to do that.
# class SpatialIndex(luigi.Task):

#     circuit_dir = luigi.Parameter()
    
#     def requires(self):
#         return self.clone(build.BuildRegion, bioname_dir=Path(self.circuit_dir) / "bioname")
    
#     def run(self):
#         circuit_config = Path(self.circuit_dir) / "sonata" / "circuit_config.json"
#         subprocess.run(
#             "module purge; "
#             "module load unstable spatial-index; "
#             "srun --account=proj148 -n 129 --mem-per-cpu 4G  --partition=prod"
#             f" spatial-index-circuit segments {circuit_config}"
#             f" --multi-index -o {self.output()}",
#             check=True,
#             shell=True
#         )

#     def output(self):
#         return Path(self.circuit_dir) / "multi-index"

#     def complete(self):
#         return self.output().exists()

def segment_index_path(circuit_dir, region):
    circuit_dir = Path(circuit_dir)
    if (circuit_dir / 'multi-index').exists():
        return circuit_dir / 'multi-index'
    
    return circuit_dir / 'sonata' / 'nodes' / 'networks' / node_pop_name(region) / 'spatial_segment_index' / 'multi-index'
