import luigi
import os
import shutil
from pathlib import Path
from circuits import atlas
from circuits import calibrate
import yaml


def write_manifest(bioname_path: Path, atlas_path):
    emodels = str(bioname_path / 'emodels')
    man = dict(
        common=dict(
            atlas=str(atlas_path),
            region='VISp',
            # TODO: parameterize
            mask='left-hemisphere',
            synthesis=True,
            morph_release='/gpfs/bbp.cscs.ch/project/proj82/scratch/home/arnaudon/axon_morph_release',
            emodel_release=emodels,
            # TODO: should become a parameter
            node_population_name='V1_neurons',
            edge_population_name='V1_neurons__V1_neurons__chemical_synapse',
            synthesize_emodel_release=emodels
        ),
        place_cells=dict(
            soma_placement='basic',
            density_factor=1.0,
            atlas_property=dict(region='~brain_regions_no_layers',
                                hemisphere='FAST-HEMISPHERE'),
            # TODO: layer will depend on region
            sort_by=['region', 'hemisphere', 'layer', 'mtype', 'etype'],
            seed=0),
        choose_morphologies=dict(
            scales=[0.6, 0.7, 0.8, 0.9, 1.0, 1.1, 1.2, 1.3],
            alpha=1.0,
            seed=0),
        assign_morphologies=dict(
            max_drop_ratio=0.1,
            seed=0),
        synthesize_morphologies=dict(
            max_drop_ratio=0.1,
            seed=42,
            scaling_jitter_std=0.2,
            rotational_jitter_std=10.0,
            out_debug_data='synthesis_debug.pkl',
            log_level='info',
            max_files_per_dir=10000),
        targetgen=dict(targets='targets.yaml')
    )
    yaml.dump(man, open(bioname_path / 'MANIFEST.yaml', 'w'))



class CopyRecipe(luigi.Task):

    bioname_path = luigi.Parameter()
    atlas_path = luigi.Parameter()

    def requires(self):
        return self.clone(atlas.CompleteAtlas)

    def run(self):
        bioname_path = Path(self.bioname_path)
        shutil.copytree(Path(__file__).parent.parent / 'recipe',
                        bioname_path)
        shutil.copy(Path(self.atlas_path / 'composition.yaml'),
                    bioname_path / 'composition.yaml')

    def complete(self):
        return (Path(self.bioname_path) / 'composition.yaml').exists()


class WriteManifest(luigi.Task):

    bioname_path = luigi.Parameter()
    atlas_path = luigi.Parameter()

    def requires(self):
        return self.clone(CopyRecipe)

    def run(self):
        write_manifest(self.bioname_path, self.atlas_path)

    def complete(self):
        return (Path(self.bioname_path) / 'MANIFEST.yaml').exists()
        

class BuildStructural(luigi.Task):

    bioname_path = luigi.Parameter()
    circuit_dir = luigi.Parameter()
    
    def requires(self):
        return self.clone(
            WriteManifest, atlas_path=Path(self.circuit_dir) / '.atlas')

    def run(self):
        cluster_config_path = Path(self.bioname_path) / 'cluster.yaml'
        os.system(
            "circuit-build run structural "
            f"--bioname {self.bioname_path} --cluster-config={cluster_config_path}"
        )

    def output(self):
        return Path(self.circuit_dir) / 'sonata' / 'struct_circuit_config.json'

    def complete(self):
        return self.output().exists()


class BuildFunctional(luigi.Task):

    bioname_path = luigi.Parameter()
    circuit_dir = luigi.Parameter()
    
    def requires(self):
        return self.clone(calibrate.S2fRecipe)

    def run(self):
        cluster_config_path = Path(self.bioname_path) / 'cluster.yaml'
        os.system(
            "circuit-build run functional "
            f"--bioname {self.bioname_path} --cluster-config={cluster_config_path}"
        )

    def output(self):
        return Path(self.circuit_dir) / "sonata" / "circuit_config.json"


class BuildCircuit(luigi.Task):

    circuit_dir = luigi.Parameter()
    
    def requires(self):
        return self.clone(
            BuildFunctional, bioname_path=Path(self.circuit_dir) / 'bioname')

    
