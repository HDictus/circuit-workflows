"""Tasks for circuit building."""
import os
import shutil
import subprocess
from pathlib import Path

import luigi
from luigi.util import requires
import yaml

from circuits import atlas, calibrate


def node_pop_name(region):
    """Name of a node population corresponding to region."""
    return f"{region}_neurons"


def edge_pop_name(region):
    """Name of an edge population corresponding to region."""
    node_pop = node_pop_name(region)
    return f"{node_pop}__{node_pop}__chemical_synapse"


def write_manifest(bioname_path, atlas_path, region, hemisphere='both'):
    """Create a MANIFEST.yaml file in the given bioname for the given atlas."""
    emodels = str(bioname_path / 'emodels')
    man = {
        "common":{
            "atlas": str(atlas_path),
           "region": region,
           "synthesis": True,
           "morph_release": (
                '/gpfs/bbp.cscs.ch/project/proj82/'
                'scratch/home/arnaudon/axon_morph_release'),
           "emodel_release": emodels,
           "node_population_name": node_pop_name(region),
           "edge_population_name": edge_pop_name(region),
           "synthesize_emodel_release": emodels
        },
       "place_cells": {
           "soma_placement": 'basic',
           "density_factor": 1.0,
           "atlas_property": {
               "region": '~brain_regions_no_layers',
               "hemisphere": 'FAST-HEMISPHERE'},
            #"TODO": layer will depend on region
           "sort_by": ['region', 'hemisphere', 'layer', 'mtype', 'etype'],
           "seed": 0},
       "choose_morphologies": {
           "scales": [0.6, 0.7, 0.8, 0.9, 1.0, 1.1, 1.2, 1.3],
           "alpha": 1.0,
           "seed": 0},
       "assign_morphologies": {
           "max_drop_ratio": 0.1,
           "seed": 0},
       "synthesize_morphologies": {
           "max_drop_ratio": 0.1,
           "seed": 42,
           "scaling_jitter_std": 0.2,
           "rotational_jitter_std": 10.0,
           "out_debug_data": 'synthesis_debug.pkl',
           "log_level": 'info',
           "max_files_per_dir": 10000},
       "node_sets": {
           "targets": 'targets.yaml'}
    }

    if hemisphere != 'both':
        man['common']['mask'] =  f'{hemisphere}-hemisphere'
    with open(bioname_path / 'MANIFEST.yaml', 'w', encoding='utf8') as manifestfile:
        yaml.dump(man, manifestfile)

class CopyRecipe(luigi.Task):
    """Copy recipe files from the repository to bioname_path."""
    bioname_path = luigi.Parameter()

    def run(self):
        bioname_path = Path(self.bioname_path)
        shutil.copytree(Path(__file__).parent.parent / 'recipe',
                        bioname_path)
        print("copying .git to bioname to fool circuit-build...")
        shutil.copytree(Path(__file__).parent.parent / '.git',
                        bioname_path / '.git')

    def complete(self):
        return (Path(self.bioname_path) / '.git').exists()

class CopyComposition(luigi.Task):
    """Copy cell composition from the atlas to be bioname."""

    bioname_path = luigi.Parameter()
    atlas_path = luigi.Parameter()

    def requires(self):
        return self.clone(atlas.CompleteAtlas), self.clone(CopyRecipe)

    def run(self):
        bioname_path = Path(self.bioname_path)
        shutil.copy(Path(self.atlas_path / 'composition.yaml'),
                    bioname_path / 'cell_composition.yaml')


    def complete(self):
        return (Path(self.bioname_path) / 'cell_composition.yaml').exists()


@requires(CopyComposition)
class WriteManifest(luigi.Task):
    """Write a manifest file for the circuit in the target bioname."""

    bioname_path = luigi.Parameter()
    atlas_path = luigi.Parameter()
    region = luigi.Parameter()
    hemisphere = luigi.Parameter()

    def run(self):
        write_manifest(self.bioname_path, self.atlas_path, self.region, self.hemisphere)

    def complete(self):
        return (Path(self.bioname_path) / 'MANIFEST.yaml').exists()


class BuildStructural(luigi.Task):
    """Build a structural connectome for the circuit."""

    bioname_path = luigi.Parameter()
    circuit_dir = luigi.Parameter()
    region = luigi.Parameter()
    hemisphere = luigi.Parameter()

    def requires(self):
        return self.clone(
            WriteManifest, atlas_path=Path(self.circuit_dir) / '.atlas')

    def run(self):
        cluster_config_path = Path(self.bioname_path) / 'cluster.yaml'
        os.chdir(self.circuit_dir)
        subprocess.run(
            ["circuit-build",
             "run",
             "structural",
             "--bioname", f"{self.bioname_path}",
             "--cluster-config", f"{cluster_config_path}",
             "--rerun-incomplete"],
            check=True
        )

    def output(self):
        return Path(self.circuit_dir) / 'CircuitConfig_struct'

    def complete(self):
        struct_connectome = (
            Path(self.circuit_dir) / 'sonata' / 'networks' / 'edges' / 'structural'
            / edge_pop_name(self.region) / 'edges.h5'
        )
        nodes_file = (
            Path(self.circuit_dir) / 'sonata' / 'networks' /
            'nodes' / node_pop_name(self.region) / 'nodes.h5'
        )
        return struct_connectome.exists() and nodes_file.exists() and self.output().exists()


class BuildFunctional(luigi.Task):
    """Use the results of s2f calibration to build a functional circuit."""

    bioname_path = luigi.Parameter()
    circuit_dir = luigi.Parameter()
    region = luigi.Parameter()
    hemisphere = luigi.Parameter()

    def requires(self):
        return self.clone(calibrate.S2fRecipe)

    def run(self):
        cluster_config_path = Path(self.bioname_path) / 'cluster.yaml'
        os.chdir(self.circuit_dir)
        subprocess.run(
            ["circuit-build",
             "run",
             "functional",
             "--bioname", f"{self.bioname_path}",
             f"--cluster-config={cluster_config_path}",
             "--rerun-incomplete"],
            check=True)


    def output(self):
        return Path(self.circuit_dir) / "sonata" / "circuit_config.json"

    def complete(self):
        edges = (Path(self.circuit_dir) / 'sonata' / 'networks' / 'edges' /
                 'functional' / "V1_neurons__V1_neurons__chemical_synapse" / "edges.h5")
        return self.output().exists() and edges.exists()


class BuildCircuit(luigi.Task):
    """Build a circuit at circuit_dir."""

    circuit_dir = luigi.Parameter()
    region = luigi.Parameter()
    hemisphere = luigi.Parameter()

    def requires(self):
        return self.clone(
            BuildFunctional, bioname_path=Path(self.circuit_dir) / 'bioname')
