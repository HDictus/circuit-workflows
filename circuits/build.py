"""Tasks for circuit building."""
import os
import shutil
import subprocess
from pathlib import Path

import luigi
from luigi.util import requires
import yaml

from circuits import atlas, calibrate
from circuits.config_writing import (
    create_cluster_config,
    create_manifest,
    edge_pop_name,
    node_pop_name,
    write_blueconfig
)

EMODELS_PATH = "/gpfs/bbp.cscs.ch/project/proj148/home/arnaudon/emodel_release"

# TODO: a way to avoid inheritance here?
class _BuildTask(luigi.Task):

    circuit_dir = luigi.Parameter()

    @property
    def bioname_path(self):
        return Path(self.circuit_dir) / 'bioname'

    @property
    def atlas_path(self):
        return Path(self.circuit_dir) / '.atlas'

class CopyRecipe(luigi.Task):
    """Copy recipe files from the repository to bioname_path."""
    bioname_path = luigi.Parameter()

    def run(self):
        bioname_path = Path(self.bioname_path)
        shutil.copytree(Path(__file__).parent.parent / 'recipe',
                        bioname_path)
        shutil.copytree(EMODELS_PATH, bioname_path / "emodels")
        # TODO: try running git init, git add * instead...
        print("copying .git to bioname to fool circuit-build...")
        shutil.copytree(Path(__file__).parent.parent / '.git',
                        bioname_path / '.git')

    def complete(self):
        return (Path(self.bioname_path) / '.git').exists()


@requires(CopyRecipe)
class WriteClusterConfig(luigi.Task):
    """Write cluster.yaml to the bioname."""

    bioname_path = luigi.Parameter()
    account = luigi.Parameter()

    def output(self):
        return Path(self.bioname_path) / 'cluster.yaml'

    def complete(self):
        return self.output().exists()

    def run(self):
        config = create_cluster_config(self.account)
        self.output().write_text(yaml.dump(config))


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
        return all([
            (Path(self.bioname_path) / 'cell_composition.yaml').exists(),
        ])


@requires(CopyComposition)
class WriteManifest(luigi.Task):
    """Write a manifest file for the circuit in the target bioname."""

    bioname_path = luigi.Parameter()
    atlas_path = luigi.Parameter()
    region = luigi.Parameter()
    hemisphere = luigi.Parameter()

    def run(self):
        man = create_manifest(self.bioname_path, self.atlas_path, self.region, self.hemisphere)
        (Path(self.bioname_path) / 'MANIFEST.yaml').write_text(yaml.dump(man))

    def complete(self):
        return (Path(self.bioname_path) / 'MANIFEST.yaml').exists()


class BuildStructural(_BuildTask):
    """Build a structural connectome for the circuit."""

    circuit_dir = luigi.Parameter()
    region = luigi.Parameter()
    hemisphere = luigi.Parameter(default='left')
    account = luigi.Parameter()

    def requires(self):
        return (
            self.clone(
                WriteManifest,
                atlas_path=self.atlas_path,
                bioname_path=self.bioname_path),
            self.clone(WriteClusterConfig)
        )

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
        write_blueconfig(Path(self.circuit_dir) / 'sonata' / 'struct_circuit_config.json',
                         Path(self.bioname_path),
                         self.output(),
                         self.region)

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
    account = luigi.Parameter()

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
                 'functional' / edge_pop_name(self.region) / "edges.h5")
        return self.output().exists() and edges.exists()


class BuildRegion(_BuildTask):
    """Build a circuit of region at circuit_dir."""

    circuit_dir = luigi.Parameter()
    region = luigi.Parameter()
    hemisphere = luigi.Parameter()
    account = luigi.Parameter()

    def output(self):
        return Path(self.circuit_dir) / "CircuitConfig"
        
    def run(self):
        write_blueconfig(
            Path(self.requires().output()),
            self.bioname_path,
            self.output(),
            self.region)
    
    def requires(self):
        return self.clone(
            BuildFunctional, bioname_path=Path(self.circuit_dir) / 'bioname')

    def complete(self):
        return self.output().exists()
