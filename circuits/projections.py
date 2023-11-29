import luigi
import numpy as np
import yaml
import json
import bluepysnap as bp
import subprocess
from pathlib import Path
from circuits import post_process
import pkg_resources
from projectionizer import fiber_simulation, step_3_write


PROJECTIONIZER_SCRIPT = Path(__file__).parent / "bash_scripts" / "projectionizer.sbatch"

# TODO: the way I have done this is all wrong.
# I've taken a way I decided to do things in the moment and simply transplanted it.
# I should have designed a generalizable way of doing things upfront.
# I don't feel like I have the time or patience for it now.
# good to do after the summer?

def get_core_shell_neurons(circuit):
    """Get the number of neurons in the core and shell of LGd.

    In the future this will use the actual number of TC cells in those regions
    of the circuit (if connecting built regions), or the TC cell density in the atlas.
    Until these are available, it is hard-coded
    """
    # values rounded to the nearest 100
    # from /gpfs/bbp.cscs.ch/project/proj82/circuits/Thalamus/20220125/CircuitConfig
    return 18500, 6000

# TODO: seems worthwhile to make a few tests for this one
def task_to_cmd(task, kwargs, module_str):
    cmd = ['luigi', '--module', module_str, task.__name__,
           '--local-scheduler', '--workers=8']
    for key, value in kwargs.items():
        cmd.append(f"--{key.replace('_', '-')}")
        if isinstance(value, list):
            cmd.append(json.dumps(value)# '\'["' + '",'.join(value) + ']\''
            )
        else:
            cmd.append(str(value))
    return cmd


def srun_task(task, kwargs, module_str, slurm_cmd):
    cmd = slurm_cmd + task_to_cmd(task, kwargs, 'projectionizer.fiber_simulation')
    print("We're going to run a luigi task on another node through srun.")
    print("This may cause some unexpected output")
    subprocess.run(cmd, check=True)
    print("\n\n\n\n\n\n!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!")
    print("the above output was for a sub-workflow on another node\n\n\n\n")

class DownloadFlatmap(luigi.Task):
    pass

class ProjectionFibers(luigi.Task):

    source_region = luigi.Parameter()
    target_region = luigi.Parameter()
    circuit_dir = luigi.Parameter()

    def requires(self):
        return self.clone(post_process.SpatialIndex)

    # TODO: perhaps this should be a subprocess.run which calls srun and a separate luigi scheduler?
    def run(self):
        # TODO parameterize account
        slurm_cmd = ['srun', '--account=proj148', '--mem=128G', '--time=1:00:00']
        task, kwargs = self._select_task(self.source_region, self.target_region)
        srun_task(task, kwargs, 'projectionizer.fiber_simulation', slurm_cmd)
        if not self.complete():
            raise ValueError(
                "The srun luigi task did not generate the needed outputs. See above for error")

    def _select_task(self, source, target):
        if (source, target) == ('LGd', 'VISp'):
            num_core, num_shell = get_core_shell_neurons(
                bp.Circuit(Path(self.circuit_dir) / "sonata" / "circuit_config.json"))
            model_dir = Path(self.circuit_dir) / 'lgn'
            circuit_config = Path(self.circuit_dir) / "CircuitConfig"
            task_cls = fiber_simulation.GenerateLGNFibers
            task_params=dict(
                circuit_config=circuit_config,
                n_fibers_shell=num_shell,
                n_fibers_core=num_core,
                regions=["VISp"],
                model_directory=str(model_dir),
                flatmap_path=self.circuit_dir,
                #(
                #    "/gpfs/bbp.cscs.ch/project/proj68/home/bolanos"
                #    "/NCX_characterization/flatmap/NCX_Left_25um/flatmap.nrrd"
                # TODO: flatmap should be part of atlas
                flatmap_hemisphere="left",
                offset=0)
            return task_cls, task_params
        raise NotImplementedError()

    def output(self):
        task, kw = self._select_task(self.source_region, self.target_region)
        return task(**kw).output()

    def complete(self):
        task, kw = self._select_task(self.source_region, self.target_region)
        return task(**kw).complete()

class GenerateSynapseDensity(luigi.Task):
    pass
    
    
class WriteProjectionConfig(luigi.Task):

    circuit_dir = luigi.Parameter()
    source_region = luigi.Parameter()
    target_region = luigi.Parameter()
    # TODO: we should incorporate dichotomy in this workflow as well
    oversampling = luigi.FloatParameter(default=1.1)
    synapse_density_path = luigi.Parameter()

    def requires(self):
        return (
            self.clone(ProjectionFibers),
            self.clone(post_process.SpatialIndex),
            self.clone(GenerateSynapseDensity)
        )

    def input(self):
        return [req.output() for req in self.requires()]

    def run(self):
        if not ((self.source_region, self.target_region) == ("LGd", "VISp")):
            # TODO:
            raise NotImplementedError("TODO")

        circuit_dir = Path(self.circuit_dir)
        config_path = Path(self.projections_dir) / 'config.yaml'
        regions = [self.target_region]
        spatial_index = Path(self.input()[1])
        
        candidates_by_cell = {
            'cortex_rfs_path': str(lgn_model / "cortex-rfs.csv"),
            'lgd_model_path': str(lgn_model)
        }
        lgn_model = Path(self.input()[0][0]).parent
        fiber_locations = str(self.input()[0][2])

        common = {
            'circuit_config': str(circuit_dir / 'CircuitConfig'),
            'layers': ['6', '5', '4', '3', '2', '1'],
            'region': regions,
            'n_total_chunks': 800,
            'oversampling': self.oversampling,
            'sgid_offset': 0,
            'segment_index_path': str(spatial_index.resolve())
        }
        common['fiber_locations_path'] = fiber_locations
        common['physiology_path'] = pkg_resources.resource_filename(
            'circuits', 'projections_recipes/lgd-visp-synaptic-physiology.xml')
        config = {
            'CommonParams': common,
            'ClosestFibersPerVoxel': {'closest_count': 35}, # use default values from SSCX
            'ChooseConnectionsToKeep': {'cutoff_var': 1.0},
            'FiberAssignment': {'sigma': 240, 'candidate_method': 'lgd-to-visp'},
            'SynapseDensity': {
                'density_params':
                json.load(open(
                    self.synapse_density_path, 'r'))},
                #    pkg_resources.resource_filename(
                #        # TODO: GenerateSynapseDensity task
                #        "circuits", "projections_recipes/lgd-to-visp-density.json"),
                #    'r'))},
            
            'CandidatesByCell': candidates_by_cell
        }
        with open(config_path, 'w') as out:
            yaml.dump(config, out)


class ProjectionConnectome(luigi.Task):

    circuit_dir = luigi.Parameter()
    source_region = luigi.Parameter()
    target_region = luigi.Parameter()
    
    def requires(self):
        return (
            self.clone(post_process.SpatialIndex),
            self.clone(ProjectionFibers),
            self.clone(WriteProjectionConfig)
            )

    def input(self):
        return [required.output() for required in self.requires()]

    def run(self):
        projection_path = self.input()[2]
        subprocess.run(
            "sbatch", "--account=proj148",
            str(PROJECTIONIZER_SCRIPT.resolve()),
            str((Path(projection_path) / 'config.yaml').resolve()),
            str(projection_path),
            check=True
        )
                                                   
    def output(self):
        projection_path = Path(self.input()[2]).parent
        nodes = Path(projection_path) / 'projections-nodes.h5'
        edges = Path(projection_path) / 'projections-edges.h5'
        return nodes, edges

    def complete(self):
        return all(out.exists() for out in self.output())


# when we use projections to connect different regions
# this will not be necessary. How to handle this?
class AddNodeProperties(luigi.Task):

    circuit_dir = luigi.Parameter()
    source_region = luigi.Parameter()
    target_region = luigi.Parameter()
    
    def requires(self):
        return self.clone(ProjectionConnectome)

    def run(self):
        from shutil import copy
        from voxcell import CellCollection                           
        properties = {'region': self.source_region}
        nodes_path = projection_path / "projections-nodes.h5"
        
        coll = CellCollection.load_sonata(nodes_path)
        backup_path, nodes_path = self.output()

        coll.save_sonata(backup_path)

        to_remove = ['etype', 'mtype', 'morphology']

        coll = CellCollection.from_dataframe(
            coll.as_dataframe().drop(columns=to_remove))
        coll.population_name = "projections"

        print("adding", properties, "to", nodes_path)
        coll.add_properties(properties, overwrite=True)
        coll.save_sonata(nodes_path)

    def output(self):
        return Path(str(self.input()[0]) + '.bak'), Path(self.input()[0])

    def complete(self):
        backup, nodes = self.output()
        return backup.exists() and (
            nodes.stat().st_mtime >
            backup.stat().st_mtime
            )
