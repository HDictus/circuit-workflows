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


class ProjectionFibers(luigi.Task):

    region_pathways = luigi.DictParameter(default={"LGd": "VISp"})
    circuit_dir = luigi.Parameter()

    def requires(self):
        return self.clone(post_process.SpatialIndex)

    # TODO: perhaps this should be a subprocess.run which calls srun and a separate luigi scheduler?
    def run(self):
        # TODO parameterize account
        slurm_cmd = ['srun', '--account=proj148', '--mem=128G', '--time=1:00:00']
        for source, target in self.region_pathways.items():
            task, kwargs = self._select_task(source, target)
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
                flatmap_path=(
                    "/gpfs/bbp.cscs.ch/project/proj68/home/bolanos"
                    "/NCX_characterization/flatmap/NCX_Left_25um/flatmap.nrrd"
                ), # TODO: flatmap should be part of atlas
                flatmap_hemisphere="left",
                offset=0)
            return task_cls, task_params
        raise NotImplementedError()

    def output(self):
        output = []
        for source, target in self.region_pathways.items():
            task, kw = self._select_task(source, target)
            output.append(task(**kw).output())
        return output

    def complete(self):
        output = []
        for source, target in self.region_pathways.items():
            task, kw = self._select_task(source, target)
            output.append(task(**kw).complete())
        return all(output)


class ProjectionConnectome(luigi.Task):

    circuit_dir = luigi.Parameter()
    region_pathways = luigi.DictParameter(default={"LGd": "VISp"})
    
    def requires(self):
        return (
            self.clone(post_process.SpatialIndex),
            self.clone(ProjectionFibers)
            )

    def input(self):
        return [required.output() for required in self.requires()]

    def run(self):
        slurm_cmd = [
            "srun", "--account=proj148", '--nodes=1', '--partition=prod',
            "--time=24:00:00", "--cpus-per-task=1", "--constraint=nvme",
            "--mem=0", "--exclusive",
        ]
        for i, (source, target) in enumerate(self.region_pathways.items()):
            task_class, kwargs = self._select_task(i, source, target)
            srun_task(
                task_class, kwargs, 'projectionizer.step_3_write',
                slurm_cmd
                )
            
            
    def _select_task(self, pathway_num, source, target):
        if (source, target) == ("LGd", "VISp"):
            # TODO: this may not generalize well
            model_files, cortex_rfs, fibers_csv = self.input()[1][pathway_num]
            spatial_index = self.input()[0]
            task_class = step_3_write.WriteAll
            kwargs = dict(
                circuit_config=Path(self.circuit_dir) / "CircuitConfig",
                fiber_locations_path=fibers_csv,
                layers=['1', '2', '3', '4', '5', '6'],
                n_total_chunks=800,
                oversampling=1.3,
                regions=["VISp"],
                SynapseDensity_density_params=json.load(open(
                pkg_resources.resource_filename(
                    "circuits", "projections_recipes/lgd-to-visp-density.json"),
                    'r')),
                FiberAssignment_candidate_method="lgd-to-visp",
                FiberAssignment_sigma=120,
                CandidatesByCell_cortex_rfs_path=cortex_rfs,
                CandidatesByCell_lgd_model_path=str(Path(model_files[0].path).parent),
                ChooseConnectionsToKeep_cutoff_var=36,
                
                physiology_path=(
                    pkg_resources.resource_filename(
                        "circuits", "projection_recipes/lgd-visp-synaptic-physiology.xml")),
                sgid_offset=0,
                segment_index_path=spatial_index)
            return task_class, kwargs
        raise NotImplementedError()
                                                   
    def output(self):
        return
        # output = []
        # for i, (source, target) in enumerate(self.region_pathways.items()):
        #     task, kw = self._select_task(i, source, target)
        #     output.append(task(**kw).output())
        # return output

        # output = []
        # for i, (source, target) in enumerate(self.region_pathways.items()):
        #     task, kw = self._select_task(i, source, target)
        #     output.append(task(**kw).complete())
        # return all(output)
