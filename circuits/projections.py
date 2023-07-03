import luigi
import numpy as np
import yaml
import json
import bluepysnap as bp
from pathlib import Path
from circuits import post_process
import pkg_resources
from projectionizer import fiber_simulation, analysis


def get_core_shell_neurons(circuit):
    """Get the number of neurons in the core and shell of LGd.

    In the future this will use the actual number of TC cells in those regions
    of the circuit (if connecting built regions), or the TC cell density in the atlas.
    Until these are available, it is hard-coded
    """
    # values rounded to the nearest 100
    # from /gpfs/bbp.cscs.ch/project/proj82/circuits/Thalamus/20220125/CircuitConfig
    return 18500, 6000

    
class ProjectionFibers(luigi.Task):

    region_pathways = luigi.DictParameter(default={"LGd": "VISp"})
    circuit_dir = luigi.Parameter()

    def requires(self):
        return self.clone(post_process.SpatialIndex)

    # TODO: perhaps this should be a subprocess.run which calls srun and a separate luigi scheduler?
    def run(self):
        circuit_config = Path(self.circuit_dir) / "CircuitConfig"
        for source, target in self.region_pathways.items():
            if (source, target) == ("LGd", "VISp"):
                num_core, num_shell = get_core_shell_neurons(
                    bp.Circuit(Path(self.circuit_dir) / "sonata" / "circuit_config.json"))
                yield fiber_simulation.GenerateLGNFibers(
                    circuit_config=circuit_config,
                    n_fibers_shell=num_shell,
                    n_fibers_core=num_core,
                    regions=["VISp"],
                    model_directory=str(Path(self.circuit_dir) / 'lgn'),
                    flatmap_path=(
                        "/gpfs/bbp.cscs.ch/project/proj68/home/bolanos"
                        "/NCX_characterization/flatmap/NCX_Left_25um/flatmap.nrrd"
                    ), # TODO: flatmap should be part of atlas
                    flatmap_hemisphere="left",
                    offset=0)
            else:
                raise NotImplementedError()

    def complete(self):
        return all(task.complete() for task in self.run())

    def output(self):
        return [task.output() for task in self.run()]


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
        for i, (source, target) in enumerate(self.region_pathways.items()):
            if (source, target) == ("LGd", "VISp"):
                # TODO: this may not generalize well
                model_files, cortex_rfs, fibers_csv = self.input()[1][i]
                spatial_index = self.input()[0]
                yield analysis.DoAll(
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
                        
                                                   
        def output(self):
            return [task.output() for task in self.run()]

        def complete(self):
            return [task.complete() for task in self.run()]
