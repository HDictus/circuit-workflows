from pathlib import Path
import subprocess
import luigi
from circuits import simulation_analysis, rewire_connections
import vision_analyses
import vision_analyses.stimuli.natural_images
import vision_analyses.stimulus_io
from circuits.simulae import AnalyzeNaturalImages
import json



# TODO: the logic of configuring and running rewiring should be moved to their own
#   task-independent methods, (ideally in connectome-manipulator)
#   then we can create specialized tasks for the desired workflow without needing these
#   anti-pattern wrappers
class RewireNaturalImages(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    account = luigi.Parameter(default="proj148")

    def requires(self):
        req =self.clone(AnalyzeNaturalImages)
        if not req.complete():
            return req
        # TODO: is this um, like, a really bad idea?
        self.output().mkdir(exist_ok=True)
        return req, self.clone(
            rewire_connections.ValidateRcorrRewiring,
            normalized_rates=req.output(),
            output_path=self.output())
    
    def output(self):
        return Path(self.circuit_config_path).parent / "rewiring"



class Iterate(luigi.Task):

    circuit_config_path = luigi.Parameter()
    
    def requires(self):
        return self.clone(RewireNaturalImages)
