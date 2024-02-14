from pathlib import Path
import subprocess
import luigi
from circuits import simulation_analysis, rewire_connections
import vision_analyses


class DownloadImageNette(luigi.Task):

    data_path = luigi.Parameter()

    def output(self):
        return Path(self.data_path) / 'imagenette2-320'

    def complete(self):
        return self.output().exists()

    def run(self):
        vision_analyses.stimuli.natural_images.download_imagenette(self.data_path)


class CreateNaturalImagesStimulus(luigi.Task):

    stimulus_path = luigi.Parameter()

    def requires(self):
        return DownloadImageNette(data_path=self.data_path)

    @property
    def data_path(self):
        cache_path = Path(__file__).parent / '.data_cache'
        cache_path.mkdir(exist_ok=True)
        return cache_path / 'imagenette'
    
    def run(self):
        stimulus_dict = vision_analyses.stimuli.natural_images.create(imagenette=self.data_path)
        vision_analyses.stimulus_io.save_stimulus(stimulus_dict, self.output())

    def output(self):
        return Path(self.stimulus_path)

    def complete(self):
        return self.output().exists()


# TODO: this solution is far from clean

class _RunNaturalImagesSimulation(luigi.Task):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return CreateNaturalImagesStimulus(stimulus_path=self.stim_path) 
    
    def run(self):
        # TODO: write config task
        cmd = [
            "bbp-workflow",
            "launch",
            "--follow",
            "vision_analyses.simulations",
            "NaturalImages",
            "--config=workflows/simulations.cfg",
            f"circuit-config-path={self.circuit_config_path}",
            f"FindDetailedCircuit-circuit-config-path={self.circuit_config_path}",
            f"stimulus-path={self.stim_path}",
            f"sim-path={self.sim_path}"]
        print("running command:", *cmd)
        subprocess.run(" ".join(cmd), shell=True, check=True)
        


    @property
    def sim_path(self):
        return Path(self.circuit_config_path).parent / 'simulations' / 'natural-images'

    @property
    def stim_path(self):
        return self.sim_path / "stimulus"
    
    def output(self):
        return self.sim_path / "0" / "simulation_config.json",

    def complete(self):
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output())


class CreateNaturalImagesAnalyzerConfig(luigi.Task):

    circuit_config_path = luigi.Parameter()
    output_path = luigi.Parameter()

    def requires(self):
        return self.clone(_RunNaturalImagesSimulation)

    def input(self):
        return self.requires().output()
    
    def run(self):
        sim_config_path = self.input()
        print("OUTPUT_PATH:", self.output_path)
        print("not there? " , "\n\n\n\n\n\n")
    
    def output(self):
        return Path(self.output_path)

    def complete(self):
        return self.output().exists()

class NaturalImagesSimulation(luigi.Task):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return self.clone(
            CreateNaturalImagesAnalyzerConfig,
            output_path=self.output())
    
    def output(self):
        return Path(self.circuit_config_path).parent / "simulations" / "natural-images" / "etl" / "config.json"

    def complete(self):
        return self.output().exists()

class AnalyzeNaturalImages(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()

    def requires(self):
        req = self.clone(NaturalImagesSimulation)
        if not req.complete():
            return req,
        return req, self.clone(
            simulation_analysis.CalculateViableCorrelation,
            analyzer_config_path=req.output())

    def output(self):
        req = self.requires()[0]
        return self.clone(
            simulation_analysis.CalculateViableCorrelation,
            analyzer_config_path=req.output()).output()

    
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
            response_correlation=req.output(),
            output_path=self.output())
    
    def output(self):
        return Path(self.circuit_config_path).parent / "rewiring"



class Iterate(luigi.Task):

    circuit_config_path = luigi.Parameter()
    
    def requires(self):
        return self.clone(RewireNaturalImages)
