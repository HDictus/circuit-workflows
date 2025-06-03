from luigi import Task, Parameter
from vision_analyses import terms, stimulus_io
from bbp_workflow.sbo.sim.task import RunSimCampaign
from pathlib import Path
import json



class NaturalImages(Task):
    
    circuit_config_path = Parameter()
    stimulus_path = Parameter()
    sim_path = Parameter()

    @property
    def lgn_dir(self):
        return json.load(open(self.circuit_config_path, 'r'))['lgn_model']

    def parse_stimulus(self):
        stim_data = json.loads(Path(self.stimulus.read_text()))
        return stim_data['duration'], stim_data['fps'], stim_data['numpy_file']
    
    def requires(self):
        # TODO: require sim creation, passing params
        
        return self.clone(
            RunSimCampaign,
            gen_sim_campaign_params=dict(
                name="Natural Images",
                attrs={
                    "blue_config_template": "visual_stimulus.tmpl",
                    "path_prefix": str(Path(self.sim_path).parent.resolve()),
                    "duration": sim_duration,
                    "lgn_dir": self.lgn_dir,
                    **stimulus_io.load_stimulus(self.stimulus_path)},
                coords={terms.TRIAL_NUM: [1]},
                config_id=str(Path(self.sim_path).name),
                post_processors=["vision_analyses.post_processors.do"],
                time="8:00:00",
                module_archive="unstable",
                modules="py-mpi4py py-bbp-workflow",
                exclusive=True,
                mem=0,
                cpus_per_task=1))
