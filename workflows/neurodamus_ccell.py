from luigi import WrapperTask, Parameter
from bbp_workflow.sbo.sim.task import RunSimCampaign
from pathlib import Path
import numpy as np


def process(**params):
    base_amp, rel_mod, freq, rel_noise = params['base_amp'], params['rel_mod'], params['freq'], params['rel_noise']
    interval_ms = 1000 / freq
    width = interval_ms / 2
    const_amp = base_amp * (1-rel_mod)
    pulse_amp = 2 * base_amp * rel_mod
    return {
        **params,
        'width': width,
        'const_amp': const_amp,
        'pulse_amp': pulse_amp,
        'noise': rel_noise * base_amp
    }

class ModulationSim(WrapperTask):
    """Run a simulation where drifting gratings of 8 orientations are presented."""

    circuit_config_path = Parameter()

    @property
    def sim_path(self):  # noqa
        return Path(self.circuit_config_path).parent / 'simulations' / 'test-cells-modulation-noise'


    def requires(self):  # noqa
        return self.clone(
            RunSimCampaign,
            gen_sim_campaign_params=dict(
                name="test modulation",
                attrs={'blue_config_template': 'neurodamus_ccell.tmpl',
                       'path_prefix': str(self.sim_path.parent.resolve()),
                       "duration": 1000,
                       "freq": 4,
                },
                coords={
                    "base_amp": [float(v) for v in np.linspace(0, 0.3, 31)],
                    'rel_noise': [float(v) for v in np.linspace(0, 1, 5)],
                    'rel_mod': [float(v) for v in np.linspace(0, 1, 3)]
                },
                config_id=str(self.sim_path.name),
                param_processors=['neurodamus_ccell.process'],
                circuit_config_path=self.circuit_config_path,
                cpus_per_task=1))

