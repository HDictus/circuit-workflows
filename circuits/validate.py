from pathlib import Path
import subprocess

import json
import luigi
from circuits import projections
import analysis_neuro
from analysis_neuro import analyses as ana
import bluebrain_models

# these are pretty dumb
# they should take as input just the circuit config of the projection
# even the retinotopy one, just let it go after the whole thing is done

class _RunValidations(luigi.Task):
    
    validations = []  # subclass should update this
    
    def run(self):
        model = bluebrain_models.BBPCircuit(self.circuit_config_path)
        for out_filename, validation in zip(self.output(), self.validations):
            result = validation(model)
            analysis_neuro.io.save_result(result, out_filename)
            
    def output(self):
        return [Path(self.out_path) / validation.__name__ for validation in self.validations]


class VisualizeRetinotopy(luigi.Task):
    
    circuit_dir = luigi.Parameter()
    projection_dir = luigi.Parameter()
    
    def requires(self):
        return self.clone(
            projections.ProjectionFibers, 
            source_region='LGd', target_region='VISp')

    def run(self):
        proj, cortical = self.output()
        loadabunchoffilesandscatterplotlol
        # somewhere I have a notebook for this
        
    def output(self):
        return (
            Path(self.out_path) / 'projection-retinotopy.png',
            Path(self.out_path) / 'cortical-retinotopy.png'
        )

class ValidateProjections(_RunValidations):
    
    circuit_dir = luigi.Parameter()
    projection_dir = luigi.Parameter()
    out_dir = luigi.Parameter(default=None)
    
    
    @property
    def out_path(self):
        if self.out_dir is None:
            return Path(self.projection_dir) / 'validations'
        return self.out_dir
    
    validations = [
        ana.ji_innervation_2016,
        ana.lien_fraction_excitation_2018,
    ]
    
    def requires(self):
        return (
            self.clone(VisualizeRetinotopy, out_path=self.out_path),
            self.clone(
                projections.AddNodeProperties, 
                source_region='LGd', target_region='VISp')
        )

