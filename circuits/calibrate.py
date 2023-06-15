import luigi
from circuits import build
from pathlib import Path
import bluepysnap as bp
import json


def copy_nodesets_to_targets(circuit_struct: Path):
    circuit_dir = circuit_struct.parent.parent
    circuit = bp.Circuit(circuit_struct)
    sets = json.load(open(circuit_dir / 'sonata' / 'node_sets.json'))

    targettext = ""
    for name, node_set in sets.items():
        # TODO: we need to parameterize this
        # in any case, s2f will be run for each region alone
        ids = circuit.nodes['V1_neurons'].ids(node_set)
        idstring = 'a' + ' a'.join([str(i) for i in ids])
        targettext += f"\nTarget Cell {name}\n "+"{ \n  "  + idstring  + "\n}\n"
    with open(circuit_dir / "start.target", 'w') as targetfile:
        targetfile.write(targettext)


class OldStyleStructConfig(luigi.Task):
    """Copies a sonata-style structural config to a blueconfig-style structural config.
   
    Also copies the node_sets to targets and fixes an issue with sonata structural configs
    """

    circuit_dir = luigi.Parameter()
    bioname_path = luigi.Parameter()
    
    def requires(self):
        return self.clone(build.BuildStructural)

    def input(self):
        return self.requires.output()
    
    def run(self):
        sonata_struct = Path(self.input())
        config_dict = json.load(open(sonata_struct))
        bioname = str(self.bioname_path)
        # Again, populaton name is hardcoded here.
        oldstyle_config = {
            'Run': {
                'Default':
                {
                    'CircuitPath': str(bioname.parent),
                    'CellLibraryFile': config_dict['networks']['nodes'][0]['nodes_file'].replace('$BASE_DIR', str(bioname.parent / 'sonata')),
                    'MorphologyPath': str(bioname.parent / "morphologies" / 'V1_neurons'),
                    'MorphologyType': 'asc',
                    'METypePath': 'SPECIFY_ME',
                    "nrnPath": config_dict['networks']['edges'][0]['edges_file'].replace('$BASE_DIR', str(bioname.parent / 'sonata')),
                    "BioName": str(bioname),
                    "Atlas": str(bioname.parent / '.atlas')
                }
            }
        }
        
            
        print("Biophysical neurons break SONATA for structural configs: list as virtual")
        config_dict['networks']['nodes'][0]['populations']['V1_neurons']['type'] = 'virtual'
        json.dump(config_dict, open(sonata_struct, 'w'), indent=4)

        copy_nodesets_to_targets(sonata_struct)

        configfile = BlueConfigFile()
        configfile.parse_dict(oldstyle_config)
        print(str(configfile))
        with open(bioname.parent / 'CircuitConfig_struct', 'w') as cfgfile:
            cfgfile.write(str(configfile))



    def output(self):
        return Path(self.circuit_dir) / "CircuitConfig_struct"

    def complete(self):
        return self.output().exists()


class S2fRecipe(luigi.Task):
    """Calibrate the functionalizer recipe 

    s2f-recipe writes a recipe which is expected to match experimental bouton density
    and synapse per connection data.
    """

    circuit_dir = luigi.Parameter()
    bioname_path = luigi.Parameter()

    def requires(self):
        return self.clone(OldStyleStructConfig)
    
    def input(self):
        return self.requires().output()

    def output(self):
        return Path(self.bioname_path) / "builderConnectivityRecipeAllPathways.xml"
    
    def run(self):
        s2f_yaml_path = Path(self.bioname_path) / 's2f.yaml'
        os.system(
            "srun --job-name=s2f --time=8:00:00 --nodes=1 --exclusive --mem=0 "
            f"--constraint=cpu partition=prod --account={self.account}"
            "module load unstable connectome-tools && "
            f"s2f-recipe -s {s2f_yaml_path}"
            f" -o {self.output()} {self.input}")

    def complete(self):
        return self.output().exists()
